// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tsdb

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
)

// readFirstFrameHeader reads and validates the 28-byte header at offset 0 of
// a segment. empty reports a segment that holds no committed frame yet, which
// is only legitimate for the active segment: a zero-length file, or a segment
// whose committed size published by a writer of this DB is still zero. A file
// holding 1..27 bytes is a torn header and reported as ErrCorruptDatabase.
// A read that started without a limit is repeated once if a writer of this DB
// attached meanwhile, so an append in flight is never mistaken for damage.
func readFirstFrameHeader(store *storeHandle, segID uint64) (h frameHeader, empty bool, err error) {
	for attempt := 0; ; attempt++ {
		limit, limited, epoch := store.committedState(segID)
		h, empty, err = readFirstFrameHeaderOnce(store, segID, limit, limited)
		if !limited && store.afterUnboundedRead != nil {
			store.afterUnboundedRead()
		}
		if limited || attempt > 0 || !store.unboundedReadRaced(segID, epoch) {
			return h, empty, err
		}
	}
}

// readFirstFrameHeaderOnce performs one read of the first frame header under
// the given committed limit.
func readFirstFrameHeaderOnce(store *storeHandle, segID uint64, limit int64, limited bool) (frameHeader, bool, error) {
	if limited {
		if limit == 0 {
			return frameHeader{}, true, nil
		}
		if limit < frameHeaderSize {
			return frameHeader{}, false, fmt.Errorf("%w: committed size of segment %d is below one frame header", ErrCorruptDatabase, segID)
		}
	}
	f, err := openSegmentFile(segmentPath(store.dir, segID), os.O_RDONLY, 0)
	if err != nil {
		return frameHeader{}, false, fmt.Errorf("tsdb: open segment: %w", err)
	}
	defer func() { _ = f.Close() }() // Read-only; close errors carry no data loss.
	var hdr [frameHeaderSize]byte
	n, err := f.ReadAt(hdr[:], 0)
	if n < frameHeaderSize {
		if err != nil && !errors.Is(err, io.EOF) {
			return frameHeader{}, false, fmt.Errorf("tsdb: read segment header: %w", err)
		}
		if n == 0 {
			return frameHeader{}, true, nil
		}
		return frameHeader{}, false, fmt.Errorf("%w: torn first frame header in segment %d", ErrCorruptDatabase, segID)
	}
	h := parseFrameHeader(hdr)
	if err := store.checkHeader(h); err != nil {
		return frameHeader{}, false, fmt.Errorf("segment %d: %w", segID, err)
	}
	return h, false, nil
}

// locateStartSegment returns the earliest segment that can hold a record in
// [fromNs, toNs], reading O(log S) first-frame headers. empty reports that no
// record of the store can fall within the window.
func locateStartSegment(store *storeHandle, segs []uint64, fromNs, toNs int64) (startSeg uint64, empty bool, err error) {
	return locateStartSegmentWith(segs, fromNs, toNs, func(id uint64) (frameHeader, bool, error) {
		return readFirstFrameHeader(store, id)
	})
}

// locateStartSegmentWith implements locateStartSegment over an injectable
// first-header reader.
func locateStartSegmentWith(segs []uint64, fromNs, toNs int64, readHdr func(uint64) (frameHeader, bool, error)) (uint64, bool, error) {
	if len(segs) == 0 {
		return 0, true, nil
	}
	// Only the trailing active segment may lack a first frame.
	lastHdr, lastEmpty, err := readHdr(segs[len(segs)-1])
	if err != nil {
		return 0, false, err
	}
	if lastEmpty {
		segs = segs[:len(segs)-1]
		if len(segs) == 0 {
			return 0, true, nil
		}
	}
	minTsAt := func(i int) (int64, error) {
		if i == len(segs)-1 && !lastEmpty {
			return lastHdr.minTs, nil
		}
		h, isEmpty, err := readHdr(segs[i])
		if err != nil {
			return 0, err
		}
		if isEmpty {
			return 0, fmt.Errorf("%w: closed segment %d has no frames", ErrCorruptDatabase, segs[i])
		}
		return h.minTs, nil
	}
	firstMin, err := minTsAt(0)
	if err != nil {
		return 0, false, err
	}
	if firstMin > toNs {
		return 0, true, nil
	}
	if firstMin >= fromNs {
		return segs[0], false, nil
	}
	// Invariant: minTs(segs[lo]) < fromNs; find the largest such index.
	lo, hi := 0, len(segs)-1
	for lo < hi {
		mid := lo + (hi-lo+1)/2
		m, err := minTsAt(mid)
		if err != nil {
			return 0, false, err
		}
		if m < fromNs {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return segs[lo], false, nil
}

// pruneSegmentsBefore deletes closed segments from the oldest upward while
// every record they hold is earlier than beforeNs, stopping at the first
// retained segment so numbering stays contiguous. The active segment is never
// deleted, and a corrupt closed segment is reported instead of deleted.
// cachedMaxTs maps closed segment IDs to known maximum timestamps; entries of
// deleted segments are removed.
func pruneSegmentsBefore(store *storeHandle, activeSegID uint64, beforeNs int64, cachedMaxTs map[uint64]int64) error {
	segs, err := listSegments(store.dir)
	if err != nil {
		return err
	}
	removed := false
	for _, id := range segs {
		if id >= activeSegID {
			break
		}
		expired, err := segmentExpired(store, id, activeSegID, beforeNs, cachedMaxTs)
		if err != nil {
			return err
		}
		if !expired {
			break
		}
		if err := removeSegmentFile(segmentPath(store.dir, id)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("tsdb: delete segment: %w", err)
		}
		delete(cachedMaxTs, id)
		removed = true
	}
	if removed {
		return syncDir(store.dir)
	}
	return nil
}

// segmentExpired reports whether every record of closed segment id is
// earlier than beforeNs, preferring the cache, then the first header of the
// next segment, and finally a header walk of the segment itself.
func segmentExpired(store *storeHandle, id, activeSegID uint64, beforeNs int64, cachedMaxTs map[uint64]int64) (bool, error) {
	if maxTs, ok := cachedMaxTs[id]; ok {
		return maxTs < beforeNs, nil
	}
	next, nextEmpty, err := readFirstFrameHeader(store, id+1)
	if err != nil {
		return false, err
	}
	if nextEmpty && id+1 < activeSegID {
		return false, fmt.Errorf("%w: closed segment %d has no frames", ErrCorruptDatabase, id+1)
	}
	if !nextEmpty && next.minTs < beforeNs {
		return true, nil
	}
	maxTs, err := scanSegmentMaxTs(store, id)
	if err != nil {
		return false, err
	}
	if cachedMaxTs != nil && len(cachedMaxTs) < maxClosedMaxTsCache {
		cachedMaxTs[id] = maxTs
	}
	return maxTs < beforeNs, nil
}
