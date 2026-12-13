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
	"hash/crc32"
	"io"
	"os"
)

// recoveredState describes the writable tail of a store after recovery.
type recoveredState struct {
	file           *os.File // active segment, read-write, positioned at activeSegBytes
	firstSegID     uint64
	activeSegID    uint64
	activeSegBytes int64
	lastTs         int64
	hasLastTs      bool
}

// recoverStoreTail validates the segment sequence of the store and truncates
// a torn or corrupt tail of the last segment, which is the only place a crash
// or power loss can leave damage. The previous (closed, immutable) segment is
// validated first so its maximum timestamp seeds the monotonic floor of the
// last segment. It creates segment 1 for an empty store, publishing segment 1
// as the writer's (still empty) active segment before the file exists, so
// readers of the same DB are bounded from the first byte on. The caller must
// reset the published tail if it abandons the writer.
func recoverStoreTail(store *storeHandle) (recoveredState, error) {
	segs, err := listSegments(store.dir)
	if err != nil {
		return recoveredState{}, err
	}
	if len(segs) == 0 {
		store.setTail(true, 1, 0)
		f, err := openSegmentFile(segmentPath(store.dir, 1), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return recoveredState{}, fmt.Errorf("tsdb: create first segment: %w", err)
		}
		if err := syncDir(store.dir); err != nil {
			_ = f.Close() // The sync error is the meaningful one.
			return recoveredState{}, err
		}
		return recoveredState{file: f, firstSegID: 1, activeSegID: 1}, nil
	}
	last := segs[len(segs)-1]
	var floor recoveredState
	if len(segs) > 1 {
		prevMaxTs, err := scanSegmentMaxTs(store, last-1)
		if err != nil {
			return recoveredState{}, err
		}
		floor.lastTs, floor.hasLastTs = prevMaxTs, true
	}
	f, err := openSegmentFile(segmentPath(store.dir, last), os.O_RDWR, 0)
	if err != nil {
		return recoveredState{}, fmt.Errorf("tsdb: open active segment: %w", err)
	}
	st, err := recoverSegmentTail(store, f, floor.lastTs, floor.hasLastTs)
	if err != nil {
		_ = f.Close() // The recovery error is the meaningful one.
		return recoveredState{}, err
	}
	st.firstSegID = segs[0]
	st.activeSegID = last
	return st, nil
}

// recoverSegmentTail walks every frame of f, verifying header invariants, the
// monotonic floor (starting at floorTs when hasFloor), and checksums, then
// truncates the file at the first invalid frame and positions f at the end of
// the last valid frame.
func recoverSegmentTail(store *storeHandle, f *os.File, floorTs int64, hasFloor bool) (recoveredState, error) {
	fi, err := f.Stat()
	if err != nil {
		return recoveredState{}, fmt.Errorf("tsdb: stat active segment: %w", err)
	}
	fileSize := fi.Size()
	var (
		st    = recoveredState{lastTs: floorTs, hasLastTs: hasFloor}
		pos   int64
		hdr   [frameHeaderSize]byte
		chunk = make([]byte, recoveryVerifyChunkSize)
	)
	for pos < fileSize {
		if fileSize-pos < frameHeaderSize {
			break
		}
		if _, err := f.ReadAt(hdr[:], pos); err != nil {
			return recoveredState{}, fmt.Errorf("tsdb: read frame header: %w", err)
		}
		h := parseFrameHeader(hdr)
		if store.checkHeader(h) != nil ||
			(st.hasLastTs && h.minTs < st.lastTs) ||
			int64(h.size) > fileSize-pos-frameHeaderSize {
			break
		}
		ok, err := verifyFramePayload(f, hdr[:], pos+frameHeaderSize, h, chunk)
		if err != nil {
			return recoveredState{}, err
		}
		if !ok {
			break
		}
		pos += frameHeaderSize + int64(h.size)
		st.lastTs, st.hasLastTs = h.maxTs, true
	}
	if pos < fileSize {
		if err := f.Truncate(pos); err != nil {
			return recoveredState{}, fmt.Errorf("tsdb: truncate torn segment tail: %w", err)
		}
		if err := f.Sync(); err != nil {
			return recoveredState{}, fmt.Errorf("tsdb: sync truncated segment: %w", err)
		}
	}
	if _, err := f.Seek(pos, io.SeekStart); err != nil {
		return recoveredState{}, fmt.Errorf("tsdb: seek active segment: %w", err)
	}
	st.file = f
	st.activeSegBytes = pos
	return st, nil
}

// verifyFramePayload streams the payload at off through CRC-32 IEEE using
// chunk as scratch and reports whether it matches the header checksum.
func verifyFramePayload(f *os.File, hdr []byte, off int64, h frameHeader, chunk []byte) (bool, error) {
	crc := crc32.Update(0, crc32.IEEETable, hdr[:frameHeaderSize-4])
	for left := int64(h.size); left > 0; {
		n := int64(len(chunk))
		if n > left {
			n = left
		}
		if _, err := f.ReadAt(chunk[:n], off); err != nil {
			if errors.Is(err, io.EOF) {
				return false, nil
			}
			return false, fmt.Errorf("tsdb: read frame payload: %w", err)
		}
		crc = crc32.Update(crc, crc32.IEEETable, chunk[:n])
		off += n
		left -= n
	}
	return crc == h.crc, nil
}

// scanSegmentMaxTs walks the frame headers of closed segment id and returns
// its maximum timestamp. A closed segment is immutable and never empty, so any
// structural inconsistency, including zero frames, is ErrCorruptDatabase.
func scanSegmentMaxTs(store *storeHandle, id uint64) (int64, error) {
	f, err := openSegmentFile(segmentPath(store.dir, id), os.O_RDONLY, 0)
	if err != nil {
		return 0, fmt.Errorf("tsdb: open segment: %w", err)
	}
	defer func() { _ = f.Close() }() // Read-only; close errors carry no data loss.
	fi, err := f.Stat()
	if err != nil {
		return 0, fmt.Errorf("tsdb: stat segment: %w", err)
	}
	size := fi.Size()
	if size == 0 {
		return 0, fmt.Errorf("%w: closed segment %d has no frames", ErrCorruptDatabase, id)
	}
	var (
		hdr     [frameHeaderSize]byte
		pos     int64
		maxTs   int64
		hasLast bool
	)
	for pos < size {
		if size-pos < frameHeaderSize {
			return 0, fmt.Errorf("%w: torn frame header in closed segment %d", ErrCorruptDatabase, id)
		}
		if _, err := f.ReadAt(hdr[:], pos); err != nil {
			return 0, fmt.Errorf("tsdb: read frame header: %w", err)
		}
		h := parseFrameHeader(hdr)
		if err := store.checkHeader(h); err != nil {
			return 0, fmt.Errorf("closed segment %d: %w", id, err)
		}
		if (hasLast && h.minTs < maxTs) || int64(h.size) > size-pos-frameHeaderSize {
			return 0, fmt.Errorf("%w: invalid frame header in closed segment %d", ErrCorruptDatabase, id)
		}
		pos += frameHeaderSize + int64(h.size)
		maxTs, hasLast = h.maxTs, true
	}
	return maxTs, nil
}
