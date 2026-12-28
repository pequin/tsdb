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
func recoverStoreTail(store *storeHandle, syncDir func(string) error) (recoveredState, error) {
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
	// The writer that created the segment may have been killed before it made the
	// name durable. Then a Flush of this one would keep the data of a file that
	// a power loss can still take away.
	if err := syncDir(store.dir); err != nil {
		_ = f.Close() // The sync error is the meaningful one.
		return recoveredState{}, err
	}
	if err := store.cutUnsynced(f, last); err != nil {
		_ = f.Close() // The truncate error is the meaningful one.
		return recoveredState{}, err
	}
	// If only the process has crashed and not the machine, frames may still be on
	// their way to the disk.
	if err := f.Sync(); err != nil {
		_ = f.Close() // The sync error is the meaningful one.
		return recoveredState{}, fmt.Errorf("tsdb: sync active segment: %w", err)
	}
	// And a writer may have been killed after its fsync had failed and before it
	// cut off what was not written. The next fsync, the one above, succeeds all the
	// same, and the system gives the lost frames back from memory, so what counts
	// is read from the disk.
	disk, release, err := openDisk(f)
	if err != nil {
		_ = f.Close() // The open error is the meaningful one.
		return recoveredState{}, err
	}
	defer release()
	st, err := recoverSegmentTail(store, f, disk, floor.lastTs, floor.hasLastTs)
	if err != nil {
		_ = f.Close() // The recovery error is the meaningful one.
		return recoveredState{}, err
	}
	st.firstSegID = segs[0]
	st.activeSegID = last
	return st, nil
}

// recoverSegmentTail walks every frame of f, read through disk, verifying header invariants, the
// monotonic floor (starting at floorTs when hasFloor), and checksums, then
// truncates the file at the first invalid frame and positions f at the end of
// the last valid frame. If a valid frame follows the invalid one, this is not
// what a crash leaves behind but damage to data that was complete: then the
// file is not touched, and the error is ErrCorruptDatabase.
func recoverSegmentTail(store *storeHandle, f *os.File, disk io.ReaderAt, floorTs int64, hasFloor bool) (recoveredState, error) {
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
		if _, err := disk.ReadAt(hdr[:], pos); err != nil {
			return recoveredState{}, fmt.Errorf("tsdb: read frame header: %w", err)
		}
		h := parseFrameHeader(hdr)
		if store.checkHeader(h) != nil ||
			(st.hasLastTs && h.minTs < st.lastTs) ||
			int64(h.size) > fileSize-pos-frameHeaderSize {
			break
		}
		ok, err := verifyFramePayload(disk, hdr[:], pos+frameHeaderSize, h, chunk)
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
		next, found, err := findFrame(store, disk, pos+1, fileSize, st, chunk)
		if err != nil {
			return recoveredState{}, err
		}
		if found {
			return recoveredState{}, fmt.Errorf("%w: the last segment is damaged at byte %d, and there is data from byte %d on", ErrCorruptDatabase, pos, next)
		}
		if err := f.Truncate(pos); err != nil {
			return recoveredState{}, fmt.Errorf("tsdb: truncate torn segment tail: %w", err)
		}
		if err := f.Sync(); err != nil {
			return recoveredState{}, fmt.Errorf("tsdb: sync recovered segment: %w", err)
		}
	}
	if _, err := f.Seek(pos, io.SeekStart); err != nil {
		return recoveredState{}, fmt.Errorf("tsdb: seek active segment: %w", err)
	}
	st.file = f
	st.activeSegBytes = pos
	return st, nil
}

// findFrame looks for a valid frame that begins between from and size and goes
// on from the state st, byte by byte. A header has so many constraints that
// hardly any other bytes pass for one, and the checksum decides.
func findFrame(store *storeHandle, disk io.ReaderAt, from, size int64, st recoveredState, chunk []byte) (pos int64, found bool, err error) {
	buf := make([]byte, recoveryVerifyChunkSize)
	for from+frameHeaderSize <= size {
		n, err := disk.ReadAt(buf[:min(int64(len(buf)), size-from)], from)
		if err != nil {
			return 0, false, fmt.Errorf("tsdb: read damaged segment: %w", err)
		}
		last := n - frameHeaderSize
		for i := 0; i <= last; i++ {
			hdr := [frameHeaderSize]byte(buf[i:])
			h := parseFrameHeader(hdr)
			pos = from + int64(i)
			if h.rows == 0 || int64(h.rows) > int64(store.maxBatchRows) ||
				int64(h.size) > size-pos-frameHeaderSize ||
				(st.hasLastTs && h.minTs < st.lastTs) || store.checkHeader(h) != nil {
				continue
			}
			ok, err := verifyFramePayload(disk, hdr[:], pos+frameHeaderSize, h, chunk)
			if ok || err != nil {
				return pos, ok, err
			}
		}
		from += int64(last) + 1
	}
	return 0, false, nil
}

// verifyFramePayload streams the payload at off through CRC-32 IEEE using
// chunk as scratch and reports whether it matches the header checksum.
func verifyFramePayload(disk io.ReaderAt, hdr []byte, off int64, h frameHeader, chunk []byte) (bool, error) {
	crc := crc32.Update(0, crc32.IEEETable, hdr[:frameHeaderSize-4])
	for left := int64(h.size); left > 0; {
		n := int64(len(chunk))
		if n > left {
			n = left
		}
		if _, err := disk.ReadAt(chunk[:n], off); err != nil {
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
