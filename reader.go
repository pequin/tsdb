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
	"math"
	"os"
	"sync"
	"time"
	"unsafe"
)

// Reader command opcodes.
const (
	opRead uint8 = iota
	opReadClose
)

// readCmd is a pooled request handed to readLoop. readLoop fills the result
// fields before signaling done, so arbitrarily large row types never travel
// through a channel by value.
type readCmd[T any] struct {
	op   uint8
	ok   bool
	ns   int64
	data T
	err  error
	done chan struct{}
}

// maxPositionAttempts bounds retries when segments disappear while a reader
// positions itself, which happens only during concurrent DeleteBefore calls.
const maxPositionAttempts = 8

// maxRaceRetries bounds how often one frame is re-read after an unbounded
// read overlapped a writer of this DB attaching. Once the writer is attached
// every further read of its segment is bounded, so one retry suffices in
// practice; the second covers a writer that attaches and detaches again.
const maxRaceRetries = 2

// Reader streams timestamped records in strict write order over a requested time window.
type Reader[T any] struct {
	table   *Table[T]
	store   *storeHandle
	fromNs  int64
	toNs    int64
	queueCh chan *readCmd[T]
	cmdPool sync.Pool
	wg      sync.WaitGroup

	// mu guards closed; see Writer for the enqueue protocol.
	mu        sync.RWMutex
	closed    bool
	closeOnce sync.Once

	// Owned exclusively by readLoop.
	dec        *batchDecoder
	tsBuf      []int64
	rowBuf     []T
	curIdx     int
	curEnd     int
	positioned bool
	exhausted  bool
	file       *os.File
	segID      uint64
	pos        int64
	hdr        [frameHeaderSize]byte
	probe      [1]byte
	// frameLimited and frameEpoch record the committed-limit state under which
	// the current frame header was read, for the payload reads that follow.
	frameLimited bool
	frameEpoch   uint64
}

// Reader opens a concurrent-safe sequential reader over the inclusive time window [from, to].
// Pass a zero time.Time{} for from to start at the earliest record, and a zero time.Time{}
// for to to read through the latest record.
func (t *Table[T]) Reader(from, to time.Time) (*Reader[T], error) {
	if t == nil || t.db == nil {
		return nil, ErrClosed
	}
	if err := t.db.beginReaderOpen(); err != nil {
		return nil, err
	}
	// DB.Close waits for this opener; see Table.Writer.
	defer t.db.openWG.Done()
	fromNs, toNs, err := parseReaderBounds(from, to)
	if err != nil {
		return nil, err
	}
	dec, err := newBatchDecoder(t.layout, t.store.schema.codec)
	if err != nil {
		return nil, err
	}
	r := &Reader[T]{
		table:   t,
		store:   t.store,
		fromNs:  fromNs,
		toNs:    toNs,
		queueCh: make(chan *readCmd[T], defaultReadQueueSize),
		dec:     dec,
		tsBuf:   make([]int64, t.layout.maxBatchRows),
		rowBuf:  make([]T, t.layout.maxBatchRows),
	}
	r.cmdPool.New = func() any { return &readCmd[T]{done: make(chan struct{}, 1)} }
	r.wg.Add(1)
	go r.readLoop()
	if err := t.db.registerReader(r); err != nil {
		_ = r.Close() // The registration error is the meaningful one.
		return nil, err
	}
	return r, nil
}

// Read returns the next (indexTime, data) pair in strict write order.
// When all records in the requested range have been read, Read returns (time.Time{}, zero, nil)
// where indexTime.IsZero() is true, never io.EOF. Non-nil err indicates an operational or
// integrity error. Safe for concurrent goroutines and performs zero heap allocations in steady state.
func (r *Reader[T]) Read() (indexTime time.Time, data T, err error) {
	if r == nil {
		return time.Time{}, data, ErrClosed
	}
	cmd, _ := r.cmdPool.Get().(*readCmd[T])
	cmd.op = opRead
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		r.cmdPool.Put(cmd)
		return time.Time{}, data, ErrClosed
	}
	r.queueCh <- cmd
	r.mu.RUnlock()
	<-cmd.done
	ok, ns, err := cmd.ok, cmd.ns, cmd.err
	if ok {
		data = cmd.data
	}
	cmd.err = nil
	r.cmdPool.Put(cmd)
	if err != nil || !ok {
		var zero T
		return time.Time{}, zero, err
	}
	return unixNanoToTime(ns), data, nil
}

// Close stops the internal read loop and closes any open segment file descriptor. Idempotent.
func (r *Reader[T]) Close() error {
	if r == nil {
		return ErrClosed
	}
	var err error
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
		cmd := &readCmd[T]{op: opReadClose, done: make(chan struct{}, 1)}
		r.queueCh <- cmd
		<-cmd.done
		err = cmd.err
		r.wg.Wait()
		r.table.db.releaseReader(r)
	})
	return err
}

// readLoop owns all reader state and serves commands in FIFO order.
func (r *Reader[T]) readLoop() {
	defer r.wg.Done()
	for {
		cmd := <-r.queueCh
		if cmd.op == opReadClose {
			if r.file != nil {
				if err := r.file.Close(); err != nil {
					cmd.err = fmt.Errorf("tsdb: close segment: %w", err)
				}
				r.file = nil
			}
			r.tsBuf, r.rowBuf, r.dec = nil, nil, nil
			cmd.done <- struct{}{}
			return
		}
		cmd.ok, cmd.err = false, nil
		idx, ok, err := r.next()
		if ok {
			cmd.ok, cmd.ns, cmd.data = true, r.tsBuf[idx], r.rowBuf[idx]
		}
		cmd.err = err
		cmd.done <- struct{}{}
	}
}

// next returns the buffer index of the next record in range, or ok=false
// at the current end of the range.
func (r *Reader[T]) next() (idx int, ok bool, err error) {
	for {
		if r.curIdx < r.curEnd {
			idx = r.curIdx
			r.curIdx++
			return idx, true, nil
		}
		if r.exhausted {
			return 0, false, nil
		}
		if !r.positioned {
			positioned, err := r.position()
			if err != nil || !positioned {
				return 0, false, err
			}
		}
		loaded, err := r.loadNextFrame()
		if err != nil || !loaded {
			return 0, false, err
		}
	}
}

// position opens the earliest segment that can hold a record in range. It
// returns false while the store has no frames yet, or once the whole store
// is known to lie after the window.
func (r *Reader[T]) position() (bool, error) {
	for attempt := 0; attempt < maxPositionAttempts; attempt++ {
		segs, err := listSegments(r.store.dir)
		if err != nil {
			return false, err
		}
		if len(segs) == 0 {
			return false, nil
		}
		start, empty, err := locateStartSegment(r.store, segs, r.fromNs, r.toNs)
		if errors.Is(err, fs.ErrNotExist) {
			continue // A concurrent DeleteBefore removed a segment; relist.
		}
		if err != nil {
			return false, err
		}
		if empty {
			h, noFrames, err := readFirstFrameHeader(r.store, segs[0])
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return false, err
			}
			if !noFrames && h.minTs > r.toNs {
				r.exhausted = true // Every future record is later still.
			}
			return false, nil
		}
		f, err := openSegmentFile(segmentPath(r.store.dir, start), os.O_RDONLY, 0)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf("tsdb: open segment: %w", err)
		}
		r.file, r.segID, r.pos, r.positioned = f, start, 0, true
		return true, nil
	}
	return false, fmt.Errorf("tsdb: segments changed while positioning reader: %w", ErrSegmentDeleted)
}

// probeFrame reads the frame header at the cursor. It returns false at a
// clean end of the currently readable data. A probe that read without a
// limit is repeated once if a writer of this DB attached meanwhile, so an
// append in flight is never mistaken for damage. The limit state used for the
// returned header is kept for the payload reads that follow.
func (r *Reader[T]) probeFrame() (frameHeader, bool, error) {
	for attempt := 0; ; attempt++ {
		limit, limited, epoch := r.store.committedState(r.segID)
		r.frameLimited, r.frameEpoch = limited, epoch
		h, found, err := r.probeFrameOnce(limit, limited)
		if !limited && r.store.afterUnboundedRead != nil {
			r.store.afterUnboundedRead()
		}
		if !errors.Is(err, ErrCorruptDatabase) || limited || attempt > 0 || !r.store.unboundedReadRaced(r.segID, epoch) {
			return h, found, err
		}
	}
}

// probeFrameOnce reads and validates the frame header at the cursor under the
// given committed limit.
func (r *Reader[T]) probeFrameOnce(limit int64, limited bool) (frameHeader, bool, error) {
	if limited && r.pos >= limit {
		return frameHeader{}, false, nil
	}
	if limited && limit-r.pos < frameHeaderSize {
		return frameHeader{}, false, fmt.Errorf("%w: committed end of segment %d splits a frame header", ErrCorruptDatabase, r.segID)
	}
	n, err := r.file.ReadAt(r.hdr[:], r.pos)
	if n == 0 && errors.Is(err, io.EOF) {
		return frameHeader{}, false, nil
	}
	if n < frameHeaderSize {
		if err != nil && !errors.Is(err, io.EOF) {
			return frameHeader{}, false, fmt.Errorf("tsdb: read frame header: %w", err)
		}
		return frameHeader{}, false, fmt.Errorf("%w: torn frame header in segment %d", ErrCorruptDatabase, r.segID)
	}
	h := parseFrameHeader(r.hdr)
	if err := r.dec.checkHeader(h); err != nil {
		return frameHeader{}, false, err
	}
	if limited && limit-r.pos-frameHeaderSize < int64(h.size) {
		return frameHeader{}, false, fmt.Errorf("%w: frame crosses committed end of segment %d", ErrCorruptDatabase, r.segID)
	}
	return h, true, nil
}

// loadNextFrame decodes the next frame overlapping the window into the row
// buffers. It returns false at the current end of the range.
func (r *Reader[T]) loadNextFrame() (bool, error) {
	retries := 0
	for {
		h, found, err := r.probeFrame()
		if err != nil {
			return false, err
		}
		if !found {
			advanced, err := r.advanceSegment()
			if err != nil || !advanced {
				return false, err
			}
			continue
		}
		if h.minTs > r.toNs {
			r.exhausted = true
			return false, nil
		}
		if int64(h.size) > math.MaxInt64-frameHeaderSize-r.pos {
			return false, fmt.Errorf("%w: frame end overflows the file offset range in segment %d", ErrCorruptDatabase, r.segID)
		}
		frameEnd := r.pos + frameHeaderSize + int64(h.size)
		if h.maxTs < r.fromNs {
			if err := r.checkFrameEnd(frameEnd); err != nil {
				if r.retryAfterRace(err, &retries) {
					continue
				}
				return false, err
			}
			r.pos = frameEnd
			continue
		}
		payload := r.dec.payloadBuf(h.size)
		n, err := r.file.ReadAt(payload, r.pos+frameHeaderSize)
		if n < len(payload) {
			if err != nil && !errors.Is(err, io.EOF) {
				return false, fmt.Errorf("tsdb: read frame payload: %w", err)
			}
			err = fmt.Errorf("%w: torn frame payload in segment %d", ErrCorruptDatabase, r.segID)
			if r.retryAfterRace(err, &retries) {
				continue
			}
			return false, err
		}
		rows, err := r.dec.decode(&r.hdr, payload, r.tsBuf, unsafe.Pointer(unsafe.SliceData(r.rowBuf))) //nolint:gosec // Audited: rowBuf matches the compiled layout of T.
		if err != nil {
			if r.retryAfterRace(err, &retries) {
				continue
			}
			return false, err
		}
		r.pos = frameEnd
		start, end := 0, rows
		if h.minTs < r.fromNs {
			start = searchTs(r.tsBuf[:rows], r.fromNs, false)
		}
		if h.maxTs > r.toNs {
			end = searchTs(r.tsBuf[:rows], r.toNs, true)
			r.exhausted = true
		}
		r.curIdx, r.curEnd = start, end
		if start < end || r.exhausted {
			return start < end, nil
		}
	}
}

// retryAfterRace reports whether a corruption error on the current frame may
// stem from an unbounded read that overlapped a writer of this DB attaching,
// in which case the frame is re-probed (at most twice) with the cursor
// unchanged.
func (r *Reader[T]) retryAfterRace(err error, retries *int) bool {
	if !errors.Is(err, ErrCorruptDatabase) || r.frameLimited || *retries >= maxRaceRetries {
		return false
	}
	if !r.store.unboundedReadRaced(r.segID, r.frameEpoch) {
		return false
	}
	*retries++
	return true
}

// checkFrameEnd verifies that a skipped frame is fully present on disk.
func (r *Reader[T]) checkFrameEnd(frameEnd int64) error {
	if r.frameLimited {
		return nil // probeFrame already bounded the frame by the committed size.
	}
	n, err := r.file.ReadAt(r.probe[:], frameEnd-1)
	if n == 1 {
		return nil
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("tsdb: read frame payload: %w", err)
	}
	return fmt.Errorf("%w: torn frame payload in segment %d", ErrCorruptDatabase, r.segID)
}

// advanceSegment moves the cursor from the end of segment S to S+1. It
// returns false if S is still the latest segment with data, and
// ErrSegmentDeleted if S+1 was already removed by DeleteBefore.
func (r *Reader[T]) advanceSegment() (bool, error) {
	if r.segID == math.MaxUint64 {
		return false, nil // The last possible segment has no successor.
	}
	next := r.segID + 1
	f, err := openSegmentFile(segmentPath(r.store.dir, next), os.O_RDONLY, 0)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return false, fmt.Errorf("tsdb: open segment: %w", err)
		}
		segs, err := listSegments(r.store.dir)
		if err != nil {
			return false, err
		}
		if len(segs) > 0 && segs[0] > next {
			return false, fmt.Errorf("%w: segment %d", ErrSegmentDeleted, next)
		}
		return false, nil
	}
	// S+1 is created only after S is sealed, so re-probe S once to pick up
	// frames appended between the end-of-file observation and the rotation.
	if _, found, err := r.probeFrame(); err != nil || found {
		_ = f.Close() // Read-only; close errors carry no data loss.
		return found, err
	}
	// Switch only once S+1 holds committed data. An empty S+1 is either being
	// set up by a rotation that may still roll back (and unlink it), or the
	// orphan of a failed rotation; following it could strand the reader on an
	// unlinked file while new frames keep arriving in S.
	if ready, err := r.segmentHasData(f, next); err != nil || !ready {
		_ = f.Close() // Read-only; close errors carry no data loss.
		return false, err
	}
	_ = r.file.Close() // Read-only; close errors carry no data loss.
	r.file, r.segID, r.pos = f, next, 0
	return true, nil
}

// segmentHasData reports whether the freshly opened segment id holds at least
// one committed byte. An empty segment followed by another segment is a
// corrupt closed segment.
func (r *Reader[T]) segmentHasData(f *os.File, id uint64) (bool, error) {
	if limit, limited := r.store.committedLimit(id); limited {
		return limit > 0, nil
	}
	n, err := f.ReadAt(r.probe[:], 0)
	if n == 1 {
		return true, nil
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return false, fmt.Errorf("tsdb: read segment: %w", err)
	}
	if id == math.MaxUint64 {
		return false, nil
	}
	if _, serr := os.Stat(segmentPath(r.store.dir, id+1)); serr == nil {
		// Another writer may have populated id and rotated to id+1 between the
		// initial empty read and the stat check; re-check id once before
		// declaring a closed segment empty.
		if limit, limited := r.store.committedLimit(id); limited {
			return limit > 0, nil
		}
		n, err = f.ReadAt(r.probe[:], 0)
		if n == 1 {
			return true, nil
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return false, fmt.Errorf("tsdb: read segment: %w", err)
		}
		return false, fmt.Errorf("%w: closed segment %d has no frames", ErrCorruptDatabase, id)
	}
	return false, nil
}

// searchTs returns the first index i in ts with ts[i] >= target, or with
// ts[i] > target when after is true. ts is non-decreasing.
func searchTs(ts []int64, target int64, after bool) int {
	lo, hi := 0, len(ts)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if ts[mid] < target || (after && ts[mid] == target) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}
