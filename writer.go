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
	"sync/atomic"
	"time"
	"unsafe"
)

// Writer command opcodes.
const (
	opWrite uint8 = iota
	opFlush
	opDelete
	opClose
)

// writeCmd is a pooled request handed to writeLoop. resCh has capacity 1 and
// is drained by the submitter before the command returns to the pool.
type writeCmd[T any] struct {
	op    uint8
	ns    int64
	data  T
	resCh chan error
}

// segmentFile is the subset of *os.File the writer uses for its active
// segment. Tests substitute fault-injecting implementations.
type segmentFile interface {
	io.Writer
	io.Seeker
	Truncate(size int64) error
	Sync() error
	Close() error
}

// Writer appends timestamped records to a store with automatic internal batching and rotation.
type Writer[T any] struct {
	table   *Table[T]
	store   *storeHandle
	queueCh chan *writeCmd[T]
	cmdPool sync.Pool
	wg      sync.WaitGroup

	// mu guards closed. Submitters hold the read lock while enqueuing, so once
	// Close holds the write lock and sets closed, no further command can enter
	// queueCh and the close command is guaranteed to be processed last.
	mu        sync.RWMutex
	closed    bool
	closing   atomic.Bool // lock-free fast path mirror of closed
	closeOnce sync.Once

	// Owned exclusively by writeLoop.
	lock           *dirLock
	file           segmentFile
	enc            *batchEncoder
	tsBuf          []int64
	rowBuf         []T
	lastNs         int64
	hasLastNs      bool
	activeSegID    uint64
	activeSegBytes int64
	segmentLimit   int64
	activeMaxTs    int64
	closedMaxTs    map[uint64]int64

	// dirtyTail is set when a failed append may have left bytes past
	// activeSegBytes. No frame is appended, no segment is sealed, and no
	// flush reports success until repairTail has removed them.
	dirtyTail bool
	// orphanSeg is the ID of an empty next segment left on disk by a rotation
	// that could neither fsync the directory nor remove the new file. The
	// next rotation reuses it instead of failing on O_EXCL forever.
	orphanSeg uint64

	// Filesystem operations, replaceable by tests to inject failures.
	syncDirFn func(string) error
	removeFn  func(string) error
	openFn    func(string, int, os.FileMode) (segmentFile, error)
}

// openSegment adapts openSegmentFile to the segmentFile interface.
func openSegment(path string, flag int, perm os.FileMode) (segmentFile, error) {
	f, err := openSegmentFile(path, flag, perm)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// Writer opens an exclusive append-only writer for this store (guarded both in-process and
// across OS processes via a non-blocking kernel file lock), recovers any torn tail on the
// last segment, and starts the internal FIFO write loop.
func (t *Table[T]) Writer() (*Writer[T], error) {
	if t == nil || t.db == nil {
		return nil, ErrClosed
	}
	name := t.store.schema.name
	if err := t.db.reserveWriter(name); err != nil {
		return nil, err
	}
	// DB.Close waits for this opener, so it never returns while the lock
	// file, segment handle, or write loop of a half-built writer are alive.
	defer t.db.openWG.Done()
	w, err := newWriter(t)
	if err != nil {
		t.db.releaseWriter(name, nil)
		return nil, err
	}
	if err := t.db.registerWriter(name, w); err != nil {
		_ = w.Close() // The registration error is the meaningful one.
		return nil, err
	}
	return w, nil
}

// newWriter locks the store, recovers its tail, and starts writeLoop.
func newWriter[T any](t *Table[T]) (*Writer[T], error) {
	lock, err := acquireDirLock(t.store.dir)
	if err != nil {
		return nil, err
	}
	st, err := recoverStoreTail(t.store)
	if err != nil {
		t.store.setTail(false, 0, 0) // Recovery may have armed the tail of a new store.
		_ = lock.Release()           // The recovery error is the meaningful one.
		return nil, err
	}
	enc, err := newBatchEncoder(t.layout, t.store.schema.codec)
	if err != nil {
		t.store.setTail(false, 0, 0)
		_ = st.file.Close() // The encoder error is the meaningful one.
		_ = lock.Release()
		return nil, err
	}
	w := &Writer[T]{
		table:          t,
		store:          t.store,
		queueCh:        make(chan *writeCmd[T], defaultWriteQueueSize),
		lock:           lock,
		file:           st.file,
		enc:            enc,
		tsBuf:          make([]int64, 0, t.layout.maxBatchRows),
		rowBuf:         make([]T, 0, t.layout.maxBatchRows),
		lastNs:         st.lastTs,
		hasLastNs:      st.hasLastTs,
		activeSegID:    st.activeSegID,
		activeSegBytes: st.activeSegBytes,
		segmentLimit:   int64(t.store.schema.segmentSize), //nolint:gosec // Validated to at most 1<<62.
		activeMaxTs:    st.lastTs,
		closedMaxTs:    make(map[uint64]int64),
		syncDirFn:      syncDir,
		removeFn:       removeSegmentFile,
		openFn:         openSegment,
	}
	w.cmdPool.New = func() any { return &writeCmd[T]{resCh: make(chan error, 1)} }
	w.store.setTail(true, w.activeSegID, w.activeSegBytes)
	w.wg.Add(1)
	go w.writeLoop()
	return w, nil
}

// Write enqueues (indexTime, data) in strict FIFO arrival order. Full batches are automatically
// encoded, compressed, and written to segment files. Safe for concurrent goroutines.
func (w *Writer[T]) Write(indexTime time.Time, data T) error {
	if w == nil || w.closing.Load() {
		return ErrClosed
	}
	ns, err := timeToUnixNano(indexTime)
	if err != nil {
		return err
	}
	cmd, _ := w.cmdPool.Get().(*writeCmd[T])
	cmd.op, cmd.ns, cmd.data = opWrite, ns, data
	err = w.submit(cmd)
	w.cmdPool.Put(cmd)
	return err
}

// Flush writes any partial in-memory batch to disk and fsyncs the active segment file.
func (w *Writer[T]) Flush() error {
	if w == nil {
		return ErrClosed
	}
	cmd, _ := w.cmdPool.Get().(*writeCmd[T])
	cmd.op = opFlush
	err := w.submit(cmd)
	w.cmdPool.Put(cmd)
	return err
}

// DeleteBefore removes closed segment files whose records all have timestamps strictly
// earlier than before. Never deletes the active segment or segments containing timestamps >= before.
func (w *Writer[T]) DeleteBefore(before time.Time) error {
	if w == nil || w.closing.Load() {
		return ErrClosed
	}
	ns, err := timeToUnixNano(before)
	if err != nil {
		return err
	}
	cmd, _ := w.cmdPool.Get().(*writeCmd[T])
	cmd.op, cmd.ns = opDelete, ns
	err = w.submit(cmd)
	w.cmdPool.Put(cmd)
	return err
}

// Close flushes any remaining buffered rows to disk, fsyncs and closes the active segment,
// stops the internal write loop, and releases the OS writer lock. Idempotent.
func (w *Writer[T]) Close() error {
	if w == nil {
		return ErrClosed
	}
	var err error
	w.closeOnce.Do(func() {
		w.closing.Store(true)
		w.mu.Lock()
		w.closed = true
		w.mu.Unlock()
		// No other goroutine can enqueue now, so the close command is the last
		// one writeLoop processes; every accepted command before it completes.
		cmd := &writeCmd[T]{op: opClose, resCh: make(chan error, 1)}
		w.queueCh <- cmd
		err = <-cmd.resCh
		w.wg.Wait()
		w.table.db.releaseWriter(w.store.schema.name, w)
	})
	return err
}

// submit hands cmd to writeLoop and waits for its result.
func (w *Writer[T]) submit(cmd *writeCmd[T]) error {
	w.mu.RLock()
	if w.closed {
		w.mu.RUnlock()
		return ErrClosed
	}
	w.queueCh <- cmd
	w.mu.RUnlock()
	return <-cmd.resCh
}

// writeLoop owns all writer state and serves commands in FIFO order.
func (w *Writer[T]) writeLoop() {
	defer w.wg.Done()
	for {
		cmd := <-w.queueCh
		switch cmd.op {
		case opWrite:
			cmd.resCh <- w.handleWrite(cmd.ns, &cmd.data)
		case opFlush:
			cmd.resCh <- w.flush()
		case opDelete:
			prevCached := len(w.closedMaxTs)
			err := pruneSegmentsBefore(w.store, w.activeSegID, cmd.ns, w.closedMaxTs)
			w.compactClosedMaxTs(prevCached)
			cmd.resCh <- err
		default:
			cmd.resCh <- w.shutdown()
			return
		}
	}
}

// handleWrite appends one record and writes the batch once it is full. A
// failed write rolls the record back, so an error always means the record
// was not stored.
func (w *Writer[T]) handleWrite(ns int64, data *T) error {
	if w.hasLastNs && ns < w.lastNs {
		return ErrTimestampOutOfOrder
	}
	if len(w.rowBuf) == cap(w.rowBuf) {
		// A previous batch write failed; retry before accepting more rows.
		if err := w.writeBatch(); err != nil {
			return err
		}
	}
	prevNs, prevHas := w.lastNs, w.hasLastNs
	w.tsBuf = append(w.tsBuf, ns)
	w.rowBuf = append(w.rowBuf, *data)
	w.lastNs, w.hasLastNs = ns, true
	if len(w.rowBuf) < cap(w.rowBuf) {
		return nil
	}
	if err := w.writeBatch(); err != nil {
		w.tsBuf = w.tsBuf[:len(w.tsBuf)-1]
		w.rowBuf = w.rowBuf[:len(w.rowBuf)-1]
		w.lastNs, w.hasLastNs = prevNs, prevHas
		return err
	}
	return nil
}

// flush writes any partial batch and fsyncs the active segment. It never
// reports success while the active segment carries a dirty tail.
func (w *Writer[T]) flush() error {
	if err := w.repairTail(); err != nil {
		return err
	}
	if len(w.rowBuf) > 0 {
		if err := w.writeBatch(); err != nil {
			return err
		}
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("tsdb: sync segment: %w", err)
	}
	return nil
}

// shutdown flushes buffered rows, closes the active segment, and releases
// the store lock. It always releases every resource. A dirty tail that could
// not be repaired stays on the last segment, where the next writer open
// truncates it.
func (w *Writer[T]) shutdown() error {
	flushErr := w.flush()
	closeErr := w.file.Close()
	w.store.setTail(false, 0, 0)
	lockErr := w.lock.Release()
	w.tsBuf, w.rowBuf, w.enc = nil, nil, nil
	if closeErr != nil {
		closeErr = fmt.Errorf("tsdb: close segment: %w", closeErr)
	}
	return errors.Join(flushErr, closeErr, lockErr)
}

// repairTail removes bytes a failed append may have left past activeSegBytes
// and restores the file offset. It is a no-op on a clean tail and clears the
// dirty flag only after both the truncate and the seek succeeded.
func (w *Writer[T]) repairTail() error {
	if !w.dirtyTail {
		return nil
	}
	if err := w.file.Truncate(w.activeSegBytes); err != nil {
		return fmt.Errorf("tsdb: truncate partial segment write: %w", err)
	}
	if _, err := w.file.Seek(w.activeSegBytes, io.SeekStart); err != nil {
		return fmt.Errorf("tsdb: seek after partial segment write: %w", err)
	}
	w.dirtyTail = false
	return nil
}

// writeBatch encodes the buffered rows into one frame, rotates the segment
// if the frame would overflow it, and appends the frame with one Write call.
// On failure the rows stay buffered.
func (w *Writer[T]) writeBatch() error {
	if err := w.repairTail(); err != nil {
		return err
	}
	n := len(w.rowBuf)
	frame, err := w.enc.encode(w.tsBuf, unsafe.Pointer(unsafe.SliceData(w.rowBuf)), n) //nolint:gosec // Audited: rowBuf matches the compiled layout of T.
	if err != nil {
		return err
	}
	frameBytes := int64(len(frame))
	if w.activeSegBytes > 0 && w.activeSegBytes+frameBytes > w.segmentLimit {
		if err := w.rotate(); err != nil {
			return err
		}
	}
	if _, err := w.file.Write(frame); err != nil {
		// Bytes may have reached the file past activeSegBytes. Mark the tail
		// dirty and try to repair it now; if that fails, every later append,
		// flush, and rotation retries the repair first.
		w.dirtyTail = true
		_ = w.repairTail() // The write error is the meaningful one.
		return fmt.Errorf("tsdb: write segment: %w", err)
	}
	w.activeSegBytes += frameBytes
	w.activeMaxTs = w.tsBuf[n-1]
	w.tsBuf, w.rowBuf = w.tsBuf[:0], w.rowBuf[:0]
	w.store.setTail(true, w.activeSegID, w.activeSegBytes)
	return nil
}

// rotate seals the active segment and opens the next one. The new file is
// created before the old one is closed, so a failure leaves the writer on
// its current segment.
func (w *Writer[T]) rotate() error {
	if w.activeSegID == math.MaxUint64 {
		return errors.New("tsdb: segment id space exhausted")
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("tsdb: sync segment: %w", err)
	}
	next := w.activeSegID + 1
	nextPath := segmentPath(w.store.dir, next)
	f, err := w.createNextSegment(next, nextPath)
	if err != nil {
		return err
	}
	if err := w.syncDirFn(w.store.dir); err != nil {
		// Best-effort cleanup; the sync error is the meaningful one. An empty
		// next segment that cannot be removed is a valid trailing segment
		// and is reused by the next rotation.
		_ = f.Close()
		if rerr := w.removeFn(nextPath); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			w.orphanSeg = next
		}
		return err
	}
	// The sealed segment is already fsynced, so a close failure cannot lose
	// data; the handle is released either way.
	_ = w.file.Close()
	w.recordClosedMaxTs(w.activeSegID, w.activeMaxTs)
	w.file, w.activeSegID, w.activeSegBytes = f, next, 0
	w.orphanSeg = 0
	w.store.setTail(true, w.activeSegID, 0)
	return nil
}

// createNextSegment creates segment next, or reopens it when it is the empty
// orphan of an earlier failed rotation.
func (w *Writer[T]) createNextSegment(next uint64, path string) (segmentFile, error) {
	f, err := w.openFn(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err == nil {
		return f, nil
	}
	if !errors.Is(err, fs.ErrExist) || w.orphanSeg != next {
		return nil, fmt.Errorf("tsdb: create segment: %w", err)
	}
	f, err = w.openFn(path, os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("tsdb: reopen orphaned segment: %w", err)
	}
	end, err := f.Seek(0, io.SeekEnd)
	if err != nil || end != 0 {
		_ = f.Close() // The validation error is the meaningful one.
		if err != nil {
			return nil, fmt.Errorf("tsdb: inspect orphaned segment: %w", err)
		}
		return nil, fmt.Errorf("%w: orphaned segment %d is not empty", ErrCorruptDatabase, next)
	}
	return f, nil
}

// recordClosedMaxTs caches maxTs for sealed segment segID while bounding the
// cache to maxClosedMaxTsCache entries across long-running archival workloads.
func (w *Writer[T]) recordClosedMaxTs(segID uint64, maxTs int64) {
	if len(w.closedMaxTs) >= maxClosedMaxTsCache {
		const keep = maxClosedMaxTsCache / 2
		var floor uint64
		if segID > keep {
			floor = segID - keep
		}
		next := make(map[uint64]int64, keep+1)
		for id, ts := range w.closedMaxTs {
			if id > floor {
				next[id] = ts
			}
		}
		w.closedMaxTs = next
	}
	w.closedMaxTs[segID] = maxTs
}

// compactClosedMaxTs reallocates closedMaxTs after a large retention prune so
// Go map bucket arrays do not stay pinned at historical peak sizes.
func (w *Writer[T]) compactClosedMaxTs(prevLen int) {
	cur := len(w.closedMaxTs)
	if prevLen <= 64 || cur*4 > prevLen {
		return
	}
	next := make(map[uint64]int64, cur)
	for id, ts := range w.closedMaxTs {
		next[id] = ts
	}
	w.closedMaxTs = next
}
