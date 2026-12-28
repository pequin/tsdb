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
	"math"
	"os"
	"sync"
	"time"
	"unsafe"
)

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
	table *Table[T]
	store *storeHandle

	mu     sync.Mutex // guards everything below
	closed bool

	// failed is why the writer has given up: an fsync did not succeed. After
	// that the kernel may have dropped what was to be written and still report
	// success next time, so nothing can be promised any more.
	failed error

	lock           *dirLock
	file           segmentFile
	tsBuf          []int64
	rowBuf         []T
	lastNs         int64
	hasLastNs      bool
	activeSegID    uint64
	activeSegBytes int64 // complete frames
	syncedBytes    int64 // of them, known to be on disk
	segmentLimit   int64

	// dirtyTail is set when a failed append may have left bytes past
	// activeSegBytes. No frame is appended, no segment is sealed, and no
	// flush reports success until repairTail has removed them.
	dirtyTail bool

	// Filesystem operations, replaceable by tests to inject failures.
	syncDirFn func(string) error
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
// last segment.
//
// A torn tail is what a crash leaves: nothing readable follows it. If something does, the
// segment has been damaged later, and Writer returns ErrCorruptDatabase and leaves the file
// as it is.
func (t *Table[T]) Writer() (*Writer[T], error) {
	if t == nil || t.db == nil {
		return nil, ErrClosed
	}
	name := t.store.schema.name
	if err := t.db.reserveWriter(name); err != nil {
		return nil, err
	}
	// DB.Close waits for this opener, so it never returns while the lock
	// file or the segment handle of a half-built writer are open.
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

// newWriter locks the store and recovers its tail.
func newWriter[T any](t *Table[T]) (*Writer[T], error) {
	lock, err := acquireDirLock(t.store.dir)
	if err != nil {
		return nil, err
	}
	st, err := recoverStoreTail(t.store, syncDir)
	if err != nil {
		t.store.setTail(false, 0, 0) // Recovery may have armed the tail of a new store.
		_ = lock.Release()           // The recovery error is the meaningful one.
		return nil, err
	}
	w := &Writer[T]{
		table:          t,
		store:          t.store,
		lock:           lock,
		file:           st.file,
		tsBuf:          make([]int64, 0, t.layout.maxBatchRows),
		rowBuf:         make([]T, 0, t.layout.maxBatchRows),
		lastNs:         st.lastTs,
		hasLastNs:      st.hasLastTs,
		activeSegID:    st.activeSegID,
		activeSegBytes: st.activeSegBytes,
		syncedBytes:    st.activeSegBytes,
		segmentLimit:   int64(t.store.schema.segmentSize), //nolint:gosec // Validated to at most 1<<62.
		syncDirFn:      syncDir,
		openFn:         openSegment,
	}
	w.store.setTail(true, w.activeSegID, w.activeSegBytes)
	return w, nil
}

// use locks the writer for one operation. The caller unlocks mu if there is no
// error.
func (w *Writer[T]) use() error {
	if w == nil {
		return ErrClosed
	}
	w.mu.Lock()
	switch {
	case w.closed:
		w.mu.Unlock()
		return ErrClosed
	case w.failed != nil:
		w.mu.Unlock()
		return w.failed
	}
	return nil
}

// Write stores (indexTime, data) after everything written before it. Full batches are automatically
// encoded, compressed, and written to segment files. An error means that this record was not
// stored; no error means that it is in memory or on its way to disk, and Flush makes it durable.
// Safe for concurrent goroutines.
func (w *Writer[T]) Write(indexTime time.Time, data T) error {
	if err := w.use(); err != nil {
		return err
	}
	defer w.mu.Unlock()
	ns, err := timeToUnixNano(indexTime)
	if err != nil {
		return err
	}
	return w.append(ns, &data)
}

// Flush writes any partial in-memory batch to disk and fsyncs the active segment file.
//
// If the fsync fails, the writer gives up: this and every later call return ErrWriterFailed,
// and what has been written since the last successful Flush is lost. Close it and open another.
func (w *Writer[T]) Flush() error {
	if err := w.use(); err != nil {
		return err
	}
	defer w.mu.Unlock()
	return w.flush()
}

// DeleteBefore removes closed segment files whose records all have timestamps strictly
// earlier than before. Never deletes the active segment or segments containing timestamps >= before.
func (w *Writer[T]) DeleteBefore(before time.Time) error {
	if err := w.use(); err != nil {
		return err
	}
	defer w.mu.Unlock()
	ns, err := timeToUnixNano(before)
	if err != nil {
		return err
	}
	return pruneSegmentsBefore(w.store, w.activeSegID, ns)
}

// Close flushes any remaining buffered rows to disk, fsyncs and closes the active segment,
// and releases the OS writer lock. Idempotent.
func (w *Writer[T]) Close() error {
	if w == nil {
		return ErrClosed
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	flushErr := w.failed
	if flushErr == nil {
		flushErr = w.flush()
	}
	closeErr := w.file.Close()
	w.store.setTail(false, 0, 0)
	lockErr := w.lock.Release()
	w.tsBuf, w.rowBuf = nil, nil
	w.table.db.releaseWriter(w.store.schema.name, w)
	if closeErr != nil {
		closeErr = fmt.Errorf("tsdb: close segment: %w", closeErr)
	}
	return errors.Join(flushErr, closeErr, lockErr)
}

// append adds one record and writes the batch once it is full. A failed
// write rolls the record back, so an error always means the record was not
// stored.
func (w *Writer[T]) append(ns int64, data *T) error {
	if w.hasLastNs && ns < w.lastNs {
		return ErrTimestampOutOfOrder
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
	return w.sync()
}

// sync makes the active segment durable. If that fails, the writer is of no
// use any more, and what is not known to be on disk is cut off: so the next
// writer goes on from the last successful Flush and not from data that only
// seems to be there.
func (w *Writer[T]) sync() error {
	err := w.file.Sync()
	if err == nil {
		w.syncedBytes = w.activeSegBytes
		return nil
	}
	w.failed = fmt.Errorf("%w: sync segment: %w", ErrWriterFailed, err)
	w.store.setTail(true, w.activeSegID, w.syncedBytes)
	w.store.unsynced = &segmentEnd{id: w.activeSegID, bytes: w.syncedBytes}
	_ = w.store.cutUnsynced(w.file, w.activeSegID) // The sync error is the meaningful one, and the next writer tries again.
	return w.failed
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
	enc := takeEncoder(w.table.layout)
	defer encoders.Put(enc)
	n := len(w.rowBuf)
	frame, err := enc.encode(w.tsBuf, unsafe.Pointer(unsafe.SliceData(w.rowBuf)), n) //nolint:gosec // Audited: rowBuf matches the compiled layout of T.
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
	if err := w.sync(); err != nil {
		return err
	}
	next := w.activeSegID + 1
	f, err := w.createSegment(next)
	if err != nil {
		return err
	}
	// The sealed segment is already fsynced, so a close failure cannot lose
	// data; the handle is released either way.
	_ = w.file.Close()
	w.file, w.activeSegID, w.activeSegBytes, w.syncedBytes = f, next, 0, 0
	w.store.setTail(true, next, 0)
	return nil
}

// createSegment creates segment id. An empty one may be there already: an
// earlier rotation could neither make it durable nor remove it.
func (w *Writer[T]) createSegment(id uint64) (segmentFile, error) {
	path := segmentPath(w.store.dir, id)
	f, err := w.openFn(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("tsdb: create segment: %w", err)
	}
	end, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		_ = f.Close() // The seek error is the meaningful one.
		return nil, fmt.Errorf("tsdb: inspect new segment: %w", err)
	}
	if end != 0 {
		_ = f.Close() // The validation error is the meaningful one.
		return nil, fmt.Errorf("%w: new segment %d is not empty", ErrCorruptDatabase, id)
	}
	if err := w.syncDirFn(w.store.dir); err != nil {
		// The sync error is the meaningful one. An empty segment that stays is
		// valid at the end of a store, and the next rotation takes it.
		_ = f.Close()
		_ = removeSegmentFile(path)
		return nil, err
	}
	return f, nil
}
