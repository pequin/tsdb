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

//nolint:gosec // Test fixtures intentionally use deterministic PRNGs, temp-dir paths, 0o644 files, self re-exec, and audited unsafe buffers.
package tsdb

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

var errInjected = errors.New("injected failure")

// faultConfig controls failures of every faultyFile sharing it. It is only
// mutated between writer commands, which orders it with the write loop.
type faultConfig struct {
	partialWrites int  // upcoming writes that persist half the data and fail
	failTruncate  bool // Truncate fails
	failSeek      bool // Seek fails
}

// faultyFile wraps an active segment file and injects failures.
type faultyFile struct {
	*os.File
	cfg *faultConfig
}

func (f *faultyFile) Write(p []byte) (int, error) {
	if f.cfg.partialWrites > 0 {
		f.cfg.partialWrites--
		n, _ := f.File.Write(p[:len(p)/2])
		return n, errInjected
	}
	return f.File.Write(p)
}

func (f *faultyFile) Truncate(size int64) error {
	if f.cfg.failTruncate {
		return errInjected
	}
	return f.File.Truncate(size)
}

func (f *faultyFile) Seek(offset int64, whence int) (int64, error) {
	if f.cfg.failSeek {
		return 0, errInjected
	}
	return f.File.Seek(offset, whence)
}

// injectFaults routes the writer's current and future segment files through
// cfg. It must be called while the writer is idle (between commands).
func injectFaults(t *testing.T, w *Writer[wtRow], cfg *faultConfig) {
	t.Helper()
	f, ok := w.file.(*os.File)
	if !ok {
		t.Fatal("active segment is not an *os.File")
	}
	w.file = &faultyFile{File: f, cfg: cfg}
	w.openFn = func(path string, flag int, perm os.FileMode) (segmentFile, error) {
		nf, err := openSegmentFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		return &faultyFile{File: nf, cfg: cfg}, nil
	}
}

func storeBytes(t *testing.T, storeDir string) (segments int, total int64) {
	t.Helper()
	segs, err := listSegments(storeDir)
	if err != nil {
		t.Fatalf("list segments: %v", err)
	}
	for _, id := range segs {
		fi, err := os.Stat(segmentPath(storeDir, id))
		if err != nil {
			t.Fatalf("stat: %v", err)
		}
		total += fi.Size()
	}
	return len(segs), total
}

func checkRows(t *testing.T, storeDir string, layout *structLayout, want int) {
	t.Helper()
	ts, rows := readStoreFrames[wtRow](t, storeDir, layout)
	if len(rows) != want {
		t.Fatalf("stored %d rows, want %d", len(rows), want)
	}
	for i := range rows {
		if rows[i].Seq != int64(i) || ts[i] != wtTime(i).UnixNano() {
			t.Fatalf("row %d = seq %d at %d", i, rows[i].Seq, ts[i])
		}
	}
}

func TestWriterPartialWriteDirtyTailRepair(t *testing.T) {
	for _, tc := range []struct {
		name    string
		segSize uint64
	}{
		{name: "single segment", segSize: 64 * KB},
		{name: "rotating segments", segSize: 4 * wtRowBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := createTestDB(t, 4, tc.segSize)
			db, tbl := openRows(t, dir)
			defer func() { _ = db.Close() }()
			storeDir := filepath.Join(dir, "rows")
			w, err := tbl.Writer()
			if err != nil {
				t.Fatalf("writer: %v", err)
			}
			for i := 0; i < 4; i++ {
				if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
			cfg := &faultConfig{partialWrites: 1, failTruncate: true}
			injectFaults(t, w, cfg)
			for i := 4; i < 7; i++ {
				if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
			if err := w.Write(wtTime(7), wtRow{Seq: 7}); !errors.Is(err, errInjected) {
				t.Fatalf("partial write error = %v, want injected failure", err)
			}
			if !w.dirtyTail {
				t.Fatal("failed append did not mark the tail dirty")
			}
			segsBefore, bytesBefore := storeBytes(t, storeDir)
			// While the tail cannot be repaired nothing may be appended, sealed,
			// or reported as flushed.
			if err := w.Flush(); !errors.Is(err, errInjected) {
				t.Fatalf("flush over dirty tail = %v, want injected failure", err)
			}
			if err := w.Write(wtTime(7), wtRow{Seq: 7}); !errors.Is(err, errInjected) {
				t.Fatalf("batch over dirty tail = %v, want injected failure", err)
			}
			if segs, bytes := storeBytes(t, storeDir); segs != segsBefore || bytes != bytesBefore {
				t.Fatalf("dirty tail sealed or extended: %d/%d segments, %d/%d bytes", segs, segsBefore, bytes, bytesBefore)
			}
			cfg.failTruncate = false
			if err := w.Flush(); err != nil {
				t.Fatalf("flush after repair: %v", err)
			}
			if w.dirtyTail {
				t.Fatal("dirty flag not cleared after repair")
			}
			for i := 7; i < 20; i++ {
				if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
					t.Fatalf("write after repair: %v", err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			checkRows(t, storeDir, tbl.layout, 20)
		})
	}
}

func TestWriterSeekFailureKeepsTailDirty(t *testing.T) {
	dir := createTestDB(t, 4, 64*KB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	cfg := &faultConfig{partialWrites: 1, failSeek: true}
	injectFaults(t, w, cfg)
	for i := 0; i < 3; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Write(wtTime(3), wtRow{Seq: 3}); !errors.Is(err, errInjected) {
		t.Fatalf("partial write error = %v", err)
	}
	if err := w.Flush(); !errors.Is(err, errInjected) {
		t.Fatalf("flush with failing seek = %v, want injected failure", err)
	}
	cfg.failSeek = false
	if err := w.Write(wtTime(3), wtRow{Seq: 3}); err != nil {
		t.Fatalf("write after seek recovery: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	checkRows(t, filepath.Join(dir, "rows"), tbl.layout, 4)
}

func TestWriterRotateReusesOrphanedSegment(t *testing.T) {
	dir := createTestDB(t, 4, 4*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	storeDir := filepath.Join(dir, "rows")
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for i := 0; i < 4; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	w.syncDirFn = func(string) error { return errInjected }
	w.removeFn = func(string) error { return errInjected }
	for i := 4; i < 7; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Write(wtTime(7), wtRow{Seq: 7}); !errors.Is(err, errInjected) {
		t.Fatalf("rotation with failing directory sync = %v", err)
	}
	if w.orphanSeg != 2 || w.activeSegID != 1 {
		t.Fatalf("orphan %d active %d, want orphan 2 active 1", w.orphanSeg, w.activeSegID)
	}
	if fi, err := os.Stat(segmentPath(storeDir, 2)); err != nil || fi.Size() != 0 {
		t.Fatalf("orphaned segment must remain empty on disk: %v", err)
	}
	w.syncDirFn = syncDir
	w.removeFn = removeSegmentFile
	for i := 7; i < 16; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write after directory sync recovered: %v", err)
		}
	}
	if w.orphanSeg != 0 || w.activeSegID < 3 {
		t.Fatalf("orphan %d active %d after recovery", w.orphanSeg, w.activeSegID)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	checkRows(t, storeDir, tbl.layout, 16)
}

func TestWriterRejectsNonEmptyOrphan(t *testing.T) {
	dir := createTestDB(t, 4, 4*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	storeDir := filepath.Join(dir, "rows")
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for i := 0; i < 4; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	// Simulate an orphan that something else wrote into.
	if err := os.WriteFile(segmentPath(storeDir, 2), []byte("unexpected"), 0o644); err != nil {
		t.Fatal(err)
	}
	w.orphanSeg = 2
	for i := 4; i < 7; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Write(wtTime(7), wtRow{Seq: 7}); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("non-empty orphan = %v, want ErrCorruptDatabase", err)
	}
	if err := os.Remove(segmentPath(storeDir, 2)); err != nil {
		t.Fatal(err)
	}
}

func TestReaderTornAndCorruptFirstFrameHeader(t *testing.T) {
	t.Run("torn header", func(t *testing.T) {
		for _, n := range []int{1, 13, frameHeaderSize - 1} {
			dir := createTestDB(t, 8, 4*KB)
			db, tbl := openRows(t, dir)
			writeSegment(t, filepath.Join(dir, "rows"), 1, make([]byte, n))
			r, err := tbl.Reader(time.Time{}, time.Time{})
			if err != nil {
				t.Fatalf("reader: %v", err)
			}
			if ts, _, err := r.Read(); !errors.Is(err, ErrCorruptDatabase) {
				t.Fatalf("%d-byte segment: ts=%v err=%v, want ErrCorruptDatabase", n, ts, err)
			}
			_ = db.Close()
		}
	})
	t.Run("invalid header after window", func(t *testing.T) {
		for name, frame := range map[string][]byte{
			"rows above maximum": synthFrame(9, wtTime(100).UnixNano(), wtTime(100).UnixNano(), payloadOf(10, 1)),
			"oversized payload":  synthFrame(1, wtTime(100).UnixNano(), wtTime(100).UnixNano(), payloadOf(4096, 1)),
		} {
			dir := createTestDB(t, 8, 64*KB)
			db, tbl := openRows(t, dir)
			writeSegment(t, filepath.Join(dir, "rows"), 1, frame)
			r, err := tbl.Reader(time.Time{}, wtTime(1))
			if err != nil {
				t.Fatalf("reader: %v", err)
			}
			if ts, _, err := r.Read(); !errors.Is(err, ErrCorruptDatabase) {
				t.Fatalf("%s: ts=%v err=%v, want ErrCorruptDatabase", name, ts, err)
			}
			_ = db.Close()
		}
	})
	t.Run("uncommitted bytes of an in-process writer", func(t *testing.T) {
		dir := createTestDB(t, 8, 4*KB)
		db, tbl := openRows(t, dir)
		defer func() { _ = db.Close() }()
		writeSegment(t, filepath.Join(dir, "rows"), 1, make([]byte, 12))
		tbl.store.setTail(true, 1, 0)
		r, err := tbl.Reader(time.Time{}, time.Time{})
		if err != nil {
			t.Fatalf("reader: %v", err)
		}
		if ts, _, err := r.Read(); !ts.IsZero() || err != nil {
			t.Fatalf("uncommitted bytes visible: ts=%v err=%v", ts, err)
		}
		tbl.store.setTail(false, 0, 0)
		if _, _, err := r.Read(); !errors.Is(err, ErrCorruptDatabase) {
			t.Fatalf("torn bytes without a writer: %v", err)
		}
	})
}

func TestReaderDoesNotAdvanceToEmptyNextSegment(t *testing.T) {
	dir := createTestDB(t, 4, 3*4*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	storeDir := filepath.Join(dir, "rows")
	next := 0
	writeRows := func(n int) {
		t.Helper()
		w, err := tbl.Writer()
		if err != nil {
			t.Fatalf("writer: %v", err)
		}
		for i := 0; i < n; i++ {
			if err := w.Write(wtTime(next), wtRow{Seq: int64(next)}); err != nil {
				t.Fatalf("write: %v", err)
			}
			next++
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	}
	writeRows(4)
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	seen := 0
	consume := func() {
		t.Helper()
		for {
			ts, row, err := r.Read()
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if ts.IsZero() {
				return
			}
			if row.Seq != int64(seen) {
				t.Fatalf("got seq %d, want %d", row.Seq, seen)
			}
			seen++
		}
	}
	consume()
	segs, _ := listSegments(storeDir)
	last := segs[len(segs)-1]
	// A rotation creates S+1 and then rolls back, unlinking it.
	writeSegment(t, storeDir, last+1)
	consume()
	if err := os.Remove(segmentPath(storeDir, last+1)); err != nil {
		t.Fatal(err)
	}
	// New frames land in S again, then real rotations follow.
	writeRows(4)
	consume()
	if seen != 8 {
		t.Fatalf("reader saw %d rows after the rolled-back rotation, want 8", seen)
	}
	writeRows(40)
	consume()
	if seen != 48 {
		t.Fatalf("reader saw %d rows, want 48", seen)
	}
	if segs, _ := listSegments(storeDir); len(segs) < 3 {
		t.Fatalf("test did not rotate: %v", segs)
	}
}

func TestReaderRejectsEmptyClosedSegment(t *testing.T) {
	dir := createTestDB(t, 4, 3*4*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	storeDir := filepath.Join(dir, "rows")
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for i := 0; i < 4; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	for i := 0; i < 4; i++ {
		if _, _, err := r.Read(); err != nil {
			t.Fatalf("read: %v", err)
		}
	}
	writeSegment(t, storeDir, 2)
	writeSegment(t, storeDir, 3, synthFrame(1, wtTime(10).UnixNano(), wtTime(10).UnixNano(), payloadOf(8, 1)))
	if _, _, err := r.Read(); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("empty closed segment: %v", err)
	}
}

func TestRecoveryRejectsEmptyClosedSegment(t *testing.T) {
	dir := t.TempDir()
	store := testStore(dir, 10)
	writeSegment(t, dir, 1, synthFrame(1, 10, 20, payloadOf(8, 1)))
	writeSegment(t, dir, 2)
	writeSegment(t, dir, 3)
	if _, err := recoverStoreTail(store); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("recover with empty closed segment: %v", err)
	}
	if err := pruneSegmentsBefore(store, 3, 1000, map[uint64]int64{}); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("prune with empty closed segment: %v", err)
	}
	if segs, err := listSegments(dir); err != nil || len(segs) != 3 {
		t.Fatalf("segments must be untouched: %v %v", segs, err)
	}
	if _, err := scanSegmentMaxTs(store, 2); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("scan of empty closed segment: %v", err)
	}
}

func TestRecoveryEnforcesHeaderBoundsAndFloor(t *testing.T) {
	small := func(dir string) *storeHandle {
		s := testStore(dir, 10)
		s.wireRowBytes = 16
		return s
	}
	t.Run("oversized payload with valid checksum", func(t *testing.T) {
		dir := t.TempDir()
		good := synthFrame(1, 10, 20, payloadOf(16, 1))
		writeSegment(t, dir, 1, good, synthFrame(1, 30, 40, payloadOf(2000, 2)))
		st, err := recoverStoreTail(small(dir))
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
		defer func() { _ = st.file.Close() }()
		if st.activeSegBytes != int64(len(good)) || st.lastTs != 20 {
			t.Fatalf("state %+v, want oversized frame truncated", st)
		}
	})
	t.Run("regression below previous segment", func(t *testing.T) {
		dir := t.TempDir()
		writeSegment(t, dir, 1, synthFrame(1, 10, 100, payloadOf(16, 1)))
		writeSegment(t, dir, 2, synthFrame(1, 50, 60, payloadOf(16, 2)))
		st, err := recoverStoreTail(small(dir))
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
		defer func() { _ = st.file.Close() }()
		if st.activeSegID != 2 || st.activeSegBytes != 0 || !st.hasLastTs || st.lastTs != 100 {
			t.Fatalf("state %+v, want regressing frame truncated with floor 100", st)
		}
	})
}

func TestDBCloseWaitsForInFlightOpeners(t *testing.T) {
	dir := createTestDB(t, 16, 4*KB)
	for iter := 0; iter < 30; iter++ {
		db, tbl := openRows(t, dir)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for g := 0; g < 6; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				<-start
				if g%2 == 0 {
					if w, err := tbl.Writer(); err == nil {
						_ = w.Write(wtTime(iter), wtRow{Seq: int64(iter)})
					}
					return
				}
				if r, err := tbl.Reader(time.Time{}, time.Time{}); err == nil {
					_, _, _ = r.Read()
				}
			}(g)
		}
		close(start)
		if err := db.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		// Every handle of the closed DB, including half-built ones, is gone.
		db2, tbl2 := openRows(t, dir)
		w2, err := tbl2.Writer()
		if err != nil {
			t.Fatalf("iteration %d: writer right after DB.Close: %v", iter, err)
		}
		if err := w2.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		if err := db2.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		wg.Wait()
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("remove database after close: %v", err)
	}
}

func TestNilReceiversNeverPanic(t *testing.T) {
	var db *DB
	if db.Stores() != nil {
		t.Fatal("nil DB must report no stores")
	}
	if err := db.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil DB close: %v", err)
	}
	if _, err := Store[wtRow](nil, "rows"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Store on nil DB: %v", err)
	}
	var tbl *Table[wtRow]
	if _, err := tbl.Writer(); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil table writer: %v", err)
	}
	if _, err := tbl.Reader(time.Time{}, time.Time{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil table reader: %v", err)
	}
	var w *Writer[wtRow]
	for name, err := range map[string]error{
		"Write":        w.Write(wtBase, wtRow{}),
		"Flush":        w.Flush(),
		"DeleteBefore": w.DeleteBefore(wtBase),
		"Close":        w.Close(),
	} {
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("nil writer %s: %v", name, err)
		}
	}
	var r *Reader[wtRow]
	if _, _, err := r.Read(); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil reader read: %v", err)
	}
	if err := r.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil reader close: %v", err)
	}
}
