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

//nolint:gosec // Test fixtures intentionally use deterministic PRNGs, temp-dir paths, 0o644 files, and audited unsafe buffers.
package tsdb

import (
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestCommittedStateEpochs(t *testing.T) {
	s := testStore(t.TempDir(), 4)
	if _, limited, e0 := s.committedState(1); limited || e0 != 0 {
		t.Fatalf("detached store must be unbounded at epoch 0")
	}
	s.setTail(true, 3, 100)
	limit, limited, e1 := s.committedState(3)
	if !limited || limit != 100 || e1 != 1 {
		t.Fatalf("active segment: limit %d limited %v epoch %d", limit, limited, e1)
	}
	if _, limited, _ := s.committedState(2); limited {
		t.Fatal("sealed segment below the active one must be unbounded")
	}
	if limit, limited, _ := s.committedState(4); !limited || limit != 0 {
		t.Fatal("segments after the active one hold no committed bytes")
	}
	s.setTail(true, 4, 0) // Rotation and frame commits do not change the epoch.
	if _, _, e := s.committedState(4); e != e1 {
		t.Fatalf("epoch changed without attach or detach: %d", e)
	}
	if !s.unboundedReadRaced(1, 0) {
		t.Fatal("a read started before the writer attached must be re-evaluated")
	}
	s.setTail(false, 0, 0)
	if _, limited, e := s.committedState(4); limited || e != 2 {
		t.Fatalf("detach: limited %v epoch %d", limited, e)
	}
	if s.unboundedReadRaced(4, 2) {
		t.Fatal("an unbounded read without writer activity must not be retried")
	}
	if !s.unboundedReadRaced(4, 0) {
		t.Fatal("an attach and detach during the read must be detected")
	}
}

func TestReaderBoundedBeyondWriterTail(t *testing.T) {
	dir := createTestDB(t, 4, 64*KB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	storeDir := filepath.Join(dir, "rows")
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for i := 0; i < 8; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	fi, err := os.Stat(segmentPath(storeDir, 1))
	if err != nil {
		t.Fatal(err)
	}
	// A writer of this DB is still on segment 1 (for example inside rotate,
	// before it switches) while segment 2 already holds uncommitted bytes.
	tbl.store.setTail(true, 1, fi.Size())
	writeSegment(t, storeDir, 2, make([]byte, 12))
	if _, empty, err := readFirstFrameHeader(tbl.store, 2); err != nil || !empty {
		t.Fatalf("segment beyond the writer tail: empty=%v err=%v, want empty", empty, err)
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	for i := 0; i < 8; i++ {
		if _, row, err := r.Read(); err != nil || row.Seq != int64(i) {
			t.Fatalf("row %d: %+v %v", i, row, err)
		}
	}
	if ts, _, err := r.Read(); !ts.IsZero() || err != nil {
		t.Fatalf("tailing reader at the writer tail: ts=%v err=%v, want clean end", ts, err)
	}
	late, err := tbl.Reader(wtTime(100), time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	if ts, _, err := late.Read(); !ts.IsZero() || err != nil {
		t.Fatalf("positioning past the writer tail: ts=%v err=%v, want clean end", ts, err)
	}
	// Without a writer the same bytes are genuinely torn.
	tbl.store.setTail(false, 0, 0)
	if _, _, err := r.Read(); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("torn segment without a writer: %v", err)
	}
}

func TestReaderNoSpuriousCorruptionDuringRotationAndAttach(t *testing.T) {
	dir := createTestDB(t, 4, 4*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	var (
		stop    = make(chan struct{})
		wg      sync.WaitGroup
		written atomic.Int64
		corrupt atomic.Int64
	)
	report := func(err error) {
		if errors.Is(err, ErrCorruptDatabase) {
			corrupt.Add(1)
		}
		if err != nil {
			t.Errorf("reader error: %v", err)
		}
	}
	// Tailing readers start before any writer attaches.
	for k := 0; k < 2; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := tbl.Reader(time.Time{}, time.Time{})
			if err != nil {
				report(err)
				return
			}
			defer func() { _ = r.Close() }()
			next := int64(0)
			for {
				ts, row, err := r.Read()
				if err != nil {
					report(err)
					return
				}
				if ts.IsZero() {
					select {
					case <-stop:
						if next == written.Load() {
							return
						}
					default:
					}
					time.Sleep(50 * time.Microsecond)
					continue
				}
				if row.Seq != next {
					t.Errorf("tailing reader got %d, want %d", row.Seq, next)
					return
				}
				next++
			}
		}()
	}
	// Positioning readers repeatedly seek into the live store.
	for k := 0; k < 3; k++ {
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, seed+1))
			for {
				select {
				case <-stop:
					return
				default:
				}
				from := wtTime(rng.IntN(int(written.Load()) + 1))
				r, err := tbl.Reader(from, time.Time{})
				if err != nil {
					report(err)
					return
				}
				for i := 0; i < 16; i++ {
					ts, _, err := r.Read()
					if err != nil {
						report(err)
						break
					}
					if ts.IsZero() {
						break
					}
				}
				_ = r.Close()
			}
		}(uint64(k) + 7)
	}
	// Writers attach, rotate with a slow directory sync, and detach repeatedly.
	seq := 0
	for round := 0; round < 5; round++ {
		w, err := tbl.Writer()
		if err != nil {
			t.Fatalf("writer: %v", err)
		}
		w.syncDirFn = func(dir string) error {
			time.Sleep(200 * time.Microsecond)
			return syncDir(dir)
		}
		for i := 0; i < 60; i++ {
			if err := w.Write(wtTime(seq), wtRow{Seq: int64(seq)}); err != nil {
				t.Fatalf("write: %v", err)
			}
			seq++
			if i%3 == 0 {
				if err := w.Flush(); err != nil {
					t.Fatalf("flush: %v", err)
				}
				written.Store(int64(seq))
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		written.Store(int64(seq))
	}
	close(stop)
	wg.Wait()
	if n := corrupt.Load(); n != 0 {
		t.Fatalf("%d spurious ErrCorruptDatabase reports", n)
	}
}

func TestReaderMaxUint64SegmentEndOfRange(t *testing.T) {
	dir := createTestDB(t, 8, 64*KB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	enc, err := newBatchEncoder(tbl.layout, codecFlate)
	if err != nil {
		t.Fatalf("encoder: %v", err)
	}
	ts := []int64{wtTime(0).UnixNano(), wtTime(1).UnixNano(), wtTime(2).UnixNano()}
	rows := []wtRow{{Seq: 0}, {Seq: 1}, {Seq: 2}}
	frame, err := enc.encode(ts, unsafe.Pointer(&rows[0]), len(rows))
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	writeSegment(t, filepath.Join(dir, "rows"), math.MaxUint64, frame)
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, row, err := r.Read(); err != nil || row.Seq != int64(i) {
			t.Fatalf("row %d: %+v %v", i, row, err)
		}
	}
	for k := 0; k < 2; k++ {
		if ts, _, err := r.Read(); !ts.IsZero() || err != nil {
			t.Fatalf("end of the last possible segment: ts=%v err=%v, want clean end", ts, err)
		}
	}
}

// encodeRowsFrame encodes rows with consecutive timestamps starting at first.
func encodeRowsFrame(t *testing.T, tbl *Table[wtRow], first, n int) []byte {
	t.Helper()
	enc, err := newBatchEncoder(tbl.layout, codecFlate)
	if err != nil {
		t.Fatalf("encoder: %v", err)
	}
	ts := make([]int64, n)
	rows := make([]wtRow, n)
	for i := range rows {
		ts[i] = wtTime(first + i).UnixNano()
		rows[i] = wtRow{Seq: int64(first + i)}
	}
	frame, err := enc.encode(ts, unsafe.Pointer(&rows[0]), n)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return append([]byte(nil), frame...)
}

func TestReaderRetriesHeaderReadRacingWriterAttach(t *testing.T) {
	dir := createTestDB(t, 8, 64*KB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	// A writer of this DB attaches and starts its first frame while the reader
	// reads segment 1 without a limit: the reader sees 13 in-flight bytes.
	writeSegment(t, filepath.Join(dir, "rows"), 1, make([]byte, 13))
	var attached atomic.Bool
	tbl.store.afterUnboundedRead = func() {
		if attached.CompareAndSwap(false, true) {
			tbl.store.setTail(true, 1, 0)
		}
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	if ts, _, err := r.Read(); !ts.IsZero() || err != nil {
		t.Fatalf("header read racing a writer attach: ts=%v err=%v, want clean end", ts, err)
	}
	if !attached.Load() {
		t.Fatal("race hook never ran")
	}
	tbl.store.setTail(false, 0, 0)
}

func TestReaderRetriesFrameReadRacingWriterAttach(t *testing.T) {
	for _, tc := range []struct {
		name string
		cut  func(frame []byte) int
	}{
		{name: "torn header", cut: func([]byte) int { return frameHeaderSize / 2 }},
		{name: "torn payload", cut: func(f []byte) int { return frameHeaderSize + (len(f)-frameHeaderSize)/2 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testFrameReadRacingWriterAttach(t, tc.cut)
		})
	}
}

func testFrameReadRacingWriterAttach(t *testing.T, cut func([]byte) int) {
	dir := createTestDB(t, 4, 64*KB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	storeDir := filepath.Join(dir, "rows")
	frameA := encodeRowsFrame(t, tbl, 0, 4)
	frameB := encodeRowsFrame(t, tbl, 4, 4)
	// Frame B is only partly written when the reader reaches it.
	writeSegment(t, storeDir, 1, frameA, frameB[:cut(frameB)])
	var armed, attached atomic.Bool
	tbl.store.afterUnboundedRead = func() {
		if armed.Load() && attached.CompareAndSwap(false, true) {
			tbl.store.setTail(true, 1, int64(len(frameA)))
		}
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	for i := 0; i < 4; i++ {
		if _, row, err := r.Read(); err != nil || row.Seq != int64(i) {
			t.Fatalf("row %d: %+v %v", i, row, err)
		}
	}
	// The writer attaches while the reader probes frame B without a limit.
	armed.Store(true)
	if ts, _, err := r.Read(); !ts.IsZero() || err != nil {
		t.Fatalf("frame read racing a writer attach: ts=%v err=%v, want clean end", ts, err)
	}
	if !attached.Load() {
		t.Fatal("race hook never ran")
	}
	// Once the frame is complete and committed, the reader continues with it.
	if err := os.WriteFile(segmentPath(storeDir, 1), append(append([]byte(nil), frameA...), frameB...), 0o644); err != nil {
		t.Fatal(err)
	}
	tbl.store.setTail(true, 1, int64(len(frameA)+len(frameB)))
	for i := 4; i < 8; i++ {
		if _, row, err := r.Read(); err != nil || row.Seq != int64(i) {
			t.Fatalf("row %d after commit: %+v %v", i, row, err)
		}
	}
	tbl.store.setTail(false, 0, 0)
}

func TestConcurrentDeleteBeforeAndReaderPositioning(t *testing.T) {
	dir := createTestDB(t, 4, 4*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()

	var (
		stop    = make(chan struct{})
		wg      sync.WaitGroup
		written atomic.Int64
		pruned  atomic.Int64
	)
	checkReaderErr := func(label string, err error) bool {
		if err == nil {
			return false
		}
		if errors.Is(err, ErrSegmentDeleted) {
			return true
		}
		t.Errorf("%s unexpected error: %v", label, err)
		return true
	}

	// 4 live-tailing readers reopen from the pruning watermark whenever
	// retention overtakes them and must never see raw OS access-denied or
	// spurious corruption errors.
	for k := 0; k < 4; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var (
				r       *Reader[wtRow]
				haveSeq bool
				lastSeq int64
			)
			defer func() {
				if r != nil {
					_ = r.Close()
				}
			}()
			openFrom := wtTime(0)
			for {
				if r == nil {
					var err error
					r, err = tbl.Reader(openFrom, time.Time{})
					if err != nil {
						t.Errorf("open tailer: %v", err)
						return
					}
					haveSeq = false
				}
				ts, row, err := r.Read()
				if err != nil {
					_ = r.Close()
					r = nil
					if !errors.Is(err, ErrSegmentDeleted) {
						t.Errorf("tailer read: %v", err)
						return
					}
					floor := pruned.Load()
					if haveSeq && lastSeq+1 > floor {
						floor = lastSeq + 1
					}
					openFrom = wtTime(int(floor))
					continue
				}
				if ts.IsZero() {
					select {
					case <-stop:
						target := written.Load()
						if target == 0 || (haveSeq && lastSeq == target-1) {
							return
						}
					default:
					}
					time.Sleep(50 * time.Microsecond)
					continue
				}
				if haveSeq && row.Seq != lastSeq+1 {
					t.Errorf("tailer sequence gap: got %d after %d", row.Seq, lastSeq)
					return
				}
				haveSeq, lastSeq = true, row.Seq
			}
		}()
	}

	// 4 sliding [from, to] range readers continuously position across segments
	// that are simultaneously being unlinked by DeleteBefore.
	for k := 0; k < 4; k++ {
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, seed+19))
			for {
				select {
				case <-stop:
					return
				default:
				}
				hi := int(written.Load())
				lo := int(pruned.Load())
				if lo > hi {
					lo = hi
				}
				startIdx := 0
				if hi > 0 {
					if rng.IntN(3) == 0 {
						// Intentionally target the active deletion boundary.
						startIdx = max(0, lo-rng.IntN(12))
					} else {
						startIdx = lo + rng.IntN(hi-lo+1)
					}
				}
				endIdx := startIdx + 4 + rng.IntN(32)
				from, to := wtTime(startIdx), wtTime(endIdx)
				r, err := tbl.Reader(from, to)
				if err != nil {
					t.Errorf("open range reader: %v", err)
					return
				}
				var (
					haveSeq bool
					lastSeq int64
				)
				for {
					ts, row, err := r.Read()
					if checkReaderErr("range reader", err) {
						break
					}
					if ts.IsZero() {
						break
					}
					if ts.Before(from) || ts.After(to) {
						t.Errorf("range reader out of bounds [%v, %v]: %v", from, to, ts)
						break
					}
					if haveSeq && row.Seq != lastSeq+1 {
						t.Errorf("range reader sequence gap: got %d after %d", row.Seq, lastSeq)
						break
					}
					haveSeq, lastSeq = true, row.Seq
				}
				_ = r.Close()
			}
		}(uint64(k) + 101)
	}

	const (
		epochs         = 6
		batchesPerPass = 32
		rowsPerBatch   = 4
		retainRows     = 32
	)
	seq := 0
	for epoch := 0; epoch < epochs; epoch++ {
		w, err := tbl.Writer()
		if err != nil {
			t.Fatalf("epoch %d writer: %v", epoch, err)
		}
		for b := 0; b < batchesPerPass; b++ {
			for j := 0; j < rowsPerBatch; j++ {
				if err := w.Write(wtTime(seq), wtRow{Price: float64(seq), Qty: 1, Seq: int64(seq)}); err != nil {
					t.Fatalf("write %d: %v", seq, err)
				}
				seq++
			}
			written.Store(int64(seq))
			if seq > retainRows && b%2 == 1 {
				cut := seq - retainRows
				pruned.Store(int64(cut))
				if err := w.DeleteBefore(wtTime(cut)); err != nil {
					t.Fatalf("delete before %d: %v", cut, err)
				}
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("epoch %d close: %v", epoch, err)
		}
	}

	close(stop)
	wg.Wait()
}
