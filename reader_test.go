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
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

type rtRecord struct {
	ns  int64
	seq int64
}

// rtTimeline returns write timestamps (in ms offsets) with identical-timestamp
// bursts long enough to span batch and segment boundaries.
func rtTimeline() []int {
	var out []int
	ms := 0
	for i := 0; i < 400; i++ {
		switch {
		case i >= 50 && i < 90:
			// 40 rows at one instant span several 8-row batches and segments.
		case i >= 200 && i < 203:
		default:
			ms += 1 + i%3
		}
		out = append(out, ms)
	}
	return out
}

// populate writes the timeline into the rows store and closes the writer.
func populate(t *testing.T, tbl *Table[wtRow], timeline []int) []rtRecord {
	t.Helper()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	recs := make([]rtRecord, len(timeline))
	for i, ms := range timeline {
		recs[i] = rtRecord{ns: wtTime(ms).UnixNano(), seq: int64(i)}
		if err := w.Write(wtTime(ms), wtRow{Seq: int64(i), Price: float64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}
	return recs
}

func drain(t *testing.T, r *Reader[wtRow]) []rtRecord {
	t.Helper()
	var out []rtRecord
	for {
		ts, row, err := r.Read()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if ts.IsZero() {
			return out
		}
		if ts.Location() != time.UTC {
			t.Fatalf("timestamp not in UTC: %v", ts.Location())
		}
		out = append(out, rtRecord{ns: ts.UnixNano(), seq: row.Seq})
	}
}

func filterRecs(recs []rtRecord, fromNs, toNs int64) []rtRecord {
	var out []rtRecord
	for _, r := range recs {
		if r.ns >= fromNs && r.ns <= toNs {
			out = append(out, r)
		}
	}
	return out
}

func equalRecs(t *testing.T, label string, got, want []rtRecord) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %d records, want %d", label, len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: record %d = %+v, want %+v", label, i, got[i], want[i])
		}
	}
}

func TestReaderWindows(t *testing.T) {
	dir := createTestDB(t, 8, 3*8*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	recs := populate(t, tbl, rtTimeline())
	if segs, _ := listSegments(filepath.Join(dir, "rows")); len(segs) < 5 {
		t.Fatalf("test requires several segments, got %v", segs)
	}
	burst := wtTime(rtTimeline()[60])
	last := time.Unix(0, recs[len(recs)-1].ns)
	first := time.Unix(0, recs[0].ns)
	windows := []struct {
		name     string
		from, to time.Time
	}{
		{"full", time.Time{}, time.Time{}},
		{"lower bounded", wtTime(100), time.Time{}},
		{"upper bounded", time.Time{}, wtTime(300)},
		{"closed", wtTime(37), wtTime(411)},
		{"burst instant", burst, burst},
		{"from burst", burst, time.Time{}},
		{"to burst", time.Time{}, burst},
		{"before all", first.Add(-time.Hour), first.Add(-time.Minute)},
		{"after all", last.Add(time.Minute), time.Time{}},
		{"exact ends", first, last},
		{"single first", first, first},
		{"single last", last, last},
		{"gap between rows", wtTime(1).Add(time.Microsecond), wtTime(1).Add(2 * time.Microsecond)},
	}
	for _, wcase := range windows {
		fromNs, toNs, err := parseReaderBounds(wcase.from, wcase.to)
		if err != nil {
			t.Fatalf("%s: bounds: %v", wcase.name, err)
		}
		r, err := tbl.Reader(wcase.from, wcase.to)
		if err != nil {
			t.Fatalf("%s: reader: %v", wcase.name, err)
		}
		equalRecs(t, wcase.name, drain(t, r), filterRecs(recs, fromNs, toNs))
		// The end of the range is sticky and never io.EOF.
		if ts, _, err := r.Read(); !ts.IsZero() || err != nil {
			t.Fatalf("%s: read after end = %v, %v", wcase.name, ts, err)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("%s: close: %v", wcase.name, err)
		}
	}
}

func TestReaderArguments(t *testing.T) {
	dir := createTestDB(t, 8, 4*KB)
	db, tbl := openRows(t, dir)
	if _, err := tbl.Reader(wtTime(10), wtTime(5)); !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("inverted window: %v", err)
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	if ts, _, err := r.Read(); !ts.IsZero() || err != nil {
		t.Fatalf("empty store read = %v, %v", ts, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db close: %v", err)
	}
	if _, _, err := r.Read(); !errors.Is(err, ErrClosed) {
		t.Fatalf("read after db close: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("close after db close: %v", err)
	}
	if _, err := tbl.Reader(time.Time{}, time.Time{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("reader on closed db: %v", err)
	}
}

func TestReaderLiveTailing(t *testing.T) {
	dir := createTestDB(t, 8, 2*8*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	if got := drain(t, r); len(got) != 0 {
		t.Fatalf("empty store returned %d rows", len(got))
	}
	next := 0
	var want []rtRecord
	for round := 0; round < 6; round++ {
		for k := 0; k < 3+round*7; k++ {
			if err := w.Write(wtTime(next), wtRow{Seq: int64(next)}); err != nil {
				t.Fatalf("write: %v", err)
			}
			want = append(want, rtRecord{ns: wtTime(next).UnixNano(), seq: int64(next)})
			next++
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		got := drain(t, r)
		equalRecs(t, "tail round", got, want)
		want = want[:0]
	}
	if segs, _ := listSegments(filepath.Join(dir, "rows")); len(segs) < 3 {
		t.Fatalf("tailing test did not rotate segments: %v", segs)
	}
	bounded, err := tbl.Reader(time.Time{}, wtTime(next+5))
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	if got := drain(t, bounded); len(got) != next {
		t.Fatalf("bounded reader got %d rows, want %d", len(got), next)
	}
	for i := next; i < next+10; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	got := drain(t, bounded)
	if len(got) != 6 || got[0].seq != int64(next) || got[5].seq != int64(next+5) {
		t.Fatalf("bounded tail got %+v", got)
	}
}

func TestReaderUnflushedRowsInvisible(t *testing.T) {
	dir := createTestDB(t, 64, 4*KB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for i := 0; i < 10; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	if got := drain(t, r); len(got) != 0 {
		t.Fatalf("unflushed rows visible: %d", len(got))
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := drain(t, r); len(got) != 10 {
		t.Fatalf("rows after writer close: %d", len(got))
	}
}

func TestReaderSegmentDeleted(t *testing.T) {
	dir := createTestDB(t, 4, 4*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for i := 0; i < 64; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	if _, row, err := r.Read(); err != nil || row.Seq != 0 {
		t.Fatalf("first read: %+v, %v", row, err)
	}
	// The reader holds segment 1 open; deleting it and its successors must
	// succeed on every platform.
	if err := w.DeleteBefore(wtTime(40)); err != nil {
		t.Fatalf("delete while reader holds a segment: %v", err)
	}
	segs, err := listSegments(filepath.Join(dir, "rows"))
	if err != nil {
		t.Fatalf("list after delete: %v", err)
	}
	if segs[0] <= 2 {
		t.Fatalf("segments not deleted: %v", segs)
	}
	seq := int64(1)
	for {
		ts, row, err := r.Read()
		if errors.Is(err, ErrSegmentDeleted) {
			break
		}
		if err != nil || ts.IsZero() {
			t.Fatalf("lagging reader: ts=%v err=%v, want ErrSegmentDeleted", ts, err)
		}
		if row.Seq != seq {
			t.Fatalf("lagging reader row %d, want %d", row.Seq, seq)
		}
		seq++
	}
	if seq < 4 {
		t.Fatalf("lagging reader lost buffered rows of its open segment: %d", seq)
	}
	fresh, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("fresh reader: %v", err)
	}
	got := drain(t, fresh)
	if len(got) == 0 || got[0].seq > 40 || got[len(got)-1].seq != 63 {
		t.Fatalf("fresh reader after delete: first %+v last %+v", got[0], got[len(got)-1])
	}
}

func TestReaderCorruption(t *testing.T) {
	dir := createTestDB(t, 8, 2*8*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	populate(t, tbl, rtTimeline()[:100])
	storeDir := filepath.Join(dir, "rows")
	path := segmentPath(storeDir, 1)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[frameHeaderSize+3] ^= 0x20
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	if _, _, err := r.Read(); !errors.Is(err, ErrCorruptDatabase) || errors.Is(err, io.EOF) {
		t.Fatalf("payload corruption: %v", err)
	}

	segs, _ := listSegments(storeDir)
	lastPath := segmentPath(storeDir, segs[len(segs)-1])
	tail, err := os.ReadFile(lastPath)
	if err != nil {
		t.Fatal(err)
	}
	torn := make([]byte, len(tail)+13)
	copy(torn, tail)
	if err := os.WriteFile(lastPath, torn, 0o644); err != nil {
		t.Fatal(err)
	}
	tr, err := tbl.Reader(wtTime(rtTimeline()[90]), time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	var lastErr error
	for i := 0; i < 1000; i++ {
		ts, _, err := tr.Read()
		if err != nil || ts.IsZero() {
			lastErr = err
			break
		}
	}
	if !errors.Is(lastErr, ErrCorruptDatabase) {
		t.Fatalf("torn tail: %v", lastErr)
	}
	fi, err := os.Stat(lastPath)
	if err != nil || fi.Size() != int64(len(torn)) {
		t.Fatalf("reader modified the segment: %v", err)
	}
}

func TestReaderConcurrent(t *testing.T) {
	dir := createTestDB(t, 16, 4*16*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	const total = 3000
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < total; i++ {
			if err := w.Write(wtTime(i/3), wtRow{Seq: int64(i)}); err != nil {
				t.Errorf("write: %v", err)
				return
			}
			if i%50 == 0 {
				if err := w.Flush(); err != nil {
					t.Errorf("flush: %v", err)
					return
				}
			}
		}
		if err := w.Flush(); err != nil {
			t.Errorf("flush: %v", err)
		}
	}()

	// Independent readers tail the live store until they have seen everything.
	for k := 0; k < 3; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := tbl.Reader(time.Time{}, time.Time{})
			if err != nil {
				t.Errorf("reader: %v", err)
				return
			}
			defer func() { _ = r.Close() }()
			next := int64(0)
			deadline := time.Now().Add(30 * time.Second)
			for next < total && time.Now().Before(deadline) {
				ts, row, err := r.Read()
				if err != nil {
					t.Errorf("read: %v", err)
					return
				}
				if ts.IsZero() {
					time.Sleep(time.Millisecond)
					continue
				}
				if row.Seq != next {
					t.Errorf("reader got seq %d, want %d", row.Seq, next)
					return
				}
				next++
			}
			if next != total {
				t.Errorf("reader saw %d rows, want %d", next, total)
			}
		}()
	}
	wg.Wait()

	// Many goroutines share one reader; every row is delivered exactly once.
	shared, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	var mu sync.Mutex
	var seen []int64
	var rg sync.WaitGroup
	for g := 0; g < 8; g++ {
		rg.Add(1)
		go func() {
			defer rg.Done()
			var local []int64
			for {
				ts, row, err := shared.Read()
				if err != nil {
					t.Errorf("shared read: %v", err)
					return
				}
				if ts.IsZero() {
					break
				}
				if len(local) > 0 && row.Seq <= local[len(local)-1] {
					t.Errorf("per-goroutine order violated")
					return
				}
				local = append(local, row.Seq)
			}
			mu.Lock()
			seen = append(seen, local...)
			mu.Unlock()
		}()
	}
	rg.Wait()
	sort.Slice(seen, func(i, j int) bool { return seen[i] < seen[j] })
	if len(seen) != total {
		t.Fatalf("shared reader delivered %d rows, want %d", len(seen), total)
	}
	for i, s := range seen {
		if s != int64(i) {
			t.Fatalf("shared reader row %d = %d", i, s)
		}
	}
	if err := shared.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestReaderConcurrentClose(t *testing.T) {
	dir := createTestDB(t, 16, 4*KB)
	db, tbl := openRows(t, dir)
	populate(t, tbl, rtTimeline())
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				_, _, err := r.Read()
				if errors.Is(err, ErrClosed) {
					return
				}
				if err != nil {
					t.Errorf("read: %v", err)
					return
				}
			}
		}()
	}
	time.Sleep(2 * time.Millisecond)
	var cwg sync.WaitGroup
	for k := 0; k < 3; k++ {
		cwg.Add(2)
		go func() { defer cwg.Done(); _ = r.Close() }()
		go func() { defer cwg.Done(); _ = db.Close() }()
	}
	cwg.Wait()
	wg.Wait()
}

func TestReaderReadZeroAllocs(t *testing.T) {
	dir := createTestDB(t, 256, 64*KB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	const total = 20_000
	for i := 0; i < total; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i), Price: math.Sqrt(float64(i))}); err != nil {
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
	next := int64(0)
	read := func() {
		ts, row, err := r.Read()
		if err != nil || ts.IsZero() || row.Seq != next {
			t.Fatalf("read %d: ts=%v row=%+v err=%v", next, ts, row, err)
		}
		next++
	}
	for i := 0; i < 600; i++ {
		read()
	}
	// 5000 reads cross many batch boundaries and several segments.
	if allocs := testing.AllocsPerRun(5000, read); allocs != 0 {
		t.Fatalf("Read allocates %.3f times per call, want 0", allocs)
	}
}
