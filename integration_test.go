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
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/pequin/dnum"
)

type itTrade struct {
	Price   float64
	Amount  float64
	Side    uint8
	TradeID uint64
	Seq     int64
	Exact   dnum.Decimal
	Buy     bool
}

type itBook struct {
	Bids [20]float64
	Asks [20]float64
	Seq  int64
}

type itSlice struct {
	Features [320]float32
	Targets  [5]float32
}

// bitsEqual compares two values field by field, treating floats by their
// IEEE-754 bit patterns so NaN payloads and signed zeros must match exactly.
func bitsEqual(a, b reflect.Value) bool {
	if a.Type() == reflect.TypeFor[dnum.Decimal]() {
		return a.Interface() == b.Interface()
	}
	switch a.Kind() {
	case reflect.Struct:
		for i := 0; i < a.NumField(); i++ {
			if !bitsEqual(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Array:
		for i := 0; i < a.Len(); i++ {
			if !bitsEqual(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Float64:
		return math.Float64bits(a.Float()) == math.Float64bits(b.Float())
	case reflect.Float32:
		return math.Float32bits(float32(a.Float())) == math.Float32bits(float32(b.Float()))
	default:
		return a.Interface() == b.Interface()
	}
}

var itSpecialF64 = []float64{math.Copysign(0, -1), math.NaN(), math.Inf(1), math.Inf(-1), math.SmallestNonzeroFloat64, math.Float64frombits(0x7FF8000000000ABC)}

func itMakeTrade(rng *rand.Rand, i int) itTrade {
	tr := itTrade{Price: 100 + rng.NormFloat64(), Amount: rng.ExpFloat64(), Side: uint8(i % 2), TradeID: rng.Uint64(), Seq: int64(i), Exact: decimalOf(rng.Int64N(1e12), rng.IntN(9)), Buy: i%3 == 0}
	if i%97 == 0 {
		tr.Price = itSpecialF64[(i/97)%len(itSpecialF64)]
	}
	return tr
}

func itMakeBook(rng *rand.Rand, i int) itBook {
	var bk itBook
	mid := 1000 + float64(i)*0.01
	for k := range bk.Bids {
		bk.Bids[k] = mid - float64(k+1)*0.5 + rng.Float64()*0.01
		bk.Asks[k] = mid + float64(k+1)*0.5 + rng.Float64()*0.01
	}
	bk.Seq = int64(i)
	if i%53 == 0 {
		bk.Asks[i%20] = itSpecialF64[(i/53)%len(itSpecialF64)]
	}
	return bk
}

func itMakeSlice(rng *rand.Rand, i int) itSlice {
	var s itSlice
	for k := range s.Features {
		s.Features[k] = float32(math.Sin(float64(i+k))) + rng.Float32()*1e-3
	}
	for k := range s.Targets {
		s.Targets[k] = float32(i*5 + k)
	}
	if i%31 == 0 {
		s.Features[i%320] = float32(math.NaN())
	}
	return s
}

func itCreate(t testing.TB) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "market")
	b := New(dir)
	b.Schema("trades", itTrade{}, 16*KB, 256*KB)
	b.Schema("book_snapshots", itBook{}, 64*KB, 512*KB)
	b.Schema("slices_1s", itSlice{}, 128*KB, 1*MB)
	if err := b.Create(); err != nil {
		t.Fatalf("create: %v", err)
	}
	return dir
}

// writeStore writes n generated rows with non-decreasing timestamps through
// one writer while a second goroutine flushes concurrently.
func writeStore[T any](t *testing.T, db *DB, name string, n int, gen func(*rand.Rand, int) T) ([]time.Time, []T) {
	t.Helper()
	tbl, err := Store[T](db, name)
	if err != nil {
		t.Errorf("store %s: %v", name, err)
		return nil, nil
	}
	w, err := tbl.Writer()
	if err != nil {
		t.Errorf("writer %s: %v", name, err)
		return nil, nil
	}
	rng := rand.New(rand.NewPCG(uint64(len(name)), uint64(n)))
	loc := time.FixedZone("UTC-5", -5*3600)
	times := make([]time.Time, n)
	rows := make([]T, n)
	stop := make(chan struct{})
	var fwg sync.WaitGroup
	fwg.Add(1)
	go func() {
		defer fwg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if err := w.Flush(); err != nil {
					t.Errorf("flush %s: %v", name, err)
					return
				}
				time.Sleep(200 * time.Microsecond)
			}
		}
	}()
	base := time.Date(2026, 3, 1, 9, 30, 0, 0, loc)
	for i := 0; i < n; i++ {
		times[i] = base.Add(time.Duration(i/3) * time.Microsecond)
		rows[i] = gen(rng, i)
		if err := w.Write(times[i], rows[i]); err != nil {
			t.Errorf("write %s: %v", name, err)
			break
		}
	}
	close(stop)
	fwg.Wait()
	if err := w.Close(); err != nil {
		t.Errorf("close %s: %v", name, err)
	}
	return times, rows
}

func verifyStore[T any](t *testing.T, db *DB, name string, times []time.Time, rows []T) {
	t.Helper()
	tbl, err := Store[T](db, name)
	if err != nil {
		t.Fatalf("store %s: %v", name, err)
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader %s: %v", name, err)
	}
	defer func() { _ = r.Close() }()
	for i := range rows {
		ts, row, err := r.Read()
		if err != nil || ts.IsZero() {
			t.Fatalf("%s row %d: ts=%v err=%v", name, i, ts, err)
		}
		if !ts.Equal(times[i]) || ts.Location() != time.UTC || ts.UnixNano() != times[i].UnixNano() {
			t.Fatalf("%s row %d: timestamp %v, want %v in UTC", name, i, ts, times[i].UTC())
		}
		if !bitsEqual(reflect.ValueOf(row), reflect.ValueOf(rows[i])) {
			t.Fatalf("%s row %d: value mismatch", name, i)
		}
	}
	if ts, _, err := r.Read(); !ts.IsZero() || err != nil {
		t.Fatalf("%s: expected end of range, got %v %v", name, ts, err)
	}
}

func TestIntegrationMultiStoreFidelity(t *testing.T) {
	dir := itCreate(t)
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if got := db.Stores(); !reflect.DeepEqual(got, []string{"trades", "book_snapshots", "slices_1s"}) {
		t.Fatalf("stores = %v", got)
	}
	var (
		wg                  sync.WaitGroup
		tradeTimes, bkTimes []time.Time
		slTimes             []time.Time
		trades              []itTrade
		books               []itBook
		slices              []itSlice
	)
	wg.Add(3)
	go func() { defer wg.Done(); tradeTimes, trades = writeStore(t, db, "trades", 6000, itMakeTrade) }()
	go func() { defer wg.Done(); bkTimes, books = writeStore(t, db, "book_snapshots", 3000, itMakeBook) }()
	go func() { defer wg.Done(); slTimes, slices = writeStore(t, db, "slices_1s", 600, itMakeSlice) }()
	wg.Wait()
	if t.Failed() {
		return
	}
	verifyStore(t, db, "trades", tradeTimes, trades)
	verifyStore(t, db, "book_snapshots", bkTimes, books)
	verifyStore(t, db, "slices_1s", slTimes, slices)
}

func TestIntegrationStress(t *testing.T) {
	dir := createTestDB(t, 16, 2*16*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	const writers, perWriter = 6, 400
	var (
		genMu   sync.Mutex
		nextSeq int64
		wg      sync.WaitGroup
		done    = make(chan struct{})
	)
	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				genMu.Lock()
				seq := nextSeq
				err := w.Write(wtTime(int(seq/4)), wtRow{Seq: seq})
				if err == nil {
					nextSeq++
				}
				genMu.Unlock()
				if err != nil {
					t.Errorf("write: %v", err)
					return
				}
			}
		}()
	}
	var aux sync.WaitGroup
	aux.Add(2)
	go func() {
		defer aux.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			if err := w.Flush(); err != nil {
				t.Errorf("flush: %v", err)
				return
			}
			time.Sleep(100 * time.Microsecond)
		}
	}()
	go func() {
		defer aux.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			genMu.Lock()
			cut := nextSeq/4 - 150
			genMu.Unlock()
			if cut > 0 {
				if err := w.DeleteBefore(wtTime(int(cut))); err != nil {
					t.Errorf("delete: %v", err)
					return
				}
			}
			time.Sleep(300 * time.Microsecond)
		}
	}()
	// Tailing readers restart from their last timestamp when they fall behind
	// a deleted segment, and must always observe strictly increasing sequences.
	for k := 0; k < 3; k++ {
		aux.Add(1)
		go func() {
			defer aux.Done()
			last := int64(-1)
			var from time.Time
			for {
				r, err := tbl.Reader(from, time.Time{})
				if err != nil {
					t.Errorf("reader: %v", err)
					return
				}
				sessionLast := int64(-1)
				restart := false
				for !restart {
					ts, row, err := r.Read()
					switch {
					case errors.Is(err, ErrSegmentDeleted):
						restart = true
					case err != nil:
						t.Errorf("read: %v", err)
						_ = r.Close()
						return
					case ts.IsZero():
						select {
						case <-done:
							_ = r.Close()
							return
						default:
							time.Sleep(200 * time.Microsecond)
						}
					default:
						// Within one session rows arrive gap-free; only the first row
						// after a restart may skip rows pruned in the meantime.
						if sessionLast >= 0 && row.Seq != sessionLast+1 {
							t.Errorf("reader order violated: %d after %d", row.Seq, sessionLast)
							_ = r.Close()
							return
						}
						sessionLast = row.Seq
						if row.Seq > last {
							last, from = row.Seq, ts
						}
					}
				}
				_ = r.Close()
			}
		}()
	}
	wg.Wait()
	close(done)
	aux.Wait()
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if t.Failed() {
		return
	}
	// After pruning only a prefix is gone: the survivors form a contiguous
	// run that ends with the last accepted sequence.
	shared, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	var mu sync.Mutex
	var seen []int64
	var rg sync.WaitGroup
	for g := 0; g < 4; g++ {
		rg.Add(1)
		go func() {
			defer rg.Done()
			for {
				ts, row, err := shared.Read()
				if err != nil {
					t.Errorf("shared read: %v", err)
					return
				}
				if ts.IsZero() {
					return
				}
				mu.Lock()
				seen = append(seen, row.Seq)
				mu.Unlock()
			}
		}()
	}
	rg.Wait()
	sort.Slice(seen, func(i, j int) bool { return seen[i] < seen[j] })
	if len(seen) == 0 || seen[len(seen)-1] != writers*perWriter-1 {
		t.Fatalf("final reader lost the tail: %d rows", len(seen))
	}
	for i := 1; i < len(seen); i++ {
		if seen[i] != seen[i-1]+1 {
			t.Fatalf("gap after pruning between %d and %d", seen[i-1], seen[i])
		}
	}
}

// lastSegmentFrames returns the frame offsets of the last segment.
func lastSegmentFrames(t *testing.T, storeDir string) (string, []int64, int64) {
	t.Helper()
	segs, err := listSegments(storeDir)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	path := segmentPath(storeDir, segs[len(segs)-1])
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var offs []int64
	for pos := 0; pos < len(data); {
		var hdr [frameHeaderSize]byte
		copy(hdr[:], data[pos:])
		offs = append(offs, int64(pos))
		pos += frameHeaderSize + int(parseFrameHeader(hdr).size)
	}
	return path, offs, int64(len(data))
}

func TestIntegrationPowerLoss(t *testing.T) {
	const maxRows = 8
	dir := createTestDB(t, maxRows, 6*maxRows*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	storeDir := filepath.Join(dir, "rows")
	rng := rand.New(rand.NewPCG(99, 100))
	var want []int64 // surviving sequence numbers in order
	seq := int64(0)
	for iter := 0; iter < 24; iter++ {
		w, err := tbl.Writer()
		if err != nil {
			t.Fatalf("iteration %d: writer after crash: %v", iter, err)
		}
		n := 3*maxRows + rng.IntN(3*maxRows)
		var batch []int64
		for i := 0; i < n; i++ {
			if err := w.Write(wtTime(int(seq)), wtRow{Seq: seq, Price: float64(seq)}); err != nil {
				t.Fatalf("iteration %d: write: %v", iter, err)
			}
			batch = append(batch, seq)
			seq++
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		path, offs, size := lastSegmentFrames(t, storeDir)
		lastFrame := offs[len(offs)-1]
		lastRows := n % maxRows
		if lastRows == 0 {
			lastRows = maxRows
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		switch iter % 4 {
		case 0: // Torn header.
			data = data[:lastFrame+1+rng.Int64N(frameHeaderSize-1)]
		case 1: // Torn payload.
			data = data[:lastFrame+frameHeaderSize+rng.Int64N(size-lastFrame-frameHeaderSize)]
		case 2: // Bit flip in the tail checksum.
			data[lastFrame+24+rng.Int64N(4)] ^= 1 << rng.UintN(8)
		default: // Bit flip in the tail payload.
			data[lastFrame+frameHeaderSize+rng.Int64N(size-lastFrame-frameHeaderSize)] ^= 1 << rng.UintN(8)
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		want = append(want, batch[:len(batch)-lastRows]...)
		seq = batch[len(batch)-lastRows] // Lost rows are rewritten with the same timestamps.
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	// The final damaged tail is still present; a writer open repairs it.
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("final writer: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("final close: %v", err)
	}
	for i, s := range want {
		ts, row, err := r.Read()
		if err != nil || ts.IsZero() {
			t.Fatalf("row %d: ts=%v err=%v", i, ts, err)
		}
		if row.Seq != s || ts.UnixNano() != wtTime(int(s)).UnixNano() {
			t.Fatalf("row %d: seq %d, want %d", i, row.Seq, s)
		}
	}
	if ts, _, err := r.Read(); !ts.IsZero() || err != nil {
		t.Fatalf("expected clean end, got %v %v", ts, err)
	}
}

const itChildEnv = "TSDB_IT_CHILD_DIR"

// TestIntegrationLockHelperProcess runs in a child process spawned by
// TestIntegrationCrossProcessLock.
func TestIntegrationLockHelperProcess(t *testing.T) {
	dir := os.Getenv(itChildEnv)
	if dir == "" {
		t.Skip("helper process only")
	}
	db, err := Open(dir)
	if err != nil {
		_, _ = os.Stdout.WriteString("error open\n")
		os.Exit(2)
	}
	tbl, err := Store[wtRow](db, "rows")
	if err != nil {
		_, _ = os.Stdout.WriteString("error store\n")
		os.Exit(2)
	}
	writerResult := "writer-ok"
	if w, err := tbl.Writer(); errors.Is(err, ErrWriterAlreadyOpen) {
		writerResult = "writer-locked"
	} else if err == nil {
		_ = w.Close()
	}
	r, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		_, _ = os.Stdout.WriteString(writerResult + " reader-error\n")
		os.Exit(2)
	}
	n := 0
	for {
		ts, _, err := r.Read()
		if err != nil || ts.IsZero() {
			break
		}
		n++
	}
	_ = db.Close()
	_, _ = os.Stdout.WriteString(writerResult + " rows=" + strconv.Itoa(n) + "\n")
	os.Exit(0)
}

func TestIntegrationCrossProcessLock(t *testing.T) {
	dir := createTestDB(t, 16, 4*KB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for i := 0; i < 50; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestIntegrationLockHelperProcess$")
	cmd.Env = append(os.Environ(), itChildEnv+"="+dir)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("helper failed: %v (%s)", err, out)
	}
	line, _ := bufio.NewReader(bytes.NewReader(out)).ReadString('\n')
	if strings.TrimSpace(line) != "writer-locked rows=50" {
		t.Fatalf("helper output %q, want %q", line, "writer-locked rows=50")
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	cmd = exec.Command(os.Args[0], "-test.run=^TestIntegrationLockHelperProcess$")
	cmd.Env = append(os.Environ(), itChildEnv+"="+dir)
	out, err = cmd.Output()
	if err != nil || !strings.HasPrefix(string(out), "writer-ok rows=50") {
		t.Fatalf("helper after release: %q %v", out, err)
	}
}

func TestSegmentFilesShareDelete(t *testing.T) {
	dir := t.TempDir()
	created := filepath.Join(dir, segmentFileName(1))
	wf, err := openSegmentFile(created, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := wf.Write([]byte("frame")); err != nil {
		t.Fatalf("write: %v", err)
	}
	rf, err := openSegmentFile(created, os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open read-only: %v", err)
	}
	rw, err := openSegmentFile(created, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open read-write: %v", err)
	}
	if err := removeSegmentFile(created); err != nil {
		t.Fatalf("remove with writer, reader, and recovery handles open: %v", err)
	}
	// The name must vanish immediately (POSIX semantics), so listings never
	// show a delete-pending segment and the name can be reused at once.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("deleted segment still listed while handles are open: %v", entries[0].Name())
	}
	recreated, err := openSegmentFile(created, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		t.Fatalf("recreate deleted name while old handles are open: %v", err)
	}
	if err := recreated.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := removeSegmentFile(created); err != nil {
		t.Fatalf("remove recreated file: %v", err)
	}
	if err := removeSegmentFile(created); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("remove missing file error = %v, want os.ErrNotExist", err)
	}
	buf := make([]byte, 5)
	if _, err := rf.ReadAt(buf, 0); err != nil || string(buf) != "frame" {
		t.Fatalf("open handle unusable after delete: %v", err)
	}
	for _, f := range []*os.File{wf, rf, rw} {
		if err := f.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	}
	if _, err := openSegmentFile(filepath.Join(dir, "missing.dat"), os.O_RDONLY, 0); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file error = %v, want os.ErrNotExist", err)
	}

	if runtime.GOOS != "windows" {
		return
	}
	// Control: a handle opened without FILE_SHARE_DELETE blocks deletion, so
	// the checks above really exercise the sharing mode.
	plain := filepath.Join(dir, "plain.dat")
	if err := os.WriteFile(plain, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	pf, err := os.Open(plain)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pf.Close() }()
	if err := os.Remove(plain); err == nil {
		t.Log("platform allows deleting files opened without FILE_SHARE_DELETE")
	}
}

func TestIntegrationDeleteWhileReadersOpen(t *testing.T) {
	dir := createTestDB(t, 4, 4*wtRowBytes)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for i := 0; i < 48; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	// Each reader holds a different closed segment open.
	readers := make([]*Reader[wtRow], 0, 4)
	for _, from := range []int{0, 4, 8, 12} {
		r, err := tbl.Reader(wtTime(from), time.Time{})
		if err != nil {
			t.Fatalf("reader: %v", err)
		}
		if _, _, err := r.Read(); err != nil {
			t.Fatalf("read: %v", err)
		}
		readers = append(readers, r)
	}
	if err := w.DeleteBefore(wtTime(40)); err != nil {
		t.Fatalf("delete with open reader handles: %v", err)
	}
	segs, err := listSegments(filepath.Join(dir, "rows"))
	if err != nil {
		t.Fatalf("list after delete: %v", err)
	}
	if segs[0] <= 4 {
		t.Fatalf("segments held by readers were not deleted: %v", segs)
	}
	for r := range readers {
		if err := readers[r].Close(); err != nil {
			t.Fatalf("close reader: %v", err)
		}
	}
}

func TestRotationAndRetentionMemoryHandleSoak(t *testing.T) {
	baseDir := t.TempDir()
	dbDir := filepath.Join(baseDir, "soak")

	runtime.GC()
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	const (
		batchRows   = 100
		totalRows   = 30_000
		warmupRows  = 4_000
		retainRows  = 2_000
		pruneStride = 200
	)
	bld := New(dbDir)
	bld.Schema("rows", wtRow{}, uint64(batchRows*wtRowBytes), uint64(batchRows*wtRowBytes))
	if err := bld.Create(); err != nil {
		t.Fatalf("create: %v", err)
	}
	db, err := Open(dbDir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	tbl, err := Store[wtRow](db, "rows")
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	tailer, err := tbl.Reader(time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("tailer: %v", err)
	}

	var (
		readNext   int
		warmupHeap uint64
		prunes     int
	)
	drainTailer := func() {
		for {
			ts, row, rerr := tailer.Read()
			if rerr != nil {
				t.Fatalf("tailer read at %d: %v", readNext, rerr)
			}
			if ts.IsZero() {
				return
			}
			if row.Seq != int64(readNext) {
				t.Fatalf("tailer seq = %d, want %d", row.Seq, readNext)
			}
			readNext++
		}
	}

	rng := rand.New(rand.NewPCG(77, 88))
	for i := 0; i < totalRows; i++ {
		price := math.Float64frombits(0x3FF0000000000000 | (rng.Uint64() & 0x000FFFFFFFFFFFFF))
		qty := math.Float32frombits(0x3F800000 | (uint32(rng.Uint64()) & 0x007FFFFF))
		row := wtRow{Price: price, Qty: qty, Seq: int64(i), Side: uint8(i & 1)}
		if err := w.Write(wtTime(i), row); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		if (i+1)%batchRows == 0 {
			drainTailer()
		}
		if i+1 > retainRows && (i+1)%pruneStride == 0 {
			cut := i + 1 - retainRows
			if err := w.DeleteBefore(wtTime(cut)); err != nil {
				t.Fatalf("delete before %d: %v", cut, err)
			}
			prunes++
			// Periodically exercise short-lived range readers across retained segments.
			if prunes%4 == 0 {
				rr, rerr := tbl.Reader(wtTime(cut+batchRows), wtTime(i))
				if rerr != nil {
					t.Fatalf("range reader: %v", rerr)
				}
				count := 0
				for count < 64 {
					rts, _, rerr := rr.Read()
					if rerr != nil {
						_ = rr.Close()
						t.Fatalf("range read: %v", rerr)
					}
					if rts.IsZero() {
						break
					}
					count++
				}
				if cerr := rr.Close(); cerr != nil {
					t.Fatalf("close range reader: %v", cerr)
				}
			}
		}
		if i+1 == warmupRows {
			runtime.GC()
			runtime.GC()
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			warmupHeap = ms.HeapAlloc
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	drainTailer()
	if readNext != totalRows {
		t.Fatalf("tailer consumed %d rows, want %d", readNext, totalRows)
	}
	segs, err := listSegments(filepath.Join(dbDir, "rows"))
	if err != nil {
		t.Fatalf("list segments: %v", err)
	}
	if len(segs) == 0 || segs[len(segs)-1] < 100 || segs[0] < 80 {
		t.Fatalf("unexpected rotation/prune bounds: first=%d last=%d count=%d", segs[0], segs[len(segs)-1], len(segs))
	}

	runtime.GC()
	runtime.GC()
	var endMS runtime.MemStats
	runtime.ReadMemStats(&endMS)
	const maxHeapDrift = 8 << 20
	if endMS.HeapAlloc > warmupHeap+maxHeapDrift {
		t.Fatalf("heap drifted from %d to %d bytes across %d rows", warmupHeap, endMS.HeapAlloc, totalRows)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("db close: %v", err)
	}
	// On Windows, RemoveAll fails immediately if any segment or lock handle leaked.
	if err := os.RemoveAll(dbDir); err != nil {
		t.Fatalf("remove database directory after close: %v", err)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for runtime.NumGoroutine() > baseGoroutines && time.Now().Before(deadline) {
		runtime.Gosched()
		time.Sleep(5 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseGoroutines {
		t.Fatalf("leaked goroutines: before=%d after=%d", baseGoroutines, got)
	}
}

// expectedExports lists the complete public API of the package.
var expectedExports = []string{
	"Builder", "Builder.Create", "Builder.Schema",
	"DB", "DB.Close", "DB.Stores",
	"ErrAlreadyExists", "ErrClosed", "ErrCorruptDatabase", "ErrInvalidSchema",
	"ErrInvalidTimestamp", "ErrNotFound", "ErrSchemaMismatch", "ErrSegmentDeleted",
	"ErrTimestampOutOfOrder", "ErrWriterAlreadyOpen", "ErrWriterFailed",
	"GB", "KB", "MB",
	"New", "Open",
	"Reader", "Reader.Close", "Reader.Read",
	"Store",
	"Table", "Table.Reader", "Table.Writer",
	"Writer", "Writer.Close", "Writer.DeleteBefore", "Writer.Flush", "Writer.Write",
}

// receiverName returns the base type name of a method receiver.
func receiverName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.StarExpr:
		return receiverName(e.X)
	case *ast.IndexExpr:
		return receiverName(e.X)
	case *ast.IndexListExpr:
		return receiverName(e.X)
	case *ast.Ident:
		return e.Name
	}
	return ""
}

func TestRepositoryPurity(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	allowedFiles := map[string]bool{".gitignore": true, "LICENSE": true, "README.md": true, "go.mod": true, "go.sum": true}
	validGoName := regexp.MustCompile(`^[a-z0-9_]+\.go$`)
	var goFiles []string
	for _, e := range entries {
		name := e.Name()
		switch {
		case e.IsDir() && name == ".git":
		case e.IsDir():
			t.Errorf("unexpected directory %s", name)
		case strings.HasSuffix(name, ".go"):
			if !validGoName.MatchString(name) {
				t.Errorf("invalid Go file name %s", name)
			}
			goFiles = append(goFiles, name)
		case name == "go.work" || name == "go.work.sum": // of a developer, ignored by git
		case !allowedFiles[name]:
			t.Errorf("unexpected file %s", name)
		}
	}
	for name := range allowedFiles {
		if _, err := os.Stat(name); err != nil {
			t.Errorf("required file %s missing: %v", name, err)
		}
	}

	t.Run("go.mod", func(t *testing.T) {
		data, err := os.ReadFile("go.mod")
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		var directives []string
		for _, l := range lines {
			if l = strings.TrimSpace(l); l != "" {
				directives = append(directives, l)
			}
		}
		if len(directives) != 3 || directives[0] != "module github.com/pequin/tsdb" ||
			!strings.HasPrefix(directives[1], "go 1.") || !strings.HasPrefix(directives[2], "require github.com/pequin/dnum v") {
			t.Fatalf("go.mod must contain only the module path, the go version and dnum, got %q", directives)
		}
	})

	t.Run("gitignore", func(t *testing.T) {
		data, err := os.ReadFile(".gitignore")
		if err != nil {
			t.Fatal(err)
		}
		have := map[string]bool{}
		for _, l := range strings.Split(string(data), "\n") {
			have[strings.TrimSpace(l)] = true
		}
		for _, p := range []string{
			"*.exe", "*.test", "*.out", "coverage.txt", "bin/", "dist/", "vendor/",
			"go.work", "go.work.sum",
			".DS_Store", "Thumbs.db", "desktop.ini", ".vscode/", ".idea/", "*.swp", "*.swo",
			".env", ".env.*", "*.pem", "*.key",
			"AGENTS.md", "ARCHITECTURE.md", "CLAUDE.md", "GEMINI.md", ".agents/", ".cursor*", ".windsurf/",
		} {
			if !have[p] {
				t.Errorf(".gitignore lacks %q", p)
			}
		}
	})

	t.Run("license", func(t *testing.T) {
		data, err := os.ReadFile("LICENSE")
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"Apache License", "Version 2.0, January 2004", "Copyright 2026 Vasiliy Vdovin"} {
			if !bytes.Contains(data, []byte(want)) {
				t.Errorf("LICENSE does not contain %q", want)
			}
		}
		sum := sha256.Sum256(data)
		if got := hex.EncodeToString(sum[:]); got != "609dcca7f34688f2a6da147d594c633d3c38b5c94eb867bb93dc678122629762" {
			t.Fatalf("LICENSE text differs from the Apache License 2.0 with the 2026 Vasiliy Vdovin notice (sha256 %s)", got)
		}
	})

	t.Run("license header", func(t *testing.T) {
		const wantHeader = "// Copyright 2026 Vasiliy Vdovin\n" +
			"//\n" +
			"// Licensed under the Apache License, Version 2.0 (the \"License\");\n" +
			"// you may not use this file except in compliance with the License.\n" +
			"// You may obtain a copy of the License at\n" +
			"//\n" +
			"//     http://www.apache.org/licenses/LICENSE-2.0\n" +
			"//\n" +
			"// Unless required by applicable law or agreed to in writing, software\n" +
			"// distributed under the License is distributed on an \"AS IS\" BASIS,\n" +
			"// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.\n" +
			"// See the License for the specific language governing permissions and\n" +
			"// limitations under the License.\n\n"
		for _, name := range goFiles {
			data, err := os.ReadFile(name)
			if err != nil {
				t.Fatalf("read %s: %v", name, err)
			}
			if !bytes.HasPrefix(data, []byte(wantHeader)) {
				t.Errorf("%s is missing the standard 13-line Apache 2.0 header", name)
			}
		}
	})

	t.Run("api and code", func(t *testing.T) {
		fset := token.NewFileSet()
		var exports []string
		for _, name := range goFiles {
			f, err := parser.ParseFile(fset, name, nil, 0)
			if err != nil {
				t.Fatalf("parse %s: %v", name, err)
			}
			for _, imp := range f.Imports {
				path, _ := strconv.Unquote(imp.Path.Value)
				if first, _, _ := strings.Cut(path, "/"); strings.Contains(first, ".") && path != "github.com/pequin/dnum" || path == "C" {
					t.Errorf("%s imports %q: only the standard library and dnum are allowed", name, path)
				}
			}
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			ast.Inspect(f, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "panic" {
						t.Errorf("%s calls panic at %s", name, fset.Position(call.Pos()))
					}
				}
				return true
			})
			for _, decl := range f.Decls {
				switch d := decl.(type) {
				case *ast.FuncDecl:
					if !d.Name.IsExported() {
						continue
					}
					if d.Recv == nil {
						exports = append(exports, d.Name.Name)
					} else if recv := receiverName(d.Recv.List[0].Type); ast.IsExported(recv) {
						exports = append(exports, recv+"."+d.Name.Name)
					}
				case *ast.GenDecl:
					for _, spec := range d.Specs {
						switch s := spec.(type) {
						case *ast.TypeSpec:
							if s.Name.IsExported() {
								exports = append(exports, s.Name.Name)
								if st, ok := s.Type.(*ast.StructType); ok {
									for _, fld := range st.Fields.List {
										for _, n := range fld.Names {
											if n.IsExported() {
												t.Errorf("exported field %s.%s", s.Name.Name, n.Name)
											}
										}
									}
								}
							}
						case *ast.ValueSpec:
							for _, n := range s.Names {
								if n.IsExported() {
									exports = append(exports, n.Name)
								}
							}
						}
					}
				}
			}
		}
		sort.Strings(exports)
		want := append([]string(nil), expectedExports...)
		sort.Strings(want)
		if !reflect.DeepEqual(exports, want) {
			t.Fatalf("exported API mismatch:\n got %v\nwant %v", exports, want)
		}
	})

	t.Run("text format", func(t *testing.T) {
		files := append([]string{".gitignore", "LICENSE", "README.md", "go.mod", "go.sum"}, goFiles...)
		for _, name := range files {
			data, err := os.ReadFile(name)
			if err != nil {
				t.Errorf("read %s: %v", name, err)
				continue
			}
			switch {
			case !utf8.Valid(data):
				t.Errorf("%s is not valid UTF-8", name)
			case bytes.HasPrefix(data, []byte{0xEF, 0xBB, 0xBF}):
				t.Errorf("%s starts with a byte order mark", name)
			case bytes.IndexByte(data, '\r') >= 0:
				t.Errorf("%s contains carriage returns", name)
			case len(data) == 0 || data[len(data)-1] != '\n' || bytes.HasSuffix(data, []byte("\n\n")):
				t.Errorf("%s must end with exactly one newline", name)
			}
			for i, c := range data {
				if c >= 0x7F || (c < 0x20 && c != '\n' && c != '\t') {
					t.Errorf("%s contains a non-ASCII or control byte at offset %d", name, i)
					break
				}
			}
		}
	})
}

// newBenchRows creates a rows store with large batches and segments.
func newBenchRows(b *testing.B) (*DB, *Table[wtRow]) {
	b.Helper()
	dir := filepath.Join(b.TempDir(), "bench")
	bld := New(dir)
	bld.Schema("rows", wtRow{}, 64*KB, 256*MB)
	if err := bld.Create(); err != nil {
		b.Fatalf("create: %v", err)
	}
	db, err := Open(dir)
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	tbl, err := Store[wtRow](db, "rows")
	if err != nil {
		b.Fatalf("store: %v", err)
	}
	return db, tbl
}

// requireZeroAllocs fails the benchmark if op allocates in steady state. It
// runs before the timed loop, which ResetTimer then measures in isolation.
func requireZeroAllocs(b *testing.B, op func()) {
	b.Helper()
	if allocs := testing.AllocsPerRun(2000, op); allocs != 0 {
		b.Fatalf("steady-state operation allocates %.2f times, want 0", allocs)
	}
}

func BenchmarkWrite(b *testing.B) {
	db, tbl := newBenchRows(b)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		b.Fatalf("writer: %v", err)
	}
	ns := wtBase.UnixNano()
	row := wtRow{Price: 101.25, Qty: 0.5, Side: 1}
	write := func() {
		ns += 1000
		row.Seq++
		row.Price += 0.01
		if err := w.Write(time.Unix(0, ns), row); err != nil {
			b.Fatalf("write: %v", err)
		}
	}
	for i := 0; i < 10_000; i++ {
		write()
	}
	requireZeroAllocs(b, write)
	b.ReportAllocs()
	b.SetBytes(wtRowBytes)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		write()
	}
}

// benchReader returns a function that reads the next of total rows,
// reopening the reader with the timer stopped once all rows were consumed, so
// only steady-state reads are measured.
func benchReader[T any](b *testing.B, tbl *Table[T], total int) func() {
	b.Helper()
	var r *Reader[T]
	left := 0
	reopen := func() {
		if r != nil {
			_ = r.Close()
		}
		var err error
		if r, err = tbl.Reader(time.Time{}, time.Time{}); err != nil {
			b.Fatalf("reader: %v", err)
		}
		left = total
	}
	reopen()
	b.Cleanup(func() { _ = r.Close() })
	read := func() {
		ts, _, err := r.Read()
		if err != nil || ts.IsZero() {
			b.Fatalf("read: ts=%v err=%v", ts, err)
		}
		left--
	}
	return func() {
		if left == 0 {
			// Reopening and the first decode (which sizes the reader's
			// buffers) are setup, not steady state.
			b.StopTimer()
			reopen()
			read()
			b.StartTimer()
			return
		}
		read()
	}
}

func BenchmarkRead(b *testing.B) {
	db, tbl := newBenchRows(b)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		b.Fatalf("writer: %v", err)
	}
	for i := 0; i < 200_000; i++ {
		if err := w.Write(wtBase.Add(time.Duration(i)*time.Microsecond), wtRow{Seq: int64(i), Price: 100 + float64(i%1000)*0.01, Qty: 1}); err != nil {
			b.Fatalf("write: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatalf("close: %v", err)
	}
	read := benchReader(b, tbl, 200_000)
	for i := 0; i < 10_000; i++ {
		read()
	}
	requireZeroAllocs(b, read)
	b.ReportAllocs()
	b.SetBytes(wtRowBytes)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		read()
	}
}

func BenchmarkReadWideFloat32(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "wide")
	bld := New(dir)
	bld.Schema("slices_1s", itSlice{}, 2*MB, 256*MB)
	if err := bld.Create(); err != nil {
		b.Fatalf("create: %v", err)
	}
	db, err := Open(dir)
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	tbl, err := Store[itSlice](db, "slices_1s")
	if err != nil {
		b.Fatalf("store: %v", err)
	}
	w, err := tbl.Writer()
	if err != nil {
		b.Fatalf("writer: %v", err)
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 20_000; i++ {
		if err := w.Write(wtBase.Add(time.Duration(i)*time.Second), itMakeSlice(rng, i)); err != nil {
			b.Fatalf("write: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatalf("close: %v", err)
	}
	read := benchReader(b, tbl, 20_000)
	for i := 0; i < 5_000; i++ {
		read()
	}
	requireZeroAllocs(b, read)
	b.ReportAllocs()
	b.SetBytes(8 + 325*4)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		read()
	}
}
