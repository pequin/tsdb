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
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

type wtRow struct {
	Price float64
	Qty   float32
	Seq   int64
	Side  uint8
}

type wtQuote struct {
	Bid [4]float64
	Ask [4]float64
}

type wtRenamed struct {
	Cost float64
	Qty  float32
	Seq  int64
	Side uint8
}

const wtRowBytes = 8 + 8 + 4 + 8 + 1

var wtBase = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func wtTime(i int) time.Time { return wtBase.Add(time.Duration(i) * time.Millisecond) }

// createTestDB creates a database with a "rows" store of maxRows rows per
// batch and the given segment size, plus a "quotes" store.
func createTestDB(t testing.TB, maxRows int, segmentSize uint64) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	b := New(dir)
	b.Schema("rows", wtRow{}, uint64(maxRows*wtRowBytes), segmentSize)
	b.Schema("quotes", wtQuote{}, MB, 64*MB)
	if err := b.Create(); err != nil {
		t.Fatalf("create: %v", err)
	}
	return dir
}

func openRows(t testing.TB, dir string) (*DB, *Table[wtRow]) {
	t.Helper()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	tbl, err := Store[wtRow](db, "rows")
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	return db, tbl
}

// readStoreFrames decodes every frame of every segment in storeDir.
func readStoreFrames[T any](t testing.TB, storeDir string, layout *structLayout) ([]int64, []T) {
	t.Helper()
	segs, err := listSegments(storeDir)
	if err != nil {
		t.Fatalf("list segments: %v", err)
	}
	dec, err := newBatchDecoder(layout, codecFlate)
	if err != nil {
		t.Fatalf("decoder: %v", err)
	}
	var allTs []int64
	var allRows []T
	tsBuf := make([]int64, layout.maxBatchRows)
	rowBuf := make([]T, layout.maxBatchRows)
	for _, id := range segs {
		data, err := os.ReadFile(segmentPath(storeDir, id))
		if err != nil {
			t.Fatalf("read segment: %v", err)
		}
		for pos := 0; pos < len(data); {
			var hdr [frameHeaderSize]byte
			copy(hdr[:], data[pos:])
			h := parseFrameHeader(hdr)
			end := pos + frameHeaderSize + int(h.size)
			n, err := dec.decode(&hdr, data[pos+frameHeaderSize:end], tsBuf, unsafe.Pointer(&rowBuf[0]))
			if err != nil {
				t.Fatalf("segment %d offset %d: %v", id, pos, err)
			}
			allTs = append(allTs, tsBuf[:n]...)
			allRows = append(allRows, rowBuf[:n]...)
			pos = end
		}
	}
	return allTs, allRows
}

// countFrames walks the frame headers of a segment file.
func countFrames(t testing.TB, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read segment: %v", err)
	}
	frames := 0
	for pos := 0; pos < len(data); frames++ {
		var hdr [frameHeaderSize]byte
		copy(hdr[:], data[pos:])
		pos += frameHeaderSize + int(parseFrameHeader(hdr).size)
	}
	return frames
}

func TestBuilderLifecycle(t *testing.T) {
	dir := createTestDB(t, 16, 4*KB)
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	stores := db.Stores()
	if !reflect.DeepEqual(stores, []string{"rows", "quotes"}) {
		t.Fatalf("stores = %v", stores)
	}
	stores[0] = "mutated"
	if db.Stores()[0] != "rows" {
		t.Fatal("Stores must return a defensive copy")
	}
	for _, store := range []string{"rows", "quotes"} {
		if fi, err := os.Stat(filepath.Join(dir, store)); err != nil || !fi.IsDir() {
			t.Fatalf("store directory %s missing: %v", store, err)
		}
	}
	if _, err := Store[wtRow](db, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown store: %v", err)
	}
	if _, err := Store[wtRenamed](db, "rows"); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("renamed field: %v", err)
	}
	if _, err := Store[wtRow](db, "quotes"); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("wrong store: %v", err)
	}
	if _, err := Store[*wtRow](db, "rows"); !errors.Is(err, ErrInvalidSchema) {
		t.Fatalf("pointer type: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if _, err := Store[wtRow](db, "rows"); !errors.Is(err, ErrClosed) {
		t.Fatalf("store on closed db: %v", err)
	}

	again := New(dir)
	again.Schema("rows", wtRow{}, KB, KB)
	if err := again.Create(); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("create twice: %v", err)
	}
}

func TestBuilderCreateTargets(t *testing.T) {
	nonEmpty := t.TempDir()
	if err := os.WriteFile(filepath.Join(nonEmpty, "other"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	b := New(nonEmpty)
	b.Schema("rows", wtRow{}, KB, KB)
	if err := b.Create(); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("non-empty dir: %v", err)
	}

	stale := t.TempDir()
	if err := os.WriteFile(filepath.Join(stale, schemaTempFileName), []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	b = New(stale)
	b.Schema("rows", wtRow{}, KB, KB)
	if err := b.Create(); err != nil {
		t.Fatalf("stale temp file: %v", err)
	}
	if _, err := os.Stat(filepath.Join(stale, schemaTempFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale temp file not replaced: %v", err)
	}

	// (a) Aborted Create leaving schema.tmp and an empty registered store subdir.
	aborted := t.TempDir()
	if err := os.WriteFile(filepath.Join(aborted, schemaTempFileName), []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(aborted, "rows"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(aborted); !errors.Is(err, ErrNotFound) {
		t.Fatalf("open half-created db: %v, want ErrNotFound", err)
	}
	b = New(aborted)
	b.Schema("rows", wtRow{}, KB, KB)
	b.Schema("quotes", wtQuote{}, KB, KB)
	if err := b.Create(); err != nil {
		t.Fatalf("retry after aborted create with empty store dir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(aborted, schemaTempFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("schema.tmp still present after retry: %v", err)
	}
	db, err := Open(aborted)
	if err != nil {
		t.Fatalf("open recovered db: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close recovered db: %v", err)
	}

	// (b) schema.tmp with a non-empty store subdir must be rejected.
	withData := t.TempDir()
	if err := os.WriteFile(filepath.Join(withData, schemaTempFileName), []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(withData, "rows"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(withData, "rows", segmentFileName(1)), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	b = New(withData)
	b.Schema("rows", wtRow{}, KB, KB)
	if err := b.Create(); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("non-empty store dir with schema.tmp: %v, want ErrAlreadyExists", err)
	}

	// (c) schema.tmp with an unregistered subdir must be rejected.
	unregistered := t.TempDir()
	if err := os.WriteFile(filepath.Join(unregistered, schemaTempFileName), []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(unregistered, "other"), 0o755); err != nil {
		t.Fatal(err)
	}
	b = New(unregistered)
	b.Schema("rows", wtRow{}, KB, KB)
	if err := b.Create(); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("unregistered subdir with schema.tmp: %v, want ErrAlreadyExists", err)
	}

	// (d) Empty registered subdir without schema.tmp must be rejected.
	noTemp := t.TempDir()
	if err := os.Mkdir(filepath.Join(noTemp, "rows"), 0o755); err != nil {
		t.Fatal(err)
	}
	b = New(noTemp)
	b.Schema("rows", wtRow{}, KB, KB)
	if err := b.Create(); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("empty subdir without schema.tmp: %v, want ErrAlreadyExists", err)
	}

	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	b = New(file)
	b.Schema("rows", wtRow{}, KB, KB)
	if err := b.Create(); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("file target: %v", err)
	}
}

func TestBuilderInvalidSchemas(t *testing.T) {
	cases := map[string]func(b *Builder){
		"no stores":       func(*Builder) {},
		"bad name":        func(b *Builder) { b.Schema("Trades", wtRow{}, KB, KB) },
		"slash name":      func(b *Builder) { b.Schema("a/b", wtRow{}, KB, KB) },
		"empty name":      func(b *Builder) { b.Schema("", wtRow{}, KB, KB) },
		"dash name":       func(b *Builder) { b.Schema("-bad", wtRow{}, KB, KB) },
		"reserved name":   func(b *Builder) { b.Schema("com1", wtRow{}, KB, KB) },
		"duplicate":       func(b *Builder) { b.Schema("rows", wtRow{}, KB, KB); b.Schema("rows", wtRow{}, KB, KB) },
		"pointer model":   func(b *Builder) { b.Schema("rows", &wtRow{}, KB, KB) },
		"nil model":       func(b *Builder) { b.Schema("rows", nil, KB, KB) },
		"batch below row": func(b *Builder) { b.Schema("rows", wtRow{}, wtRowBytes-1, KB) },
		"batch above max": func(b *Builder) { b.Schema("rows", wtRow{}, maxBatchSize+1, GB) },
		"segment below":   func(b *Builder) { b.Schema("rows", wtRow{}, 2*KB, KB) },
		"segment above":   func(b *Builder) { b.Schema("rows", wtRow{}, KB, maxSegmentSize+1) },
		"one bad of three": func(b *Builder) {
			b.Schema("a", wtRow{}, KB, KB)
			b.Schema("b", 3, KB, KB)
			b.Schema("c", wtRow{}, 0, KB)
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			b := New(dir)
			setup(b)
			if err := b.Create(); !errors.Is(err, ErrInvalidSchema) {
				t.Fatalf("err = %v, want ErrInvalidSchema", err)
			}
			if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid schema touched the filesystem: %v", err)
			}
		})
	}
	var nilBuilder *Builder
	if err := nilBuilder.Create(); !errors.Is(err, ErrInvalidSchema) {
		t.Fatalf("nil builder: %v", err)
	}
}

func TestOpenErrors(t *testing.T) {
	if _, err := Open(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing dir: %v", err)
	}
	if _, err := Open(t.TempDir()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing schema: %v", err)
	}
	dir := createTestDB(t, 16, 4*KB)
	path := filepath.Join(dir, schemaFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 0x01
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("corrupt schema: %v", err)
	}
	dir2 := createTestDB(t, 16, 4*KB)
	if err := os.Remove(filepath.Join(dir2, "quotes")); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir2); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("missing store directory: %v", err)
	}
}

func TestWriterBatchingAndTailFlush(t *testing.T) {
	const maxRows = 16
	dir := createTestDB(t, maxRows, 64*KB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	segFile := segmentPath(filepath.Join(dir, "rows"), 1)
	size := func() int64 {
		fi, err := os.Stat(segFile)
		if err != nil {
			t.Fatalf("stat: %v", err)
		}
		return fi.Size()
	}
	for i := 0; i < maxRows-1; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if size() != 0 {
		t.Fatal("partial batch written before it was full")
	}
	if err := w.Write(wtTime(maxRows-1), wtRow{Seq: maxRows - 1}); err != nil {
		t.Fatalf("write: %v", err)
	}
	full := size()
	if full == 0 {
		t.Fatal("full batch not written automatically")
	}
	for i := maxRows; i < maxRows+5; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if size() <= full {
		t.Fatal("flush did not write the partial batch")
	}
	for i := maxRows + 5; i < maxRows+8; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	ts, rows := readStoreFrames[wtRow](t, filepath.Join(dir, "rows"), tbl.layout)
	if len(rows) != maxRows+8 {
		t.Fatalf("stored %d rows, want %d", len(rows), maxRows+8)
	}
	for i := range rows {
		if rows[i].Seq != int64(i) || ts[i] != wtTime(i).UnixNano() {
			t.Fatalf("row %d = %+v at %d", i, rows[i], ts[i])
		}
	}
	if err := w.Write(wtTime(1000), wtRow{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("write after close: %v", err)
	}
	if err := w.Write(time.Time{}, wtRow{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed state must be reported before timestamp validation: %v", err)
	}
	if err := w.Flush(); !errors.Is(err, ErrClosed) {
		t.Fatalf("flush after close: %v", err)
	}
	if err := w.DeleteBefore(wtTime(1000)); !errors.Is(err, ErrClosed) {
		t.Fatalf("delete after close: %v", err)
	}
}

func TestWriterDBCloseFlushesTail(t *testing.T) {
	dir := createTestDB(t, 64, 64*KB)
	db, tbl := openRows(t, dir)
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for i := 0; i < 10; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db close: %v", err)
	}
	if err := w.Write(wtTime(20), wtRow{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("write after db close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("writer close after db close: %v", err)
	}
	_, rows := readStoreFrames[wtRow](t, filepath.Join(dir, "rows"), tbl.layout)
	if len(rows) != 10 {
		t.Fatalf("stored %d rows, want 10", len(rows))
	}
	if _, err := tbl.Writer(); !errors.Is(err, ErrClosed) {
		t.Fatalf("writer on closed db: %v", err)
	}
}

func TestWriterOutOfOrderAndReopen(t *testing.T) {
	dir := createTestDB(t, 4, 64*KB)
	db, tbl := openRows(t, dir)
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	if err := w.Write(wtTime(10), wtRow{Seq: 10}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.Write(wtTime(5), wtRow{Seq: 5}); !errors.Is(err, ErrTimestampOutOfOrder) {
		t.Fatalf("out of order: %v", err)
	}
	if err := w.Write(wtTime(10), wtRow{Seq: 11}); err != nil {
		t.Fatalf("equal timestamp: %v", err)
	}
	if err := w.Write(time.Time{}, wtRow{}); !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("zero timestamp: %v", err)
	}
	if err := w.Write(time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC), wtRow{}); !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("out of range timestamp: %v", err)
	}
	if err := w.DeleteBefore(time.Time{}); !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("zero delete bound: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	_, rows := readStoreFrames[wtRow](t, filepath.Join(dir, "rows"), tbl.layout)
	if len(rows) != 2 || rows[0].Seq != 10 || rows[1].Seq != 11 {
		t.Fatalf("rows = %+v", rows)
	}
	w2, err := tbl.Writer()
	if err != nil {
		t.Fatalf("reopen writer: %v", err)
	}
	if err := w2.Write(wtTime(9), wtRow{}); !errors.Is(err, ErrTimestampOutOfOrder) {
		t.Fatalf("recovered floor not enforced: %v", err)
	}
	if err := w2.Write(wtTime(12), wtRow{Seq: 12}); err != nil {
		t.Fatalf("write after reopen: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db close: %v", err)
	}
}

func TestWriterAlreadyOpen(t *testing.T) {
	dir := createTestDB(t, 16, 64*KB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	if _, err := tbl.Writer(); !errors.Is(err, ErrWriterAlreadyOpen) {
		t.Fatalf("second writer same db: %v", err)
	}
	db2, tbl2 := openRows(t, dir)
	defer func() { _ = db2.Close() }()
	if _, err := tbl2.Writer(); !errors.Is(err, ErrWriterAlreadyOpen) {
		t.Fatalf("second writer other db: %v", err)
	}
	quotes, err := Store[wtQuote](db, "quotes")
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	qw, err := quotes.Writer()
	if err != nil {
		t.Fatalf("writer on another store: %v", err)
	}
	if err := qw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	w2, err := tbl2.Writer()
	if err != nil {
		t.Fatalf("writer after release: %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestWriterRotation(t *testing.T) {
	const maxRows = 8
	segSize := uint64(maxRows * wtRowBytes)
	dir := createTestDB(t, maxRows, segSize)
	db, tbl := openRows(t, dir)
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	const total = 200
	for i := 0; i < total; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i), Price: float64(i) * 1.5}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	storeDir := filepath.Join(dir, "rows")
	segs, err := listSegments(storeDir)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(segs) < 3 {
		t.Fatalf("expected rotation into several segments, got %v", segs)
	}
	for _, id := range segs {
		fi, err := os.Stat(segmentPath(storeDir, id))
		if err != nil {
			t.Fatal(err)
		}
		frames := countFrames(t, segmentPath(storeDir, id))
		if uint64(fi.Size()) > segSize && frames != 1 {
			t.Fatalf("segment %d has %d bytes in %d frames, exceeding %d", id, fi.Size(), frames, segSize)
		}
	}
	ts, rows := readStoreFrames[wtRow](t, storeDir, tbl.layout)
	if len(rows) != total {
		t.Fatalf("stored %d rows, want %d", len(rows), total)
	}
	for i := range rows {
		if rows[i].Seq != int64(i) || ts[i] != wtTime(i).UnixNano() {
			t.Fatalf("row %d mismatch", i)
		}
	}
}

func TestWriterDeleteBefore(t *testing.T) {
	const maxRows = 4
	dir := createTestDB(t, maxRows, uint64(maxRows*wtRowBytes))
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for i := 0; i < 40; i++ {
		if err := w.Write(wtTime(i), wtRow{Seq: int64(i)}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	storeDir := filepath.Join(dir, "rows")
	before, _ := listSegments(storeDir)
	if err := w.DeleteBefore(wtTime(20)); err != nil {
		t.Fatalf("delete: %v", err)
	}
	after, err := listSegments(storeDir)
	if err != nil {
		t.Fatalf("list after delete: %v", err)
	}
	if len(after) >= len(before) || after[len(after)-1] != before[len(before)-1] {
		t.Fatalf("segments before %v after %v", before, after)
	}
	ts, _ := readStoreFrames[wtRow](t, storeDir, tbl.layout)
	if ts[0] > wtTime(20).UnixNano() || ts[0] < wtTime(16).UnixNano() {
		t.Fatalf("first retained timestamp %d outside expected window", ts[0])
	}
	if err := w.DeleteBefore(wtTime(1_000_000)); err != nil {
		t.Fatalf("delete all: %v", err)
	}
	final, _ := listSegments(storeDir)
	if len(final) != 1 || final[0] != after[len(after)-1] {
		t.Fatalf("active segment must survive: %v", final)
	}
	if err := w.Write(wtTime(41), wtRow{Seq: 41}); err != nil {
		t.Fatalf("write after delete: %v", err)
	}
}

func TestWriterConcurrentWrites(t *testing.T) {
	const goroutines, perG = 8, 500
	dir := createTestDB(t, 32, 4*KB)
	db, tbl := openRows(t, dir)
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				if err := w.Write(wtBase, wtRow{Seq: int64(g*perG + i), Side: uint8(g)}); err != nil {
					t.Errorf("write: %v", err)
					return
				}
				if i%97 == 0 {
					if err := w.Flush(); err != nil {
						t.Errorf("flush: %v", err)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	_, rows := readStoreFrames[wtRow](t, filepath.Join(dir, "rows"), tbl.layout)
	if len(rows) != goroutines*perG {
		t.Fatalf("stored %d rows, want %d", len(rows), goroutines*perG)
	}
	last := make([]int64, goroutines)
	for g := range last {
		last[g] = -1
	}
	for _, r := range rows {
		if r.Seq <= last[r.Side] {
			t.Fatalf("goroutine %d order violated", r.Side)
		}
		last[r.Side] = r.Seq
	}
}

func TestWriterConcurrentClose(t *testing.T) {
	for round := 0; round < 5; round++ {
		dir := createTestDB(t, 16, 4*KB)
		db, tbl := openRows(t, dir)
		w, err := tbl.Writer()
		if err != nil {
			t.Fatalf("writer: %v", err)
		}
		var accepted atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				<-start
				for i := 0; ; i++ {
					var err error
					switch i % 50 {
					case 7:
						err = w.Flush()
					case 23:
						err = w.DeleteBefore(wtBase)
					default:
						err = w.Write(wtBase, wtRow{Seq: int64(i), Side: uint8(g)})
						if err == nil {
							accepted.Add(1)
						}
					}
					if errors.Is(err, ErrClosed) {
						return
					}
					if err != nil {
						t.Errorf("unexpected error: %v", err)
						return
					}
				}
			}(g)
		}
		close(start)
		time.Sleep(5 * time.Millisecond)
		var cwg sync.WaitGroup
		for k := 0; k < 3; k++ {
			cwg.Add(2)
			go func() { defer cwg.Done(); _ = w.Close() }()
			go func() { defer cwg.Done(); _ = db.Close() }()
		}
		cwg.Wait()
		wg.Wait()
		_, rows := readStoreFrames[wtRow](t, filepath.Join(dir, "rows"), tbl.layout)
		if int64(len(rows)) != accepted.Load() {
			t.Fatalf("round %d: stored %d rows, accepted %d", round, len(rows), accepted.Load())
		}
	}
}

func TestWriterWriteZeroAllocs(t *testing.T) {
	dir := createTestDB(t, 1<<16, 64*MB)
	db, tbl := openRows(t, dir)
	defer func() { _ = db.Close() }()
	w, err := tbl.Writer()
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	i := 0
	row := wtRow{Price: 1.25, Qty: 3, Side: 1}
	write := func() {
		row.Seq = int64(i)
		if err := w.Write(wtTime(i), row); err != nil {
			t.Fatalf("write: %v", err)
		}
		i++
	}
	for k := 0; k < 100; k++ {
		write()
	}
	if allocs := testing.AllocsPerRun(1000, write); allocs != 0 {
		t.Fatalf("Write allocates %.2f times per call, want 0", allocs)
	}
}

func TestStoresRegistrationOrder(t *testing.T) {
	// Registration order is preserved rather than sorted.
	dir := filepath.Join(t.TempDir(), "db")
	b := New(dir)
	names := []string{"zeta", "alpha", "mid"}
	for _, n := range names {
		b.Schema(n, wtRow{}, KB, KB)
	}
	if err := b.Create(); err != nil {
		t.Fatalf("create: %v", err)
	}
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	got := db.Stores()
	if !reflect.DeepEqual(got, names) || sort.StringsAreSorted(got) {
		t.Fatalf("stores = %v", got)
	}
	if fmt.Sprint(got) != "[zeta alpha mid]" {
		t.Fatalf("stores = %v", got)
	}
}

func TestWriterClosedMaxTsBoundedAndCompacted(t *testing.T) {
	w := &Writer[wtRow]{closedMaxTs: make(map[uint64]int64)}
	total := maxClosedMaxTsCache + 1500
	for id := 1; id <= total; id++ {
		w.recordClosedMaxTs(uint64(id), int64(id)*10)
		if len(w.closedMaxTs) > maxClosedMaxTsCache {
			t.Fatalf("closedMaxTs grew to %d, limit %d", len(w.closedMaxTs), maxClosedMaxTsCache)
		}
	}
	if got := w.closedMaxTs[uint64(total)]; got != int64(total)*10 {
		t.Fatalf("latest cached maxTs = %d, want %d", got, int64(total)*10)
	}
	prev := len(w.closedMaxTs)
	for id := range w.closedMaxTs {
		if id < uint64(total)-4 {
			delete(w.closedMaxTs, id)
		}
	}
	w.compactClosedMaxTs(prev)
	if len(w.closedMaxTs) != 5 {
		t.Fatalf("compacted closedMaxTs len = %d, want 5", len(w.closedMaxTs))
	}
}
