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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// testStore returns a store handle for synthetic frames: up to maxRows rows
// per frame and a row width large enough for arbitrary synthetic payloads.
func testStore(dir string, maxRows int) *storeHandle {
	return &storeHandle{
		schema:       storeSchema{name: "synthetic", codec: codecFlate},
		dir:          dir,
		wireRowBytes: 1 << 20,
		maxBatchRows: maxRows,
	}
}

// synthFrame builds a frame with an arbitrary payload and a valid checksum.
func synthFrame(rows uint32, minTs, maxTs int64, payload []byte) []byte {
	b := make([]byte, frameHeaderSize+len(payload))
	putFrameHeader(b, frameHeader{size: uint32(len(payload)), rows: rows, minTs: minTs, maxTs: maxTs})
	copy(b[frameHeaderSize:], payload)
	binary.LittleEndian.PutUint32(b[24:28], frameChecksum(b[:frameHeaderSize], b[frameHeaderSize:]))
	return b
}

func payloadOf(n int, seed byte) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = seed + byte(i*7)
	}
	return p
}

func writeSegment(t *testing.T, dir string, id uint64, data ...[]byte) {
	t.Helper()
	var all []byte
	for _, d := range data {
		all = append(all, d...)
	}
	if err := os.WriteFile(segmentPath(dir, id), all, 0o644); err != nil {
		t.Fatalf("write segment: %v", err)
	}
}

func TestSegmentNames(t *testing.T) {
	cases := map[uint64]string{
		1:              "00000000000000000001.dat",
		10:             "00000000000000000010.dat",
		math.MaxUint64: "18446744073709551615.dat",
	}
	for id, name := range cases {
		if got := segmentFileName(id); got != name {
			t.Fatalf("segmentFileName(%d) = %q, want %q", id, got, name)
		}
		if got, ok := parseSegmentName(name); !ok || got != id {
			t.Fatalf("parseSegmentName(%q) = %d, %v", name, got, ok)
		}
	}
	for _, bad := range []string{
		"00000000000000000000.dat", "1.dat", "0000000000000000001.dat", "000000000000000000001.dat",
		"0000000000000000000a.dat", "99999999999999999999.dat", "00000000000000000001.DAT",
		"00000000000000000001.tmp", "+0000000000000000001.dat", "",
	} {
		if _, ok := parseSegmentName(bad); ok {
			t.Fatalf("parseSegmentName(%q) accepted", bad)
		}
	}
}

func TestListSegments(t *testing.T) {
	dir := t.TempDir()
	if segs, err := listSegments(dir); err != nil || len(segs) != 0 {
		t.Fatalf("empty dir: %v, %v", segs, err)
	}
	if err := os.WriteFile(filepath.Join(dir, lockFileName), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint64{5, 6, 7} {
		writeSegment(t, dir, id)
	}
	segs, err := listSegments(dir)
	if err != nil || fmt.Sprint(segs) != "[5 6 7]" {
		t.Fatalf("segments = %v, %v", segs, err)
	}

	gap := t.TempDir()
	for _, id := range []uint64{1, 2, 4} {
		writeSegment(t, gap, id)
	}
	if _, err := listSegments(gap); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("gap: err = %v", err)
	}

	for name, setup := range map[string]func(string) error{
		"unknown file": func(d string) error { return os.WriteFile(filepath.Join(d, ".DS_Store"), nil, 0o644) },
		"zero id":      func(d string) error { return os.WriteFile(filepath.Join(d, "00000000000000000000.dat"), nil, 0o644) },
		"short name":   func(d string) error { return os.WriteFile(filepath.Join(d, "1.dat"), nil, 0o644) },
		"copy":         func(d string) error { return os.WriteFile(filepath.Join(d, segmentFileName(9)+".bak"), nil, 0o644) },
		"directory":    func(d string) error { return os.Mkdir(filepath.Join(d, "lost+found"), 0o755) },
	} {
		d := t.TempDir()
		writeSegment(t, d, 1)
		if err := setup(d); err != nil {
			t.Fatal(err)
		}
		if segs, err := listSegments(d); err != nil || fmt.Sprint(segs) != "[1]" {
			t.Fatalf("%s: segments = %v, %v; what is not ours must not matter", name, segs, err)
		}
	}
	d := t.TempDir()
	if err := os.Mkdir(filepath.Join(d, segmentFileName(1)), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := listSegments(d); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("a directory in the place of a segment: %v", err)
	}
}

func TestRecoverEmptyStore(t *testing.T) {
	dir := t.TempDir()
	st, err := recoverStoreTail(testStore(dir, 100), syncDir)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	defer func() { _ = st.file.Close() }()
	if st.activeSegID != 1 || st.firstSegID != 1 || st.activeSegBytes != 0 || st.hasLastTs {
		t.Fatalf("unexpected state %+v", st)
	}
	if _, err := os.Stat(segmentPath(dir, 1)); err != nil {
		t.Fatalf("segment 1 not created: %v", err)
	}
}

func TestRecoverTornTails(t *testing.T) {
	a := synthFrame(3, 100, 120, payloadOf(50, 1))
	b := synthFrame(2, 120, 150, payloadOf(70_000, 2)) // Spans multiple verify chunks.
	c := synthFrame(1, 160, 160, payloadOf(10, 3))
	valid := int64(len(a) + len(b) + len(c))

	flipped := append([]byte(nil), c...)
	flipped[frameHeaderSize+4] ^= 0x01
	pastEOF := synthFrame(1, 170, 170, payloadOf(40, 4))[:frameHeaderSize+10]
	tooMany := synthFrame(101, 170, 170, payloadOf(10, 5))
	backwards := synthFrame(1, 159, 170, payloadOf(10, 6))
	inverted := synthFrame(1, 180, 170, payloadOf(10, 7))

	tests := []struct {
		name      string
		tail      []byte
		wantSize  int64
		wantLast  int64
		replacesC bool
	}{
		{name: "clean", tail: nil, wantSize: valid, wantLast: 160},
		{name: "partial header", tail: c[:10], wantSize: valid, wantLast: 160},
		{name: "size past eof", tail: pastEOF, wantSize: valid, wantLast: 160},
		{name: "zero filled", tail: make([]byte, 4096), wantSize: valid, wantLast: 160},
		{name: "rows above maximum", tail: tooMany, wantSize: valid, wantLast: 160},
		{name: "timestamp regression", tail: backwards, wantSize: valid, wantLast: 160},
		{name: "inverted header", tail: inverted, wantSize: valid, wantLast: 160},
		{name: "payload bit flip", tail: flipped, wantSize: int64(len(a) + len(b)), wantLast: 150, replacesC: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			frames := [][]byte{a, b}
			if !tc.replacesC {
				frames = append(frames, c)
			}
			writeSegment(t, dir, 1, append(frames, tc.tail)...)
			st, err := recoverStoreTail(testStore(dir, 100), syncDir)
			if err != nil {
				t.Fatalf("recover: %v", err)
			}
			defer func() { _ = st.file.Close() }()
			if st.activeSegBytes != tc.wantSize || !st.hasLastTs || st.lastTs != tc.wantLast {
				t.Fatalf("state = %+v, want size %d last %d", st, tc.wantSize, tc.wantLast)
			}
			fi, err := os.Stat(segmentPath(dir, 1))
			if err != nil || fi.Size() != tc.wantSize {
				t.Fatalf("file size = %v (%v), want %d", fi.Size(), err, tc.wantSize)
			}
			if pos, err := st.file.Seek(0, io.SeekCurrent); err != nil || pos != tc.wantSize {
				t.Fatalf("file position = %d (%v), want %d", pos, err, tc.wantSize)
			}
		})
	}
}

// Damage with data after it is not a torn tail: nothing may be cut off.
func TestRecoverKeepsDataAfterDamage(t *testing.T) {
	a := synthFrame(3, 100, 120, payloadOf(50, 1))
	b := synthFrame(2, 120, 150, payloadOf(70_000, 2))
	c := synthFrame(1, 160, 160, payloadOf(10, 3))
	whole := slices.Concat(a, b, c)
	for name, at := range map[string]int{
		"size of the first frame":    0,
		"rows of the first frame":    7,
		"time of the first frame":    15,
		"payload of the first frame": frameHeaderSize + 10,
		"size of the second frame":   len(a) + 2,
		"payload of the second":      len(a) + frameHeaderSize + 69_000,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			damaged := slices.Clone(whole)
			damaged[at] ^= 0x40
			writeSegment(t, dir, 1, damaged)
			if st, err := recoverStoreTail(testStore(dir, 100), syncDir); !errors.Is(err, ErrCorruptDatabase) {
				t.Fatalf("recover = %+v, %v; want ErrCorruptDatabase", st, err)
			}
			if got, err := os.ReadFile(segmentPath(dir, 1)); err != nil || !bytes.Equal(got, damaged) {
				t.Fatalf("the file has been changed: %d bytes of %d, %v", len(got), len(damaged), err)
			}
		})
	}
}

func TestRecoverLastTsAcrossSegmentBoundary(t *testing.T) {
	dir := t.TempDir()
	writeSegment(t, dir, 7, synthFrame(1, 10, 20, payloadOf(5, 1)), synthFrame(2, 25, 40, payloadOf(5, 2)))
	torn := synthFrame(1, 50, 60, payloadOf(30, 3))
	writeSegment(t, dir, 8, torn[:frameHeaderSize+5])
	st, err := recoverStoreTail(testStore(dir, 10), syncDir)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	defer func() { _ = st.file.Close() }()
	if st.firstSegID != 7 || st.activeSegID != 8 || st.activeSegBytes != 0 || !st.hasLastTs || st.lastTs != 40 {
		t.Fatalf("unexpected state %+v", st)
	}

	empty := t.TempDir()
	writeSegment(t, empty, 1, synthFrame(1, 5, 9, payloadOf(5, 1)))
	writeSegment(t, empty, 2)
	st2, err := recoverStoreTail(testStore(empty, 10), syncDir)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	defer func() { _ = st2.file.Close() }()
	if st2.activeSegID != 2 || !st2.hasLastTs || st2.lastTs != 9 {
		t.Fatalf("unexpected state %+v", st2)
	}
}

func TestScanSegmentMaxTsRejectsDamage(t *testing.T) {
	dir := t.TempDir()
	good := synthFrame(1, 5, 9, payloadOf(5, 1))
	writeSegment(t, dir, 1, good, good[:10])
	if _, err := scanSegmentMaxTs(testStore(dir, 100), 1); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("err = %v, want ErrCorruptDatabase", err)
	}
}

// fakeSegments returns a header reader over in-memory first-frame headers.
func fakeSegments(minTs []int64, calls *int) func(uint64) (frameHeader, bool, error) {
	return func(id uint64) (frameHeader, bool, error) {
		*calls++
		i := int(id) - 1
		if i < 0 || i >= len(minTs) {
			return frameHeader{}, false, os.ErrNotExist
		}
		if minTs[i] == math.MinInt64 {
			return frameHeader{}, true, nil
		}
		return frameHeader{size: 1, rows: 1, minTs: minTs[i], maxTs: minTs[i]}, false, nil
	}
}

func ids(n int) []uint64 {
	out := make([]uint64, n)
	for i := range out {
		out[i] = uint64(i + 1)
	}
	return out
}

// referenceStart is the linear-scan definition of the starting segment.
func referenceStart(minTs []int64, fromNs, toNs int64) (uint64, bool) {
	if minTs[0] > toNs {
		return 0, true
	}
	start := 0
	for i := range minTs {
		if minTs[i] < fromNs {
			start = i
		}
	}
	return uint64(start + 1), false
}

func TestLocateStartSegment(t *testing.T) {
	for _, s := range []int{1, 2, 3, 17, 1000} {
		minTs := make([]int64, s)
		for i := range minTs {
			minTs[i] = int64(i) * 10
		}
		maxCalls := 3 + bits.Len(uint(s))
		for from := int64(-15); from <= int64(s)*10+15; from += 3 {
			for _, to := range []int64{from, from + 25, math.MaxInt64, -20} {
				if to < from {
					continue
				}
				calls := 0
				got, empty, err := locateStartSegmentWith(ids(s), from, to, fakeSegments(minTs, &calls))
				if err != nil {
					t.Fatalf("locate: %v", err)
				}
				want, wantEmpty := referenceStart(minTs, from, to)
				if got != want || empty != wantEmpty {
					t.Fatalf("S=%d [%d,%d]: got (%d,%v), want (%d,%v)", s, from, to, got, empty, want, wantEmpty)
				}
				if calls > maxCalls {
					t.Fatalf("S=%d: %d header reads exceed O(log S) bound %d", s, calls, maxCalls)
				}
			}
		}
	}
}

func TestLocateStartSegmentEdges(t *testing.T) {
	calls := 0
	dup := []int64{1, 5, 5, 5, 9}
	if got, empty, _ := locateStartSegmentWith(ids(5), 5, 5, fakeSegments(dup, &calls)); got != 1 || empty {
		t.Fatalf("duplicates: got %d %v, want segment 1", got, empty)
	}
	allDup := []int64{5, 5, 5}
	if got, _, _ := locateStartSegmentWith(ids(3), 5, 5, fakeSegments(allDup, &calls)); got != 1 {
		t.Fatalf("all duplicates: got %d, want 1", got)
	}
	if _, empty, _ := locateStartSegmentWith(ids(3), math.MinInt64, 4, fakeSegments(allDup, &calls)); !empty {
		t.Fatal("toNs below first segment must be empty")
	}
	if got, empty, _ := locateStartSegmentWith(ids(3), 100, math.MaxInt64, fakeSegments([]int64{1, 2, 3}, &calls)); got != 3 || empty {
		t.Fatalf("fromNs past last segment: got %d %v, want 3", got, empty)
	}
	withActive := []int64{1, 2, math.MinInt64}
	if got, _, _ := locateStartSegmentWith(ids(3), 100, math.MaxInt64, fakeSegments(withActive, &calls)); got != 2 {
		t.Fatalf("trailing empty active segment: got %d, want 2", got)
	}
	if _, empty, _ := locateStartSegmentWith(ids(1), 0, 1, fakeSegments([]int64{math.MinInt64}, &calls)); !empty {
		t.Fatal("only empty active segment must be empty")
	}
	if _, empty, _ := locateStartSegmentWith(nil, 0, 1, fakeSegments(nil, &calls)); !empty {
		t.Fatal("no segments must be empty")
	}
	if _, _, err := locateStartSegmentWith(ids(3), 2, 9, fakeSegments([]int64{1, math.MinInt64, 3}, &calls)); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("empty closed segment: err = %v", err)
	}
}

func TestLocateStartSegmentOnDisk(t *testing.T) {
	dir := t.TempDir()
	writeSegment(t, dir, 3, synthFrame(1, 10, 19, payloadOf(4, 1)))
	writeSegment(t, dir, 4, synthFrame(1, 20, 29, payloadOf(4, 2)))
	writeSegment(t, dir, 5, synthFrame(1, 30, 39, payloadOf(4, 3)))
	writeSegment(t, dir, 6)
	segs, err := listSegments(dir)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	got, empty, err := locateStartSegment(testStore(dir, 100), segs, 25, 35)
	if err != nil || empty || got != 4 {
		t.Fatalf("got %d %v %v, want 4", got, empty, err)
	}
	if _, empty, err := locateStartSegment(testStore(dir, 100), segs, 0, 9); err != nil || !empty {
		t.Fatalf("expected empty window, got %v %v", empty, err)
	}
}

func TestPruneSegmentsBefore(t *testing.T) {
	setup := func(t *testing.T) string {
		dir := t.TempDir()
		for id := uint64(1); id <= 5; id++ {
			base := int64(id) * 100
			writeSegment(t, dir, id,
				synthFrame(1, base, base+10, payloadOf(8, byte(id))),
				synthFrame(1, base+20, base+50, payloadOf(8, byte(id))))
		}
		return dir
	}
	t.Run("never deletes active", func(t *testing.T) {
		dir := setup(t)
		if err := pruneSegmentsBefore(testStore(dir, 100), 5, math.MaxInt64); err != nil {
			t.Fatalf("prune: %v", err)
		}
		segs, err := listSegments(dir)
		if err != nil || fmt.Sprint(segs) != "[5]" {
			t.Fatalf("segments = %v, %v", segs, err)
		}
	})
	t.Run("stops at first retained", func(t *testing.T) {
		dir := setup(t)
		// Segment 3 holds 300..350; before=320 retains it and everything after.
		if err := pruneSegmentsBefore(testStore(dir, 100), 5, 320); err != nil {
			t.Fatalf("prune: %v", err)
		}
		segs, err := listSegments(dir)
		if err != nil || fmt.Sprint(segs) != "[3 4 5]" {
			t.Fatalf("segments = %v, %v", segs, err)
		}
	})
	t.Run("boundary is exclusive", func(t *testing.T) {
		dir := setup(t)
		if err := pruneSegmentsBefore(testStore(dir, 100), 5, 150); err != nil {
			t.Fatalf("prune: %v", err)
		}
		if segs, _ := listSegments(dir); fmt.Sprint(segs) != "[1 2 3 4 5]" {
			t.Fatalf("segment with maxTs == before deleted: %v", segs)
		}
		if err := pruneSegmentsBefore(testStore(dir, 100), 5, 151); err != nil {
			t.Fatalf("prune: %v", err)
		}
		if segs, _ := listSegments(dir); fmt.Sprint(segs) != "[2 3 4 5]" {
			t.Fatalf("segments = %v", segs)
		}
	})
	t.Run("deletes while reader holds handle", func(t *testing.T) {
		dir := setup(t)
		f, err := openSegmentFile(segmentPath(dir, 1), os.O_RDONLY, 0)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = f.Close() }()
		if err := pruneSegmentsBefore(testStore(dir, 100), 5, 1000); err != nil {
			t.Fatalf("prune with open reader handle: %v", err)
		}
		var hdr [frameHeaderSize]byte
		if _, err := f.ReadAt(hdr[:], 0); err != nil {
			t.Fatalf("open handle unusable after delete: %v", err)
		}
	})
}
