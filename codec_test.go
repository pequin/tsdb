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
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"testing"
	"unsafe"

	"github.com/pequin/dnum"
)

type codecRow struct {
	I int64
	U uint64
	F float64
	G float32
	B uint8
	A [20]float64
	W [320]float32
	C [16]uint8
	D dnum.Decimal
	E [3]dnum.Decimal
	O bool
	P [2]bool
}

type codecSmall struct {
	Price float64
	Qty   float32
	Side  uint8
	Seq   int64
}

func codecLayoutFor[T any](t testing.TB, maxRows int) *structLayout {
	t.Helper()
	l, err := compileLayout(reflect.TypeFor[T]())
	if err != nil {
		t.Fatalf("compileLayout: %v", err)
	}
	l.maxBatchRows = maxRows
	return l
}

var edgeF64 = []float64{0, math.Copysign(0, -1), math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, math.Inf(1), math.Inf(-1), math.NaN(), math.Float64frombits(0x7FF0000000000001), math.MaxFloat64, 1.5}
var edgeF32 = []float32{0, float32(math.Copysign(0, -1)), math.SmallestNonzeroFloat32, float32(math.Inf(1)), float32(math.Inf(-1)), float32(math.NaN()), math.Float32frombits(0x7F800001), math.MaxFloat32}
var edgeI64 = []int64{math.MinInt64, math.MaxInt64, 0, -1, 1}
var edgeDecimal = []dnum.Decimal{{}, decimalOf(math.MaxInt64, 0), decimalOf(-math.MaxInt64, 0), decimalOf(1, 18), decimalOf(-1, 18), decimalOf(math.MaxInt64, 18)}
var edgeU64 = []uint64{0, math.MaxUint64, 1, math.MaxUint64 - 1}

func decimalOf(mant int64, places int) dnum.Decimal {
	d, err := dnum.New(mant, places)
	if err != nil {
		fatalFn(err)
	}
	return d
}

func makeCodecRows(n int, seed uint64) ([]int64, []codecRow) {
	rng := rand.New(rand.NewPCG(seed, seed^0x9E3779B97F4A7C15))
	ts := make([]int64, n)
	rows := make([]codecRow, n)
	cur := int64(math.MinInt64 + 1000)
	if seed%2 == 0 {
		cur = 1_700_000_000_000_000_000
	}
	for i := range rows {
		cur += int64(rng.IntN(3)) // Includes equal consecutive timestamps.
		ts[i] = cur
		r := &rows[i]
		r.I = rng.Int64() - math.MaxInt64/2
		r.U = rng.Uint64()
		r.F = rng.NormFloat64() * 1e6
		r.G = float32(rng.NormFloat64())
		r.B = uint8(rng.UintN(256))
		for k := range r.A {
			r.A[k] = 100 + float64(k) + rng.Float64()
		}
		for k := range r.W {
			r.W[k] = float32(k) * rng.Float32()
		}
		for k := range r.C {
			r.C[k] = uint8(rng.UintN(256))
		}
		r.D = decimalOf(4492510+rng.Int64N(1000), 2)
		for k := range r.E {
			r.E[k] = decimalOf(rng.Int64N(1e9), rng.IntN(9))
		}
		r.O = rng.IntN(2) == 0
		r.P[i%len(r.P)] = true
		r.D = pick(edgeDecimal, i, r.D)
		r.E[i%len(r.E)] = pick(edgeDecimal, i+3, r.E[i%len(r.E)])
		r.I = pick(edgeI64, i, r.I)
		r.U = pick(edgeU64, i, r.U)
		r.F = pick(edgeF64, i, r.F)
		r.G = pick(edgeF32, i, r.G)
		r.A[i%len(r.A)] = pick(edgeF64, i+1, r.A[i%len(r.A)])
		r.W[i%len(r.W)] = pick(edgeF32, i+2, r.W[i%len(r.W)])
	}
	return ts, rows
}

// pick returns an edge value for the first rows of a batch, def otherwise.
func pick[V any](edges []V, i int, def V) V {
	if i < len(edges) {
		return edges[i]
	}
	return def
}

func equalCodecRows(t *testing.T, got, want []codecRow) {
	t.Helper()
	for i := range want {
		g, w := &got[i], &want[i]
		ok := g.I == w.I && g.U == w.U && g.B == w.B && g.C == w.C &&
			g.D == w.D && g.E == w.E && g.O == w.O && g.P == w.P &&
			math.Float64bits(g.F) == math.Float64bits(w.F) &&
			math.Float32bits(g.G) == math.Float32bits(w.G)
		for k := range w.A {
			ok = ok && math.Float64bits(g.A[k]) == math.Float64bits(w.A[k])
		}
		for k := range w.W {
			ok = ok && math.Float32bits(g.W[k]) == math.Float32bits(w.W[k])
		}
		if !ok {
			t.Fatalf("row %d mismatch", i)
		}
	}
}

func encodeFrame(t testing.TB, l *structLayout, codec uint8, ts []int64, base unsafe.Pointer, n int) []byte {
	t.Helper()
	enc, err := newBatchEncoder(l, codec)
	if err != nil {
		t.Fatalf("newBatchEncoder: %v", err)
	}
	frame, err := enc.encode(ts, base, n)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return append([]byte(nil), frame...)
}

func decodeCodecFrame(l *structLayout, codec uint8, frame []byte, n int) ([]int64, []codecRow, error) {
	dec, err := newBatchDecoder(l, codec)
	if err != nil {
		return nil, nil, err
	}
	var hdr [frameHeaderSize]byte
	copy(hdr[:], frame)
	ts := make([]int64, n)
	rows := make([]codecRow, n)
	_, err = dec.decode(&hdr, frame[frameHeaderSize:], ts, unsafe.Pointer(&rows[0]))
	return ts, rows, err
}

func TestCodecRoundTrip(t *testing.T) {
	for _, codec := range []uint8{codecFlate, codecNone} {
		for _, n := range []int{1, 7, 4096} {
			l := codecLayoutFor[codecRow](t, 4096)
			ts, rows := makeCodecRows(n, uint64(n)+uint64(codec))
			frame := encodeFrame(t, l, codec, ts, unsafe.Pointer(&rows[0]), n)
			h := parseFrameHeader([frameHeaderSize]byte(frame[:frameHeaderSize]))
			if int(h.rows) != n || h.minTs != ts[0] || h.maxTs != ts[n-1] || int(h.size) != len(frame)-frameHeaderSize {
				t.Fatalf("codec %d n %d: bad header %+v", codec, n, h)
			}
			if codec == codecNone && uint64(h.size) != uint64(n)*l.wireRowBytes {
				t.Fatalf("codecNone size %d, want %d", h.size, uint64(n)*l.wireRowBytes)
			}
			gotTs, gotRows, err := decodeCodecFrame(l, codec, frame, n)
			if err != nil {
				t.Fatalf("codec %d n %d: decode: %v", codec, n, err)
			}
			if !reflect.DeepEqual(gotTs, ts) {
				t.Fatalf("codec %d n %d: timestamps mismatch", codec, n)
			}
			equalCodecRows(t, gotRows, rows)
		}
	}
}

func TestCodecPreconditioningLayout(t *testing.T) {
	l := codecLayoutFor[codecSmall](t, 8)
	ts := []int64{10, 10, 13}
	rows := []codecSmall{{Price: 1, Qty: 2, Side: 7, Seq: -1}, {Price: 1, Qty: 2, Side: 8, Seq: 1}, {Price: 2, Qty: 4, Side: 9, Seq: 4}}
	frame := encodeFrame(t, l, codecNone, ts, unsafe.Pointer(&rows[0]), 3)
	raw := frame[frameHeaderSize:]
	n := 3
	get8 := func(off, i int) uint64 { return splitGet8(raw[off:off+8*n], n, i) }
	if get8(0, 0) != 10 || get8(0, 1) != 0 || get8(0, 2) != 3 {
		t.Fatalf("timestamp delta column mismatch")
	}
	off := 8 * n
	if get8(off, 0) != math.Float64bits(1) || get8(off, 1) != 0 || get8(off, 2) != math.Float64bits(1)^math.Float64bits(2) {
		t.Fatalf("float64 xor column mismatch")
	}
	off += 8 * n
	if splitGet4(raw[off:off+4*n], n, 1) != 0 || splitGet4(raw[off:off+4*n], n, 0) != math.Float32bits(2) {
		t.Fatalf("float32 xor column mismatch")
	}
	off += 4 * n
	if !bytes.Equal(raw[off:off+n], []byte{7, 8, 9}) {
		t.Fatalf("uint8 column mismatch")
	}
	off += n
	if get8(off, 0) != math.MaxUint64 || get8(off, 1) != 2 || get8(off, 2) != 3 {
		t.Fatalf("int64 delta column mismatch")
	}
	if off+8*n != len(raw) {
		t.Fatalf("raw length %d, want %d", len(raw), off+8*n)
	}
}

func TestEncodeRejectsInvalidBatch(t *testing.T) {
	l := codecLayoutFor[codecSmall](t, 2)
	enc, err := newBatchEncoder(l, codecFlate)
	if err != nil {
		t.Fatalf("newBatchEncoder: %v", err)
	}
	rows := make([]codecSmall, 3)
	ts := []int64{1, 2, 3}
	if _, err := enc.encode(ts, unsafe.Pointer(&rows[0]), 3); err == nil {
		t.Fatal("expected error for batch above maxBatchRows")
	}
	if _, err := enc.encode(ts, unsafe.Pointer(&rows[0]), 0); err == nil {
		t.Fatal("expected error for empty batch")
	}
	if _, err := newBatchEncoder(l, 9); err == nil {
		t.Fatal("expected error for unknown codec")
	}
	if _, err := newBatchDecoder(l, 9); err == nil {
		t.Fatal("expected error for unknown codec")
	}
}

// resealFrame rewrites size and checksum after a deliberate payload change.
func resealFrame(hdr []byte, payload []byte) []byte {
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[24:28], frameChecksum(hdr, payload))
	return append(append([]byte(nil), hdr[:frameHeaderSize]...), payload...)
}

func deflateBytes(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	fw, err := flate.NewWriter(&buf, flate.DefaultCompression)
	if err != nil {
		t.Fatalf("flate.NewWriter: %v", err)
	}
	if _, err := fw.Write(raw); err != nil {
		t.Fatalf("deflate: %v", err)
	}
	if err := fw.Close(); err != nil {
		t.Fatalf("deflate close: %v", err)
	}
	return buf.Bytes()
}

func TestCodecCorruption(t *testing.T) {
	const n = 7
	l := codecLayoutFor[codecRow](t, 64)
	ts, rows := makeCodecRows(n, 42)
	good := encodeFrame(t, l, codecFlate, ts, unsafe.Pointer(&rows[0]), n)
	rawLen := n * int(l.wireRowBytes)

	cases := map[string]func() []byte{}
	for _, bit := range []int{0, 37, 70, 100, 150, 191} {
		cases[fmt.Sprintf("header bit %d", bit)] = func() []byte {
			b := append([]byte(nil), good...)
			b[bit/8] ^= 1 << (bit % 8)
			return b
		}
	}
	cases["crc bit"] = func() []byte {
		b := append([]byte(nil), good...)
		b[25] ^= 0x10
		return b
	}
	cases["payload bit"] = func() []byte {
		b := append([]byte(nil), good...)
		b[len(b)/2] ^= 0x04
		return b
	}
	cases["truncated deflate"] = func() []byte {
		return resealFrame(append([]byte(nil), good[:frameHeaderSize]...), good[frameHeaderSize:len(good)-3])
	}
	cases["trailing compressed bytes"] = func() []byte {
		return resealFrame(append([]byte(nil), good[:frameHeaderSize]...), append(append([]byte(nil), good[frameHeaderSize:]...), 0x00))
	}
	cases["zip bomb"] = func() []byte {
		return resealFrame(append([]byte(nil), good[:frameHeaderSize]...), deflateBytes(t, make([]byte, rawLen*64)))
	}
	cases["short inflate"] = func() []byte {
		return resealFrame(append([]byte(nil), good[:frameHeaderSize]...), deflateBytes(t, make([]byte, rawLen-1)))
	}
	cases["tampered min timestamp"] = func() []byte {
		hdr := append([]byte(nil), good[:frameHeaderSize]...)
		binary.LittleEndian.PutUint64(hdr[8:16], uint64(ts[0]-1))
		return resealFrame(hdr, good[frameHeaderSize:])
	}
	cases["non-monotonic timestamps"] = func() []byte {
		bad := append([]int64(nil), ts...)
		bad[3], bad[4] = bad[4]+5, bad[3]
		bad[n-1] = bad[3] + 10
		return encodeFrame(t, l, codecFlate, bad, unsafe.Pointer(&rows[0]), n)
	}
	cases["oversized payload"] = func() []byte {
		hdr := append([]byte(nil), good[:frameHeaderSize]...)
		return resealFrame(hdr, make([]byte, int(maxPayloadSize(uint64(rawLen), codecFlate))+1))
	}
	cases["zero rows"] = func() []byte {
		hdr := append([]byte(nil), good[:frameHeaderSize]...)
		binary.LittleEndian.PutUint32(hdr[4:8], 0)
		return resealFrame(hdr, good[frameHeaderSize:])
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			frame := build()
			if _, _, err := decodeCodecFrame(l, codecFlate, frame, 64); !errors.Is(err, ErrCorruptDatabase) {
				t.Fatalf("err = %v, want ErrCorruptDatabase", err)
			}
		})
	}
}

func TestCheckFrameHeader(t *testing.T) {
	ok := frameHeader{size: 10, rows: 2, minTs: 1, maxTs: 2}
	if err := checkFrameHeader(ok, 16, 4, codecFlate); err != nil {
		t.Fatalf("valid header: %v", err)
	}
	bad := []frameHeader{
		{size: 0, rows: 2, minTs: 1, maxTs: 2},
		{size: 10, rows: 0, minTs: 1, maxTs: 2},
		{size: 10, rows: 5, minTs: 1, maxTs: 2},
		{size: 10, rows: 2, minTs: 3, maxTs: 2},
		{size: 1 << 20, rows: 2, minTs: 1, maxTs: 2},
	}
	for _, h := range bad {
		if err := checkFrameHeader(h, 16, 4, codecFlate); !errors.Is(err, ErrCorruptDatabase) {
			t.Fatalf("header %+v: err = %v", h, err)
		}
	}
	if err := checkFrameHeader(frameHeader{size: 31, rows: 2, minTs: 1, maxTs: 1}, 16, 4, codecNone); !errors.Is(err, ErrCorruptDatabase) {
		t.Fatalf("codecNone size mismatch accepted: %v", err)
	}
}

func TestCodecFewAllocs(t *testing.T) {
	const n = 128
	l := codecLayoutFor[codecRow](t, n)
	ts, rows := makeCodecRows(n, 7)
	enc, err := newBatchEncoder(l, codecFlate)
	if err != nil {
		t.Fatalf("newBatchEncoder: %v", err)
	}
	dec, err := newBatchDecoder(l, codecFlate)
	if err != nil {
		t.Fatalf("newBatchDecoder: %v", err)
	}
	outTs := make([]int64, n)
	outRows := make([]codecRow, n)
	var hdr [frameHeaderSize]byte
	cycle := func() {
		frame, err := enc.encode(ts, unsafe.Pointer(&rows[0]), n)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		copy(hdr[:], frame)
		payload := dec.payloadBuf(uint32(len(frame) - frameHeaderSize))
		copy(payload, frame[frameHeaderSize:])
		if _, err := dec.decode(&hdr, payload, outTs, unsafe.Pointer(&outRows[0])); err != nil {
			t.Fatalf("decode: %v", err)
		}
	}
	cycle()
	// compress/flate makes small tables for the long codes of a block.
	if allocs := testing.AllocsPerRun(5, cycle); allocs > 20 {
		t.Fatalf("encode/decode cycle allocates %.1f times", allocs)
	}
	equalCodecRows(t, outRows, rows)
}

func BenchmarkEncode(b *testing.B) {
	const n = 1024
	l := codecLayoutFor[codecRow](b, n)
	ts, rows := makeCodecRows(n, 3)
	enc, err := newBatchEncoder(l, codecFlate)
	if err != nil {
		b.Fatalf("newBatchEncoder: %v", err)
	}
	if _, err := enc.encode(ts, unsafe.Pointer(&rows[0]), n); err != nil {
		b.Fatalf("warm-up encode: %v", err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(n) * int64(l.wireRowBytes))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := enc.encode(ts, unsafe.Pointer(&rows[0]), n); err != nil {
			b.Fatalf("encode: %v", err)
		}
	}
}

func BenchmarkDecode(b *testing.B) {
	const n = 1024
	l := codecLayoutFor[codecRow](b, n)
	ts, rows := makeCodecRows(n, 3)
	frame := encodeFrame(b, l, codecFlate, ts, unsafe.Pointer(&rows[0]), n)
	dec, err := newBatchDecoder(l, codecFlate)
	if err != nil {
		b.Fatalf("newBatchDecoder: %v", err)
	}
	var hdr [frameHeaderSize]byte
	copy(hdr[:], frame)
	outTs := make([]int64, n)
	outRows := make([]codecRow, n)
	if _, err := dec.decode(&hdr, frame[frameHeaderSize:], outTs, unsafe.Pointer(&outRows[0])); err != nil {
		b.Fatalf("warm-up decode: %v", err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(n) * int64(l.wireRowBytes))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := dec.decode(&hdr, frame[frameHeaderSize:], outTs, unsafe.Pointer(&outRows[0])); err != nil {
			b.Fatalf("decode: %v", err)
		}
	}
}
