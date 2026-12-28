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

//nolint:gosec // Test fixtures intentionally use audited unsafe buffers.
package tsdb

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"unsafe"

	"github.com/pequin/dnum"
)

type exactRow struct {
	Price dnum.Decimal
	Buy   bool
	Sizes [2]dnum.Decimal
}

func mustDecimal(t testing.TB, text string) dnum.Decimal {
	t.Helper()
	d, err := dnum.Parse(text)
	if err != nil {
		t.Fatalf("Parse(%q): %v", text, err)
	}
	return d
}

// TestDecimalColumn checks what is stored for a column, and that it reads back.
func TestDecimalColumn(t *testing.T) {
	for _, tc := range []struct {
		name   string
		texts  []string
		mants  []int64
		places []uint8
	}{
		{"one unit", []string{"1.5", "1.25", "-3", "0"}, []int64{150, 125, -300, 0}, []uint8{2, 2, 2, 2}},
		{"integers", []string{"10", "1200", "0"}, []int64{10, 1200, 0}, []uint8{0, 0, 0}},
		{"zeros", []string{"0", "0"}, []int64{0, 0}, []uint8{0, 0}},
		{
			"just fits", []string{"922337203685477580", "-922337203685477580", "0.1"},
			[]int64{9223372036854775800, -9223372036854775800, 1}, []uint8{1, 1, 1},
		},
		{
			"does not fit", []string{"922337203685477581", "0.1", "100"},
			[]int64{922337203685477581, 1, 100}, []uint8{0, 1, 0},
		},
		{
			"does not fit, negative", []string{"0.1", "-922337203685477581"},
			[]int64{1, -922337203685477581}, []uint8{1, 0},
		},
		{
			"extremes", []string{"9223372036854775807", "0.000000000000000001", "-9223372036854775807", "9.223372036854775807"},
			[]int64{math.MaxInt64, 1, -math.MaxInt64, math.MaxInt64}, []uint8{0, 18, 0, 18},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := len(tc.texts)
			in := make([]dnum.Decimal, n)
			for i, text := range tc.texts {
				in[i] = mustDecimal(t, text)
			}
			stride := unsafe.Sizeof(in[0])
			col := make([]byte, 9*n)
			encodeDecimals(col, unsafe.Pointer(&in[0]), stride, n)

			var acc uint64
			mants := make([]int64, n)
			for i := range mants {
				acc += splitGet8(col, n, i)
				mants[i] = int64(acc)
			}
			if !slices.Equal(mants, tc.mants) || !slices.Equal(col[8*n:], tc.places) {
				t.Errorf("stored %v with places %v, want %v with %v", mants, col[8*n:], tc.mants, tc.places)
			}

			out := make([]dnum.Decimal, n)
			if err := decodeDecimals(col, unsafe.Pointer(&out[0]), stride, n); err != nil || !slices.Equal(out, in) {
				t.Errorf("read %v, %v; want %v", out, err, in)
			}
		})
	}
}

// TestImpossibleValues checks columns that pass the checksum but hold what no
// row can: a writer never makes them.
func TestImpossibleValues(t *testing.T) {
	const n = 3
	l := codecLayoutFor[exactRow](t, n)
	ts := []int64{1, 2, 3}
	rows := make([]exactRow, n)
	good := encodeFrame(t, l, codecNone, ts, unsafe.Pointer(&rows[0]), n)
	// The columns: 8 bytes of time, 9 of Price, 1 of Buy, 2 of 9 of Sizes.
	const price, buy, sizes = 8 * n, 17 * n, 18 * n

	for _, tc := range []struct {
		name string
		off  int
		b    byte
		ok   bool
	}{
		{"places 18", price + 8*n + 1, 18, true},
		{"places 19", price + 8*n + 1, 19, false},
		{"places 255 in an array", sizes + 9*n + 8*n + 2, 255, false},
		{"mantissa -2^63", price + 7*n, 0x80, false},
		{"bool 1", buy + 1, 1, true},
		{"bool 2", buy + 1, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := slices.Clone(good)
			frame[frameHeaderSize+tc.off] = tc.b
			frame = resealFrame(slices.Clone(frame[:frameHeaderSize]), frame[frameHeaderSize:])
			dec, err := newBatchDecoder(l, codecNone)
			if err != nil {
				t.Fatal(err)
			}
			out, outRows := make([]int64, n), make([]exactRow, n)
			_, err = dec.decode((*[frameHeaderSize]byte)(frame), frame[frameHeaderSize:], out, unsafe.Pointer(&outRows[0]))
			if tc.ok && err != nil || !tc.ok && !errors.Is(err, ErrCorruptDatabase) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

// BenchmarkDecimalColumn packs and reads prices of two places in a batch.
func BenchmarkDecimalColumn(b *testing.B) {
	const n = 4096
	in, out := make([]dnum.Decimal, n), make([]dnum.Decimal, n)
	for i := range in {
		in[i] = mustDecimal(b, fmt.Sprintf("44925.%02d", i%100))
	}
	col := make([]byte, 9*n)
	b.Run("encode", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(9 * n)
		for b.Loop() {
			encodeDecimals(col, unsafe.Pointer(&in[0]), unsafe.Sizeof(in[0]), n)
		}
	})
	b.Run("decode", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(9 * n)
		for b.Loop() {
			if err := decodeDecimals(col, unsafe.Pointer(&out[0]), unsafe.Sizeof(out[0]), n); err != nil {
				b.Fatal(err)
			}
		}
	})
}
