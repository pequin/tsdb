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

//nolint:gosec // Fuzz harnesses intentionally test untrusted binary inputs, deterministic mutations, temp files, and audited unsafe buffers.
package tsdb

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
)

// fuzzCodecRow exercises internal and trailing struct alignment padding,
// all 5 supported column scalar types, and fixed-length arrays.
type fuzzCodecRow struct {
	Tag   uint8
	Score float32
	Delta int64
	Count uint64
	Value float64
	Vec   [3]float32
	Flags [3]uint8
}

func FuzzInflateMultiChunk(f *testing.F) {
	dictSeed := []byte("shared-dictionary-window-0123456789abcdef")
	plainSeed := []byte(strings.Repeat("shared-dictionary-window-payload-xyz-", 80))
	f.Add(plainSeed, []byte(nil), uint8(0), uint8(0))
	f.Add(plainSeed, dictSeed, uint8(3), uint8(5))
	f.Add(stdDeflate(f, plainSeed, flate.NoCompression, nil, 2), []byte(nil), uint8(1), uint8(2))
	f.Add(stdDeflate(f, plainSeed, flate.HuffmanOnly, nil, 3), []byte(nil), uint8(4), uint8(1))
	f.Add(stdDeflate(f, plainSeed, flate.BestCompression, dictSeed, 2), dictSeed, uint8(7), uint8(3))

	chunkSizes := [...]int{1, 2, 7, 257, 4096, 32767, 32768, 32769}
	levels := [...]int{
		flate.NoCompression,
		flate.HuffmanOnly,
		flate.BestSpeed,
		flate.DefaultCompression,
		flate.BestCompression,
	}
	pool := sync.Pool{New: func() any { return newInflater() }}

	f.Fuzz(func(t *testing.T, data, dict []byte, chunkSel, tailLen uint8) {
		if len(data) > 64<<10 || len(dict) > 64<<10 {
			return
		}
		inf, _ := pool.Get().(*inflater)
		defer pool.Put(inf)

		chunkSize := chunkSizes[int(chunkSel)%len(chunkSizes)]
		rawIn := data
		if chunkSize <= 7 && len(rawIn) > 4096 {
			rawIn = rawIn[:4096]
		}
		checkInflateDifferential(t, inf, rawIn, dict, chunkSize, 1<<20)

		roundIn := data
		if chunkSize <= 7 && len(roundIn) > 2048 {
			roundIn = roundIn[:2048]
		}
		level := levels[int(chunkSel>>3)%len(levels)]
		blocks := 1 + int(chunkSel>>6)%3
		var useDict []byte
		if len(dict) > 0 {
			useDict = dict
		}
		comp := stdDeflate(t, roundIn, level, useDict, blocks)
		extra := int(tailLen % 8)
		withTail := make([]byte, len(comp)+extra)
		copy(withTail, comp)
		for i := 0; i < extra; i++ {
			withTail[len(comp)+i] = uint8(0xA0 + i)
		}

		var src bytes.Reader
		src.Reset(withTail)
		if err := inf.Reset(&src, useDict); err != nil {
			t.Fatalf("reset round-trip: %v", err)
		}
		got, err := readAllInflater(inf, chunkSize, len(roundIn)+1)
		if err != nil {
			t.Fatalf("multi-chunk inflate failed (level=%d blocks=%d chunk=%d): %v", level, blocks, chunkSize, err)
		}
		if !bytes.Equal(got, roundIn) {
			t.Fatalf("multi-chunk output mismatch (got %d, want %d)", len(got), len(roundIn))
		}
		if src.Len() != extra {
			t.Fatalf("unread trailing bytes = %d, want %d", src.Len(), extra)
		}
	})
}

func resignSchemaCRC(b []byte) []byte {
	out := append([]byte(nil), b...)
	if len(out) >= 4 {
		sum := crc32.ChecksumIEEE(out[:len(out)-4])
		binary.LittleEndian.PutUint32(out[len(out)-4:], sum)
	}
	return out
}

func FuzzDecodeSchema(f *testing.F) {
	validSingle, err := encodeSchema([]storeSchema{{
		name:        "alpha",
		codec:       codecFlate,
		batchSize:   4 * KB,
		segmentSize: 64 * KB,
		fields: []fieldDesc{
			{name: "Price", colType: colTypeFloat64, elemCount: 1},
			{name: "Qty", colType: colTypeFloat64, elemCount: 1},
			{name: "Flags", colType: colTypeUint8, elemCount: 4},
		},
	}})
	if err != nil {
		f.Fatalf("encode single seed: %v", err)
	}
	validMulti, err := encodeSchema(testStores())
	if err != nil {
		f.Fatalf("encode multi seed: %v", err)
	}
	badDevice := append([]byte(nil), validSingle...)
	if idx := bytes.Index(badDevice, []byte("alpha")); idx >= 0 {
		copy(badDevice[idx:], "con00")
	}

	f.Add(validSingle, false)
	f.Add(validMulti, false)
	f.Add(validSingle, true)
	f.Add(badDevice, true)
	f.Add([]byte("TSDB\x01\x00\x00\x00\x00\x00\x00"), true)

	f.Fuzz(func(t *testing.T, raw []byte, resign bool) {
		if len(raw) > 128<<10 {
			return
		}
		in := raw
		if resign {
			in = resignSchemaCRC(raw)
		}
		stores, err := decodeSchema(in)
		if err != nil {
			if !errors.Is(err, ErrCorruptDatabase) {
				t.Fatalf("decodeSchema error %v does not wrap ErrCorruptDatabase", err)
			}
			return
		}
		if len(stores) < 1 || len(stores) > maxStoresPerDB {
			t.Fatalf("accepted invalid store count %d", len(stores))
		}
		reencoded, err := encodeSchema(stores)
		if err != nil {
			t.Fatalf("encodeSchema rejected decoded stores: %v", err)
		}
		roundTrip, err := decodeSchema(reencoded)
		if err != nil {
			t.Fatalf("decodeSchema rejected re-encoded schema: %v", err)
		}
		if !reflect.DeepEqual(stores, roundTrip) {
			t.Fatalf("schema round-trip mismatch")
		}
	})
}

func fuzzTakeU64(b []byte, pos *int) uint64 {
	var buf [8]byte
	for i := range buf {
		if len(b) > 0 {
			buf[i] = b[*pos%len(b)]
			*pos++
		}
	}
	return binary.LittleEndian.Uint64(buf[:])
}

func fuzzTakeU32(b []byte, pos *int) uint32 {
	var buf [4]byte
	for i := range buf {
		if len(b) > 0 {
			buf[i] = b[*pos%len(b)]
			*pos++
		}
	}
	return binary.LittleEndian.Uint32(buf[:])
}

func fuzzRowsEqualBitwise(a, b fuzzCodecRow) bool {
	if a.Tag != b.Tag ||
		math.Float32bits(a.Score) != math.Float32bits(b.Score) ||
		a.Delta != b.Delta ||
		a.Count != b.Count ||
		math.Float64bits(a.Value) != math.Float64bits(b.Value) ||
		a.Flags != b.Flags {
		return false
	}
	for i := range a.Vec {
		if math.Float32bits(a.Vec[i]) != math.Float32bits(b.Vec[i]) {
			return false
		}
	}
	return true
}

func FuzzBatchCodec(f *testing.F) {
	layout, err := compileLayout(reflect.TypeFor[fuzzCodecRow]())
	if err != nil {
		f.Fatalf("compile layout: %v", err)
	}
	layout.maxBatchRows = 32

	seedEnc, err := newBatchEncoder(layout, codecFlate)
	if err != nil {
		f.Fatalf("seed encoder: %v", err)
	}
	seedTs := []int64{math.MinInt64, -1_000_000, 0, 0, math.MaxInt64}
	seedRows := []fuzzCodecRow{
		{Tag: 1, Score: math.Float32frombits(0x7F800001), Delta: math.MinInt64, Count: 0, Value: math.Float64frombits(0x7FF0000000000001)},
		{Tag: 2, Score: float32(math.Copysign(0, -1)), Delta: -1, Count: 1, Value: math.Copysign(0, -1)},
		{Tag: 3, Score: 1.5, Delta: 0, Count: math.MaxUint64, Value: math.Float64frombits(0x7FF8123456789ABC)},
		{Tag: 4, Score: math.Float32frombits(0x80000000), Delta: 42, Count: 99, Value: math.SmallestNonzeroFloat64, Vec: [3]float32{1, -2, 3}, Flags: [3]uint8{7, 8, 9}},
		{Tag: 5, Score: math.MaxFloat32, Delta: math.MaxInt64, Count: 12345, Value: math.Inf(-1)},
	}
	goodFrame, err := seedEnc.encode(seedTs, unsafe.Pointer(unsafe.SliceData(seedRows)), len(seedRows))
	if err != nil {
		f.Fatalf("encode seed: %v", err)
	}
	goodFrame = append([]byte(nil), goodFrame...)
	var goodHdr [frameHeaderSize]byte
	copy(goodHdr[:], goodFrame[:frameHeaderSize])
	goodPayload := goodFrame[frameHeaderSize:]

	f.Add(goodFrame, false)
	f.Add(goodFrame, true)
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 0xFF, 0x7F, 0x80, 0x00}, true)

	type codecPair struct {
		enc   *batchEncoder
		dec   *batchDecoder
		tsIn  []int64
		rowIn []fuzzCodecRow
		tsOut []int64
		out   []fuzzCodecRow
	}
	pool := sync.Pool{New: func() any {
		enc, _ := newBatchEncoder(layout, codecFlate)
		dec, _ := newBatchDecoder(layout, codecFlate)
		return &codecPair{
			enc:   enc,
			dec:   dec,
			tsIn:  make([]int64, layout.maxBatchRows),
			rowIn: make([]fuzzCodecRow, layout.maxBatchRows),
			tsOut: make([]int64, layout.maxBatchRows),
			out:   make([]fuzzCodecRow, layout.maxBatchRows),
		}
	}}

	f.Fuzz(func(t *testing.T, raw []byte, resign bool) {
		if len(raw) > 128<<10 {
			return
		}
		cp, _ := pool.Get().(*codecPair)
		defer pool.Put(cp)

		// 1. Bit-exact round-trip with arbitrary NaN bit patterns and extreme int64 deltas.
		if len(raw) > 0 {
			pos := 0
			n := 1 + int(raw[0])%16
			curTs := int64(fuzzTakeU64(raw, &pos))
			for i := 0; i < n; i++ {
				if i > 0 {
					step := uint64(fuzzTakeU32(raw, &pos))
					rem := uint64(math.MaxInt64) - uint64(curTs)
					if curTs < 0 {
						rem = uint64(math.MaxInt64) + uint64(-(curTs + 1)) + 1
					}
					if step <= rem {
						curTs = int64(uint64(curTs) + step)
					} else {
						curTs = math.MaxInt64
					}
				}
				cp.tsIn[i] = curTs
				cp.rowIn[i] = fuzzCodecRow{
					Tag:   raw[pos%len(raw)],
					Score: math.Float32frombits(fuzzTakeU32(raw, &pos)),
					Delta: int64(fuzzTakeU64(raw, &pos)),
					Count: fuzzTakeU64(raw, &pos),
					Value: math.Float64frombits(fuzzTakeU64(raw, &pos)),
					Vec: [3]float32{
						math.Float32frombits(fuzzTakeU32(raw, &pos)),
						math.Float32frombits(fuzzTakeU32(raw, &pos)),
						math.Float32frombits(fuzzTakeU32(raw, &pos)),
					},
					Flags: [3]uint8{
						raw[(pos+1)%len(raw)],
						raw[(pos+2)%len(raw)],
						raw[(pos+3)%len(raw)],
					},
				}
			}
			// Poison destination struct memory (including padding) before decoding.
			poison := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(cp.out[:n]))), uintptr(n)*layout.structSize)
			for i := range poison {
				poison[i] = 0xAA
			}
			frame, err := cp.enc.encode(cp.tsIn[:n], unsafe.Pointer(unsafe.SliceData(cp.rowIn[:n])), n)
			if err != nil {
				t.Fatalf("encode valid rows: %v", err)
			}
			var hdr [frameHeaderSize]byte
			copy(hdr[:], frame[:frameHeaderSize])
			gotN, err := cp.dec.decode(&hdr, frame[frameHeaderSize:], cp.tsOut, unsafe.Pointer(unsafe.SliceData(cp.out)))
			if err != nil || gotN != n {
				t.Fatalf("decode round-trip = (%d, %v), want %d", gotN, err, n)
			}
			for i := 0; i < n; i++ {
				if cp.tsOut[i] != cp.tsIn[i] || !fuzzRowsEqualBitwise(cp.out[i], cp.rowIn[i]) {
					t.Fatalf("row %d bit-exact mismatch", i)
				}
			}
		}

		// 2. Adversarial CRC-resigned frame decoding and post-error decoder recovery.
		if len(raw) >= frameHeaderSize {
			var hdr [frameHeaderSize]byte
			copy(hdr[:], raw[:frameHeaderSize])
			payload := raw[frameHeaderSize:]
			if resign {
				binary.LittleEndian.PutUint32(hdr[24:28], frameChecksum(hdr[:], payload))
			}
			gotN, err := cp.dec.decode(&hdr, payload, cp.tsOut, unsafe.Pointer(unsafe.SliceData(cp.out)))
			if err != nil {
				if !errors.Is(err, ErrCorruptDatabase) {
					t.Fatalf("decode error %v does not wrap ErrCorruptDatabase", err)
				}
			} else {
				h := parseFrameHeader(hdr)
				if gotN < 1 || gotN > layout.maxBatchRows {
					t.Fatalf("decoded invalid row count %d", gotN)
				}
				if cp.tsOut[0] != h.minTs || cp.tsOut[gotN-1] != h.maxTs {
					t.Fatalf("decoded timestamps [%d, %d] mismatch header [%d, %d]", cp.tsOut[0], cp.tsOut[gotN-1], h.minTs, h.maxTs)
				}
				for i := 1; i < gotN; i++ {
					if cp.tsOut[i] < cp.tsOut[i-1] {
						t.Fatalf("decoded non-monotonic timestamps at %d", i)
					}
				}
			}
			// Ensure decoder and embedded inflater recover cleanly after errors.
			recN, err := cp.dec.decode(&goodHdr, goodPayload, cp.tsOut, unsafe.Pointer(unsafe.SliceData(cp.out)))
			if err != nil || recN != len(seedRows) {
				t.Fatalf("post-adversarial decode failed: (%d, %v)", recN, err)
			}
		}
	})
}

func resignFirstFrameCRC(seg []byte) []byte {
	out := append([]byte(nil), seg...)
	if len(out) < frameHeaderSize {
		return out
	}
	payloadLen := len(out) - frameHeaderSize
	binary.LittleEndian.PutUint32(out[0:4], uint32(payloadLen))
	crc := frameChecksum(out[:frameHeaderSize], out[frameHeaderSize:])
	binary.LittleEndian.PutUint32(out[24:28], crc)
	return out
}

func FuzzRecoveryAndReader(f *testing.F) {
	layout, err := compileLayout(reflect.TypeFor[wtRow]())
	if err != nil {
		f.Fatalf("compile layout: %v", err)
	}
	layout.maxBatchRows = 8
	enc, err := newBatchEncoder(layout, codecFlate)
	if err != nil {
		f.Fatalf("encoder: %v", err)
	}
	makeSeedFrame := func(start int) []byte {
		ts := make([]int64, 4)
		rows := make([]wtRow, 4)
		for i := 0; i < 4; i++ {
			ts[i] = wtTime(start + i).UnixNano()
			rows[i] = wtRow{Price: float64(start + i), Qty: 1.5, Seq: int64(start + i)}
		}
		fr, ferr := enc.encode(ts, unsafe.Pointer(unsafe.SliceData(rows)), len(rows))
		if ferr != nil {
			f.Fatalf("encode seed frame: %v", ferr)
		}
		return append([]byte(nil), fr...)
	}
	f1 := makeSeedFrame(0)
	f2 := makeSeedFrame(4)
	f3 := makeSeedFrame(8)
	twoFrames := append(append([]byte(nil), f1...), f2...)

	f.Add(twoFrames, f3, false, uint16(0))
	f.Add(twoFrames, f3[:len(f3)/2], false, uint16(7))
	f.Add(f1[:15], []byte(nil), false, uint16(3))
	f.Add(f1, f2, true, uint16(0))

	f.Fuzz(func(t *testing.T, seg1, seg2 []byte, resign bool, cut uint16) {
		if len(seg1) > 32<<10 || len(seg2) > 32<<10 {
			return
		}
		s1 := append([]byte(nil), seg1...)
		s2 := append([]byte(nil), seg2...)
		if resign {
			if len(s2) > 0 {
				s2 = resignFirstFrameCRC(s2)
			} else {
				s1 = resignFirstFrameCRC(s1)
			}
		}
		if cut > 0 {
			if len(s2) > 0 {
				s2 = s2[:int(cut)%(len(s2)+1)]
			} else if len(s1) > 0 {
				s1 = s1[:int(cut)%(len(s1)+1)]
			}
		}

		dir := filepath.Join(t.TempDir(), "db")
		bld := New(dir)
		bld.Schema("rows", wtRow{}, uint64(8*wtRowBytes), 64*KB)
		if err := bld.Create(); err != nil {
			t.Fatalf("create: %v", err)
		}
		storeDir := filepath.Join(dir, "rows")
		if len(s1) > 0 || len(s2) > 0 {
			if err := os.WriteFile(segmentPath(storeDir, 1), s1, 0o644); err != nil {
				t.Fatalf("write seg 1: %v", err)
			}
		}
		if len(s2) > 0 {
			if err := os.WriteFile(segmentPath(storeDir, 2), s2, 0o644); err != nil {
				t.Fatalf("write seg 2: %v", err)
			}
		}

		db, err := Open(dir)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = db.Close() }()
		tbl, err := Store[wtRow](db, "rows")
		if err != nil {
			t.Fatalf("store: %v", err)
		}

		// Reader must never return io.EOF, must yield monotonic timestamps,
		// and must never mutate on-disk segment sizes.
		r, err := tbl.Reader(time.Time{}, time.Time{})
		if err != nil {
			t.Fatalf("reader: %v", err)
		}
		var prevTs time.Time
		for steps := 0; steps < 512; steps++ {
			ts, _, rerr := r.Read()
			if errors.Is(rerr, io.EOF) {
				t.Fatal("Reader.Read leaked io.EOF")
			}
			if rerr != nil {
				if !errors.Is(rerr, ErrCorruptDatabase) {
					t.Fatalf("unexpected reader error: %v", rerr)
				}
				break
			}
			if ts.IsZero() {
				break
			}
			if !prevTs.IsZero() && ts.Before(prevTs) {
				t.Fatalf("reader emitted non-monotonic timestamp %v before %v", ts, prevTs)
			}
			prevTs = ts
		}
		if err := r.Close(); err != nil {
			t.Fatalf("close reader: %v", err)
		}
		if len(s1) > 0 || len(s2) > 0 {
			if fi, serr := os.Stat(segmentPath(storeDir, 1)); serr != nil || fi.Size() != int64(len(s1)) {
				t.Fatalf("reader altered segment 1 size: err=%v", serr)
			}
		}

		// Writer recovery truncates any damaged tail on the last segment, or
		// rejects a damaged closed segment 1 with ErrCorruptDatabase.
		w, err := tbl.Writer()
		if err != nil {
			if !errors.Is(err, ErrCorruptDatabase) {
				t.Fatalf("writer recovery error %v does not wrap ErrCorruptDatabase", err)
			}
			return
		}
		hadMaxInt64 := w.hasLastNs && w.lastNs == math.MaxInt64
		nextTs := wtTime(100_000)
		if w.hasLastNs {
			if hadMaxInt64 {
				nextTs = unixNanoToTime(math.MaxInt64)
			} else {
				nextTs = unixNanoToTime(w.lastNs + 1)
			}
		}
		if err := w.Write(nextTs, wtRow{Price: 99.5, Qty: 2, Seq: 777}); err != nil {
			_ = w.Close()
			t.Fatalf("post-recovery write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("post-recovery writer close: %v", err)
		}

		// When nextTs strictly exceeds all surviving pre-recovery frame headers,
		// a range reader positioned at nextTs must hop prior headers and decode
		// the newly appended record cleanly even if an earlier frame carried a
		// forged CRC over arbitrary non-deflate payload bytes.
		if !hadMaxInt64 {
			tailR, err := tbl.Reader(nextTs, time.Time{})
			if err != nil {
				t.Fatalf("post-recovery tail reader: %v", err)
			}
			ts, row, rerr := tailR.Read()
			if rerr != nil {
				_ = tailR.Close()
				if !errors.Is(rerr, ErrCorruptDatabase) {
					t.Fatalf("unexpected post-recovery tail error: %v", rerr)
				}
			} else {
				if !ts.Equal(nextTs) || row.Seq != 777 {
					_ = tailR.Close()
					t.Fatalf("post-recovery tail row = (%v, %d), want (%v, 777)", ts, row.Seq, nextTs)
				}
				endTs, _, endErr := tailR.Read()
				if endErr != nil || !endTs.IsZero() {
					_ = tailR.Close()
					t.Fatalf("post-recovery tail end = (%v, %v), want zero/nil", endTs, endErr)
				}
			}
			if cerr := tailR.Close(); cerr != nil {
				t.Fatalf("close tail reader: %v", cerr)
			}
		}

		verifyR, err := tbl.Reader(time.Time{}, time.Time{})
		if err != nil {
			t.Fatalf("post-recovery reader: %v", err)
		}
		defer func() { _ = verifyR.Close() }()
		count := 0
		var (
			lastSeq int64
			vPrevTs time.Time
		)
		for steps := 0; steps < 512; steps++ {
			ts, row, rerr := verifyR.Read()
			if errors.Is(rerr, io.EOF) {
				t.Fatal("post-recovery Reader.Read leaked io.EOF")
			}
			if rerr != nil {
				// A forged CRC over invalid deflate bytes or a corrupt closed
				// segment payload is detected on full decompression.
				if !errors.Is(rerr, ErrCorruptDatabase) {
					t.Fatalf("post-recovery read error %v does not wrap ErrCorruptDatabase", rerr)
				}
				return
			}
			if ts.IsZero() {
				if count < 1 || lastSeq != 777 {
					t.Fatalf("post-recovery read count=%d lastSeq=%d, want trailing 777", count, lastSeq)
				}
				return
			}
			if !vPrevTs.IsZero() && ts.Before(vPrevTs) {
				t.Fatalf("post-recovery non-monotonic timestamp %v before %v", ts, vPrevTs)
			}
			vPrevTs = ts
			count++
			lastSeq = row.Seq
		}
	})
}
