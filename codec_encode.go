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
	"compress/flate"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"unsafe"
)

// appendSink is an io.Writer that appends into a reusable byte slice.
type appendSink struct {
	buf []byte
}

func (s *appendSink) Write(p []byte) (int, error) {
	s.buf = append(s.buf, p...)
	return len(p), nil
}

// batchEncoder turns a batch of rows into one self-contained wire frame.
// It owns all scratch memory, so steady-state encoding performs zero heap
// allocations. A batchEncoder is not safe for concurrent use.
type batchEncoder struct {
	layout *structLayout
	codec  uint8
	rawBuf []byte
	sink   appendSink // sink.buf is the frame buffer; [0:28] holds the header
	fw     *flate.Writer
}

// newBatchEncoder creates an encoder for layout using codec.
func newBatchEncoder(layout *structLayout, codec uint8) (*batchEncoder, error) {
	e := &batchEncoder{layout: layout, codec: codec}
	switch codec {
	case codecNone:
	case codecFlate:
		fw, err := flate.NewWriter(&e.sink, flate.DefaultCompression)
		if err != nil {
			return nil, fmt.Errorf("tsdb: create deflate writer: %w", err)
		}
		e.fw = fw
	default:
		return nil, fmt.Errorf("tsdb: unsupported codec %d", codec)
	}
	return e, nil
}

// encoders are shared by all writers: an encoder holds several megabytes for
// batches of one, and a writer needs one only while it writes a batch.
var encoders = sync.Pool{New: func() any {
	e, err := newBatchEncoder(nil, codecFlate)
	if err != nil {
		fatalFn(err) // Only a wrong compression level does this.
	}
	return e
}}

// takeEncoder returns an encoder for the batches of a layout. Put it back into
// encoders when the frame is not needed any more.
func takeEncoder(layout *structLayout) *batchEncoder {
	e, _ := encoders.Get().(*batchEncoder)
	e.layout = layout
	return e
}

// encode packs n rows starting at base (a pointer to the first element of a
// []T matching e.layout) with timestamps ts[:n] into a frame. The returned
// slice aliases internal memory and is valid until the next call.
func (e *batchEncoder) encode(ts []int64, base unsafe.Pointer, n int) ([]byte, error) {
	if n < 1 || n > e.layout.maxBatchRows || n > len(ts) || base == nil {
		return nil, fmt.Errorf("tsdb: invalid batch of %d rows", n)
	}
	rawLen := n * e.layout.rowBytes
	if cap(e.rawBuf) < rawLen {
		e.rawBuf = make([]byte, max(rawLen, e.layout.maxBatchRows*e.layout.rowBytes))
	}
	raw := e.rawBuf[:rawLen]
	e.precondition(raw, ts[:n], base, n)

	var blankHeader [frameHeaderSize]byte
	if limit := frameHeaderSize + maxPayloadLen(rawLen, e.codec); cap(e.sink.buf) < limit {
		// Size the frame buffer for the worst case once, so compressed output
		// never regrows it.
		full := frameHeaderSize + maxPayloadLen(e.layout.maxBatchRows*e.layout.rowBytes, e.codec)
		e.sink.buf = make([]byte, 0, max(limit, full))
	}
	e.sink.buf = append(e.sink.buf[:0], blankHeader[:]...)
	switch e.codec {
	case codecFlate:
		e.fw.Reset(&e.sink)
		if _, err := e.fw.Write(raw); err != nil {
			return nil, fmt.Errorf("tsdb: deflate batch: %w", err)
		}
		if err := e.fw.Close(); err != nil {
			return nil, fmt.Errorf("tsdb: deflate batch: %w", err)
		}
	default:
		e.sink.buf = append(e.sink.buf, raw...)
	}
	frame := e.sink.buf
	size := len(frame) - frameHeaderSize
	if size <= 0 || size > maxPayloadLen(rawLen, e.codec) {
		return nil, fmt.Errorf("tsdb: encoded batch payload size %d out of bounds", size)
	}
	h := frameHeader{
		size:  uint32(size), //nolint:gosec // Bounded by maxPayloadLen of at most 512 MiB of rows.
		rows:  uint32(n),    //nolint:gosec // Bounded by maxBatchRows, itself capped at MaxUint32.
		minTs: ts[0],
		maxTs: ts[n-1],
	}
	putFrameHeader(frame, h)
	h.crc = frameChecksum(frame[:frameHeaderSize], frame[frameHeaderSize:])
	putFrameHeader(frame, h)
	return frame, nil
}

// precondition writes the delta, XOR-delta, decimal, and byte-stream split
// columns of the batch into raw, which must be exactly n*wireRowBytes long.
func (e *batchEncoder) precondition(raw []byte, ts []int64, base unsafe.Pointer, n int) {
	off := 0
	col := raw[off : off+8*n]
	var prev uint64
	for i, v := range ts {
		u := uint64(v) //nolint:gosec // Modular delta over two's complement bits is lossless.
		splitPut8(col, n, i, u-prev)
		prev = u
	}
	off += 8 * n
	stride := e.layout.structSize
	for _, f := range e.layout.fields {
		size := colTypeSize(f.colType)
		for k := uintptr(0); k < uintptr(f.elemCount); k++ {
			colOff := f.offset + k*size
			switch f.colType {
			case colTypeInt64, colTypeUint64:
				col = raw[off : off+8*n]
				prev = 0
				for i := 0; i < n; i++ {
					u := *(*uint64)(unsafe.Add(base, uintptr(i)*stride+colOff))
					splitPut8(col, n, i, u-prev)
					prev = u
				}
				off += 8 * n
			case colTypeFloat64:
				col = raw[off : off+8*n]
				prev = 0
				for i := 0; i < n; i++ {
					u := math.Float64bits(*(*float64)(unsafe.Add(base, uintptr(i)*stride+colOff)))
					splitPut8(col, n, i, u^prev)
					prev = u
				}
				off += 8 * n
			case colTypeFloat32:
				col = raw[off : off+4*n]
				var prev32 uint32
				for i := 0; i < n; i++ {
					u := math.Float32bits(*(*float32)(unsafe.Add(base, uintptr(i)*stride+colOff)))
					splitPut4(col, n, i, u^prev32)
					prev32 = u
				}
				off += 4 * n
			case colTypeDecimal:
				encodeDecimals(raw[off:off+9*n], unsafe.Add(base, colOff), stride, n)
				off += 9 * n
			case colTypeUint8, colTypeBool: // a bool in memory is a byte, 0 or 1
				col = raw[off : off+n]
				for i := 0; i < n; i++ {
					col[i] = *(*uint8)(unsafe.Add(base, uintptr(i)*stride+colOff))
				}
				off += n
			}
		}
	}
}

// splitPut8 stores the 8 little-endian bytes of v into byte lanes of col.
func splitPut8(col []byte, n, i int, v uint64) {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	col[i] = b[0]
	col[n+i] = b[1]
	col[2*n+i] = b[2]
	col[3*n+i] = b[3]
	col[4*n+i] = b[4]
	col[5*n+i] = b[5]
	col[6*n+i] = b[6]
	col[7*n+i] = b[7]
}

// splitPut4 stores the 4 little-endian bytes of v into byte lanes of col.
func splitPut4(col []byte, n, i int, v uint32) {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], v)
	col[i] = b[0]
	col[n+i] = b[1]
	col[2*n+i] = b[2]
	col[3*n+i] = b[3]
}
