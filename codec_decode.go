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
	"bytes"
	"compress/flate"
	"errors"
	"fmt"
	"io"
	"math"
	"unsafe"
)

// batchDecoder verifies and decodes wire frames back into typed buffers.
// It owns all scratch memory, so decoding a batch allocates nothing but a few
// small Huffman tables inside compress/flate. A batchDecoder is not safe for
// concurrent use.
type batchDecoder struct {
	layout  *structLayout
	codec   uint8
	compBuf []byte
	rawBuf  []byte
	src     bytes.Reader
	fr      io.ReadCloser // of compress/flate, a flate.Resetter too
	probe   [1]byte
}

// newBatchDecoder creates a decoder for layout using codec.
func newBatchDecoder(layout *structLayout, codec uint8) (*batchDecoder, error) {
	d := &batchDecoder{layout: layout, codec: codec}
	switch codec {
	case codecNone:
	case codecFlate:
		d.fr = flate.NewReader(&d.src)
	default:
		return nil, fmt.Errorf("tsdb: unsupported codec %d", codec)
	}
	return d, nil
}

// checkHeader validates h against the decoder layout and codec.
func (d *batchDecoder) checkHeader(h frameHeader) error {
	return checkFrameHeader(h, d.layout.wireRowBytes, d.layout.maxBatchRows, d.codec)
}

// payloadBuf returns a reusable buffer of exactly size bytes for reading the
// payload of a frame whose header already passed checkHeader. The buffer is
// sized for the largest valid frame on first use, so it is allocated once.
func (d *batchDecoder) payloadBuf(size uint32) []byte {
	n := int(size)
	if cap(d.compBuf) < n {
		d.compBuf = make([]byte, max(n, maxPayloadLen(d.layout.maxBatchRows*d.layout.rowBytes, d.codec)))
	}
	return d.compBuf[:n]
}

// decode verifies the checksum of the frame (hdr, payload), inflates it into
// exactly rows*wireRowBytes bytes, and reconstructs timestamps into tsOut and
// rows into the []T whose first element is at base. tsOut and the row buffer
// must hold at least h.rows elements. All integrity failures wrap
// ErrCorruptDatabase.
func (d *batchDecoder) decode(hdr *[frameHeaderSize]byte, payload []byte, tsOut []int64, base unsafe.Pointer) (int, error) {
	h := parseFrameHeader(*hdr)
	if err := d.checkHeader(h); err != nil {
		return 0, err
	}
	n := int(h.rows)
	if len(payload) != int(h.size) || len(tsOut) < n || base == nil {
		return 0, fmt.Errorf("%w: frame payload length mismatch", ErrCorruptDatabase)
	}
	if frameChecksum(hdr[:], payload) != h.crc {
		return 0, fmt.Errorf("%w: frame checksum mismatch", ErrCorruptDatabase)
	}
	raw, err := d.inflate(payload, n*d.layout.rowBytes)
	if err != nil {
		return 0, err
	}
	if err := d.reconstruct(raw, tsOut[:n], base, n); err != nil {
		return 0, err
	}
	if tsOut[0] != h.minTs || tsOut[n-1] != h.maxTs {
		return 0, fmt.Errorf("%w: frame timestamps do not match header", ErrCorruptDatabase)
	}
	for i := 1; i < n; i++ {
		if tsOut[i] < tsOut[i-1] {
			return 0, fmt.Errorf("%w: frame timestamps are not monotonic", ErrCorruptDatabase)
		}
	}
	return n, nil
}

// inflate expands payload into exactly rawLen bytes, rejecting short streams,
// trailing uncompressed data, and trailing compressed bytes.
func (d *batchDecoder) inflate(payload []byte, rawLen int) ([]byte, error) {
	if d.codec == codecNone {
		if len(payload) != rawLen {
			return nil, fmt.Errorf("%w: frame payload length mismatch", ErrCorruptDatabase)
		}
		return payload, nil
	}
	if cap(d.rawBuf) < rawLen {
		d.rawBuf = make([]byte, max(rawLen, d.layout.maxBatchRows*d.layout.rowBytes))
	}
	raw := d.rawBuf[:rawLen]
	d.src.Reset(payload)
	if err := d.fr.(flate.Resetter).Reset(&d.src, nil); err != nil {
		return nil, fmt.Errorf("%w: reset inflater: %w", ErrCorruptDatabase, err)
	}
	if _, err := io.ReadFull(d.fr, raw); err != nil {
		return nil, fmt.Errorf("%w: inflate frame payload: %w", ErrCorruptDatabase, err)
	}
	if n, err := d.fr.Read(d.probe[:]); n != 0 || !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: frame payload inflates past its row count", ErrCorruptDatabase)
	}
	if d.src.Len() != 0 {
		return nil, fmt.Errorf("%w: frame payload has trailing bytes", ErrCorruptDatabase)
	}
	return raw, nil
}

// reconstruct inverts precondition. It fails on a value that no row can hold.
func (d *batchDecoder) reconstruct(raw []byte, ts []int64, base unsafe.Pointer, n int) error {
	off := 0
	col := raw[off : off+8*n]
	var acc uint64
	for i := range ts {
		acc += splitGet8(col, n, i)
		ts[i] = int64(acc) //nolint:gosec // Inverse of the modular delta over two's complement bits.
	}
	off += 8 * n
	stride := d.layout.structSize
	for _, f := range d.layout.fields {
		size := colTypeSize(f.colType)
		for k := uintptr(0); k < uintptr(f.elemCount); k++ {
			colOff := f.offset + k*size
			switch f.colType {
			case colTypeInt64, colTypeUint64:
				col = raw[off : off+8*n]
				acc = 0
				for i := 0; i < n; i++ {
					acc += splitGet8(col, n, i)
					*(*uint64)(unsafe.Add(base, uintptr(i)*stride+colOff)) = acc
				}
				off += 8 * n
			case colTypeFloat64:
				col = raw[off : off+8*n]
				acc = 0
				for i := 0; i < n; i++ {
					acc ^= splitGet8(col, n, i)
					*(*float64)(unsafe.Add(base, uintptr(i)*stride+colOff)) = math.Float64frombits(acc)
				}
				off += 8 * n
			case colTypeFloat32:
				col = raw[off : off+4*n]
				var acc32 uint32
				for i := 0; i < n; i++ {
					acc32 ^= splitGet4(col, n, i)
					*(*float32)(unsafe.Add(base, uintptr(i)*stride+colOff)) = math.Float32frombits(acc32)
				}
				off += 4 * n
			case colTypeDecimal:
				if err := decodeDecimals(raw[off:off+9*n], unsafe.Add(base, colOff), stride, n); err != nil {
					return err
				}
				off += 9 * n
			case colTypeBool:
				col = raw[off : off+n]
				for i := 0; i < n; i++ {
					if col[i] > 1 {
						return fmt.Errorf("%w: bool with value %d", ErrCorruptDatabase, col[i])
					}
					*(*bool)(unsafe.Add(base, uintptr(i)*stride+colOff)) = col[i] == 1
				}
				off += n
			case colTypeUint8:
				col = raw[off : off+n]
				for i := 0; i < n; i++ {
					*(*uint8)(unsafe.Add(base, uintptr(i)*stride+colOff)) = col[i]
				}
				off += n
			}
		}
	}
	return nil
}

// splitGet8 gathers the 8 little-endian byte lanes of row i from col.
func splitGet8(col []byte, n, i int) uint64 {
	return uint64(col[i]) |
		uint64(col[n+i])<<8 |
		uint64(col[2*n+i])<<16 |
		uint64(col[3*n+i])<<24 |
		uint64(col[4*n+i])<<32 |
		uint64(col[5*n+i])<<40 |
		uint64(col[6*n+i])<<48 |
		uint64(col[7*n+i])<<56
}

// splitGet4 gathers the 4 little-endian byte lanes of row i from col.
func splitGet4(col []byte, n, i int) uint32 {
	return uint32(col[i]) |
		uint32(col[n+i])<<8 |
		uint32(col[2*n+i])<<16 |
		uint32(col[3*n+i])<<24
}
