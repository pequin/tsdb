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
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// frameHeader is the decoded 28-byte little-endian header of one batch frame:
// size(4) rows(4) minTs(8) maxTs(8) crc32(4).
type frameHeader struct {
	size  uint32
	rows  uint32
	minTs int64
	maxTs int64
	crc   uint32
}

// getInt64 decodes a little-endian two's complement int64.
func getInt64(b []byte) int64 {
	return int64(binary.LittleEndian.Uint64(b)) //nolint:gosec // Bit-exact two's complement reinterpretation.
}

// putInt64 encodes v as a little-endian two's complement int64.
func putInt64(b []byte, v int64) {
	binary.LittleEndian.PutUint64(b, uint64(v)) //nolint:gosec // Bit-exact two's complement reinterpretation.
}

// parseFrameHeader decodes a raw frame header without validating it.
func parseFrameHeader(hdr [frameHeaderSize]byte) frameHeader {
	return frameHeader{
		size:  binary.LittleEndian.Uint32(hdr[0:4]),
		rows:  binary.LittleEndian.Uint32(hdr[4:8]),
		minTs: getInt64(hdr[8:16]),
		maxTs: getInt64(hdr[16:24]),
		crc:   binary.LittleEndian.Uint32(hdr[24:28]),
	}
}

// putFrameHeader writes h verbatim into b[0:28].
func putFrameHeader(b []byte, h frameHeader) {
	_ = b[frameHeaderSize-1] // Bounds check hint.
	binary.LittleEndian.PutUint32(b[0:4], h.size)
	binary.LittleEndian.PutUint32(b[4:8], h.rows)
	putInt64(b[8:16], h.minTs)
	putInt64(b[16:24], h.maxTs)
	binary.LittleEndian.PutUint32(b[24:28], h.crc)
}

// frameChecksum returns the CRC-32 IEEE of hdr[0:24] followed by payload.
func frameChecksum(hdr []byte, payload []byte) uint32 {
	c := crc32.Update(0, crc32.IEEETable, hdr[:frameHeaderSize-4])
	return crc32.Update(c, crc32.IEEETable, payload)
}

// maxPayloadSize bounds the encoded payload size of rawLen uncompressed bytes.
// Deflate falls back to stored blocks on incompressible input, so its worst
// case expansion is a few bytes per block; the bound is deliberately generous.
func maxPayloadSize(rawLen uint64, codec uint8) uint64 {
	if codec == codecNone {
		return rawLen
	}
	return rawLen + rawLen/8 + 1024
}

// maxPayloadLen is maxPayloadSize for in-memory buffer lengths.
func maxPayloadLen(rawLen int, codec uint8) int {
	if codec == codecNone {
		return rawLen
	}
	return rawLen + rawLen/8 + 1024
}

// checkFrameHeader validates header fields against the store layout.
func checkFrameHeader(h frameHeader, wireRowBytes uint64, maxBatchRows int, codec uint8) error {
	if h.rows == 0 || int64(h.rows) > int64(maxBatchRows) {
		return fmt.Errorf("%w: frame row count %d out of range", ErrCorruptDatabase, h.rows)
	}
	if h.size == 0 {
		return fmt.Errorf("%w: frame payload is empty", ErrCorruptDatabase)
	}
	rawLen := uint64(h.rows) * wireRowBytes
	if codec == codecNone && uint64(h.size) != rawLen {
		return fmt.Errorf("%w: frame payload size %d does not match %d rows", ErrCorruptDatabase, h.size, h.rows)
	}
	if uint64(h.size) > maxPayloadSize(rawLen, codec) {
		return fmt.Errorf("%w: frame payload size %d exceeds bound", ErrCorruptDatabase, h.size)
	}
	if h.minTs > h.maxTs {
		return fmt.Errorf("%w: frame min timestamp exceeds max timestamp", ErrCorruptDatabase)
	}
	return nil
}
