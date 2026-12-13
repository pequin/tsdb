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
	"errors"
	"io"
)

// The standard library inflater allocates fresh Huffman link tables for every
// dynamic block that uses codes longer than 9 bits, so reading deflate frames
// with it can never reach zero allocations per batch. inflater is a compact
// RFC 1951 raw deflate decoder with fixed-size tables owned by the struct. It
// implements io.Reader and flate.Resetter, never reads a source byte beyond
// the end of the deflate stream, and allocates nothing after construction.

const (
	maxCodeBits = 15
	fastBits    = 10
	fastMask    = 1<<fastBits - 1
	maxLitSyms  = 288
	maxDistSyms = 32
	maxNumLit   = 286
	maxNumDist  = 30
	numCLenSyms = 19
	windowSize  = 1 << 15
	endBlockSym = 256
	firstLenSym = 257
)

// Decoder states.
const (
	inflateHeader = iota
	inflateStored
	inflateHuffman
	inflateDone
)

var (
	errInflateCorrupt = errors.New("tsdb: invalid deflate stream")
	errInflateSource  = errors.New("tsdb: deflate source must implement io.ByteReader")
)

var (
	lenBase   = [29]uint16{3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258}
	lenExtra  = [29]uint8{0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0}
	distBase  = [30]uint16{1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577}
	distExtra = [30]uint8{0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13, 13}
	clenOrder = [numCLenSyms]uint8{16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15}
)

// huffTable is a canonical Huffman decoding table. fast maps the next
// fastBits input bits (LSB first) to symbol<<4|length; a zero entry means the
// code is longer than fastBits and is resolved by the canonical slow path.
type huffTable struct {
	count  [maxCodeBits + 1]uint16
	symbol [maxLitSyms]uint16
	fast   [1 << fastBits]uint16
}

// build initializes h from per-symbol code lengths. It rejects
// over-subscribed and incomplete codes, except the empty code and a single
// code of length 1, both of which RFC 1951 encoders legitimately emit.
func (h *huffTable) build(lens []uint8) bool {
	if len(lens) > maxLitSyms {
		return false
	}
	h.count = [maxCodeBits + 1]uint16{}
	for _, l := range lens {
		if l > maxCodeBits {
			return false
		}
		h.count[l]++
	}
	h.count[0] = 0
	left := 1
	coded := 0
	for l := 1; l <= maxCodeBits; l++ {
		left = left<<1 - int(h.count[l])
		if left < 0 {
			return false
		}
		coded += int(h.count[l])
	}
	if left > 0 && coded > 1 || coded == 1 && h.count[1] != 1 {
		return false
	}
	var offs [maxCodeBits + 2]uint16
	for l := 1; l <= maxCodeBits; l++ {
		offs[l+1] = offs[l] + h.count[l]
	}
	for sym, l := range lens {
		if l != 0 {
			h.symbol[offs[l]] = uint16(sym)
			offs[l]++
		}
	}
	h.fast = [1 << fastBits]uint16{}
	code, idx := 0, 0
	for l := 1; l <= fastBits; l++ {
		for k := 0; k < int(h.count[l]); k++ {
			entry := h.symbol[idx]<<4 | uint16(l)
			idx++
			for j := reverseBits(code, l); j < len(h.fast); j += 1 << l {
				h.fast[j] = entry
			}
			code++
		}
		code <<= 1
	}
	return true
}

// reverseBits reverses the low n bits of code.
func reverseBits(code, n int) int {
	r := 0
	for i := 0; i < n; i++ {
		r = r<<1 | code&1
		code >>= 1
	}
	return r
}

// byteSource is the input contract of inflater.
type byteSource interface {
	io.Reader
	io.ByteReader
}

// inflater is a zero-allocation raw deflate decoder; see the file comment.
type inflater struct {
	src        byteSource
	bits       uint64
	nbits      uint
	err        error
	state      int
	final      bool
	storedLeft int
	copyLen    int
	copyDist   int
	lit        *huffTable
	dist       *huffTable
	dynLit     huffTable
	dynDist    huffTable
	clen       huffTable
	fixedLit   huffTable
	fixedDist  huffTable
	lens       [maxNumLit + maxNumDist]uint8
	histLen    int
	hist       [windowSize]byte
}

var _ flate.Resetter = (*inflater)(nil)

// newInflater returns an inflater with prebuilt fixed Huffman tables. It must
// be Reset before the first Read.
func newInflater() *inflater {
	f := &inflater{err: errInflateSource}
	var lens [maxLitSyms]uint8
	for i := range lens {
		switch {
		case i < 144:
			lens[i] = 8
		case i < 256:
			lens[i] = 9
		case i < 280:
			lens[i] = 7
		default:
			lens[i] = 8
		}
	}
	f.fixedLit.build(lens[:])
	for i := 0; i < maxDistSyms; i++ {
		lens[i] = 5
	}
	f.fixedDist.build(lens[:maxDistSyms])
	return f
}

// Reset discards all state and starts decoding a new stream from r, which
// must implement io.ByteReader so no byte past the stream end is consumed.
// dict optionally preloads the back-reference window.
func (f *inflater) Reset(r io.Reader, dict []byte) error {
	src, ok := r.(byteSource)
	if !ok {
		f.err = errInflateSource
		return errInflateSource
	}
	f.src = src
	f.bits, f.nbits = 0, 0
	f.err = nil
	f.state = inflateHeader
	f.final = false
	f.storedLeft, f.copyLen, f.copyDist = 0, 0, 0
	if len(dict) > windowSize {
		dict = dict[len(dict)-windowSize:]
	}
	f.histLen = copy(f.hist[:], dict)
	return nil
}

// Read decompresses into p. It returns io.EOF once the final block ends.
func (f *inflater) Read(p []byte) (int, error) {
	n := 0
	for f.err == nil && n < len(p) {
		switch f.state {
		case inflateHeader:
			f.err = f.readBlockHeader()
		case inflateStored:
			n += f.readStored(p[n:])
		case inflateHuffman:
			n = f.readHuffman(p, n)
		default:
			f.err = io.EOF
		}
	}
	f.remember(p[:n])
	if n > 0 && errors.Is(f.err, io.EOF) {
		return n, nil
	}
	if n == 0 && f.err == nil {
		return 0, nil
	}
	return n, f.err
}

// remember appends out to the back-reference window, keeping the newest bytes.
func (f *inflater) remember(out []byte) {
	if len(out) == 0 {
		return
	}
	if len(out) >= windowSize {
		f.histLen = copy(f.hist[:], out[len(out)-windowSize:])
		return
	}
	keep := f.histLen
	if keep > windowSize-len(out) {
		keep = windowSize - len(out)
	}
	copy(f.hist[:keep], f.hist[f.histLen-keep:f.histLen])
	f.histLen = keep + copy(f.hist[keep:], out)
}

// endBlock advances to the next block header or to the end of the stream.
func (f *inflater) endBlock() {
	if f.final {
		f.state = inflateDone
	} else {
		f.state = inflateHeader
	}
}

// need ensures at least n buffered bits, reading one byte at a time.
func (f *inflater) need(n uint) error {
	for f.nbits < n {
		b, err := f.src.ReadByte()
		if err != nil {
			return io.ErrUnexpectedEOF
		}
		f.bits |= uint64(b) << f.nbits
		f.nbits += 8
	}
	return nil
}

// take consumes and returns the next n bits (n <= 16).
func (f *inflater) take(n uint) (int, error) {
	if err := f.need(n); err != nil {
		return 0, err
	}
	v := int(f.bits & (1<<n - 1)) //nolint:gosec // Masked to at most 16 bits.
	f.bits >>= n
	f.nbits -= n
	return v, nil
}

// readBlockHeader parses BFINAL, BTYPE, and the block specific header.
func (f *inflater) readBlockHeader() error {
	hdr, err := f.take(3)
	if err != nil {
		return err
	}
	f.final = hdr&1 == 1
	switch hdr >> 1 {
	case 0:
		f.bits >>= f.nbits % 8
		f.nbits -= f.nbits % 8
		var lenBytes [4]byte
		for i := range lenBytes {
			v, err := f.take(8)
			if err != nil {
				return err
			}
			lenBytes[i] = byte(v) //nolint:gosec // take(8) yields 0..255.
		}
		length := int(lenBytes[0]) | int(lenBytes[1])<<8
		nlength := int(lenBytes[2]) | int(lenBytes[3])<<8
		if length != ^nlength&0xFFFF {
			return errInflateCorrupt
		}
		f.storedLeft = length
		f.state = inflateStored
	case 1:
		f.lit, f.dist = &f.fixedLit, &f.fixedDist
		f.state = inflateHuffman
	case 2:
		if err := f.readDynamicTables(); err != nil {
			return err
		}
		f.lit, f.dist = &f.dynLit, &f.dynDist
		f.state = inflateHuffman
	default:
		return errInflateCorrupt
	}
	return nil
}

// readDynamicTables parses the code length code and the literal/length and
// distance code lengths of a dynamic Huffman block.
func (f *inflater) readDynamicTables() error {
	hlit, err := f.take(5)
	if err != nil {
		return err
	}
	hdist, err := f.take(5)
	if err != nil {
		return err
	}
	hclen, err := f.take(4)
	if err != nil {
		return err
	}
	nlit, ndist, nclen := hlit+257, hdist+1, hclen+4
	if nlit > maxNumLit || ndist > maxNumDist {
		return errInflateCorrupt
	}
	var clens [numCLenSyms]uint8
	for i := 0; i < nclen; i++ {
		v, err := f.take(3)
		if err != nil {
			return err
		}
		clens[clenOrder[i]] = uint8(v) //nolint:gosec // take(3) yields 0..7.
	}
	if !f.clen.build(clens[:]) {
		return errInflateCorrupt
	}
	total := nlit + ndist
	lens := f.lens[:total]
	for i := 0; i < total; {
		sym, err := f.decodeSym(&f.clen)
		if err != nil {
			return err
		}
		if sym < 16 {
			lens[i] = uint8(sym) //nolint:gosec // sym < 16 on this branch.
			i++
			continue
		}
		var rep int
		var val uint8
		switch sym {
		case 16:
			if i == 0 {
				return errInflateCorrupt
			}
			val = lens[i-1]
			rep, err = f.take(2)
			rep += 3
		case 17:
			rep, err = f.take(3)
			rep += 3
		case 18:
			rep, err = f.take(7)
			rep += 11
		default:
			return errInflateCorrupt
		}
		if err != nil {
			return err
		}
		if i+rep > total {
			return errInflateCorrupt
		}
		for ; rep > 0; rep-- {
			lens[i] = val
			i++
		}
	}
	if lens[endBlockSym] == 0 || !f.dynLit.build(lens[:nlit]) || !f.dynDist.build(lens[nlit:total]) {
		return errInflateCorrupt
	}
	return nil
}

// decodeSym decodes one symbol with h without reading past the code.
func (f *inflater) decodeSym(h *huffTable) (int, error) {
	for {
		e := h.fast[f.bits&fastMask]
		l := uint(e & 15)
		if l != 0 && l <= f.nbits {
			f.bits >>= l
			f.nbits -= l
			return int(e >> 4), nil
		}
		if l == 0 && f.nbits >= fastBits {
			return f.decodeSlow(h)
		}
		if err := f.need(f.nbits + 1); err != nil {
			return 0, err
		}
	}
}

// decodeSlow decodes a code longer than fastBits bit by bit.
func (f *inflater) decodeSlow(h *huffTable) (int, error) {
	code, first, index := 0, 0, 0
	for l := 1; l <= maxCodeBits; l++ {
		bit, err := f.take(1)
		if err != nil {
			return 0, err
		}
		code |= bit
		cnt := int(h.count[l])
		if code-first < cnt {
			return int(h.symbol[index+code-first]), nil
		}
		index += cnt
		first = (first + cnt) << 1
		code <<= 1
	}
	return 0, errInflateCorrupt
}

// readStored copies stored block bytes into p and returns the count.
func (f *inflater) readStored(p []byte) int {
	if f.storedLeft == 0 {
		f.endBlock()
		return 0
	}
	m := len(p)
	if m > f.storedLeft {
		m = f.storedLeft
	}
	got, err := io.ReadFull(f.src, p[:m])
	f.storedLeft -= got
	if err != nil {
		f.err = io.ErrUnexpectedEOF
	}
	return got
}

// readHuffman decodes symbols of a Huffman block into p starting at n and
// returns the new output position.
func (f *inflater) readHuffman(p []byte, n int) int {
	for n < len(p) {
		if f.copyLen > 0 {
			n = f.copyMatch(p, n)
			continue
		}
		sym, err := f.decodeSym(f.lit)
		if err != nil {
			f.err = err
			return n
		}
		switch {
		case sym < endBlockSym:
			p[n] = byte(sym) //nolint:gosec // Literal symbols are 0..255 on this branch.
			n++
		case sym == endBlockSym:
			f.endBlock()
			return n
		default:
			if err := f.readMatch(sym, n); err != nil {
				f.err = err
				return n
			}
		}
	}
	return n
}

// readMatch decodes the length extra bits and distance of a back-reference.
func (f *inflater) readMatch(sym, n int) error {
	li := sym - firstLenSym
	if li >= len(lenBase) {
		return errInflateCorrupt
	}
	extra, err := f.take(uint(lenExtra[li]))
	if err != nil {
		return err
	}
	length := int(lenBase[li]) + extra
	ds, err := f.decodeSym(f.dist)
	if err != nil {
		return err
	}
	if ds >= len(distBase) {
		return errInflateCorrupt
	}
	extra, err = f.take(uint(distExtra[ds]))
	if err != nil {
		return err
	}
	dist := int(distBase[ds]) + extra
	if dist > n+f.histLen {
		return errInflateCorrupt
	}
	f.copyLen, f.copyDist = length, dist
	return nil
}

// copyMatch emits as much of the pending back-reference as fits in p.
func (f *inflater) copyMatch(p []byte, n int) int {
	d := f.copyDist
	for f.copyLen > 0 && n < len(p) && d > n {
		p[n] = f.hist[f.histLen-(d-n)]
		n++
		f.copyLen--
	}
	m := f.copyLen
	if m > len(p)-n {
		m = len(p) - n
	}
	if m <= 0 {
		return n
	}
	if m <= d {
		copy(p[n:n+m], p[n-d:n-d+m])
		n += m
	} else {
		for i := 0; i < m; i++ {
			p[n] = p[n-d]
			n++
		}
	}
	f.copyLen -= m
	return n
}
