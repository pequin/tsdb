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
	"errors"
	"io"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
)

const maxCheckInflateBytes = 4 << 20

var (
	errInflateLimit   = errors.New("output limit exceeded")
	validResetDeflate = []byte{0x01, 0x03, 0x00, 0xFC, 0xFF, 'o', 'k', '!'}
)

func stdDeflate(t testing.TB, data []byte, level int, dict []byte, chunks int) []byte {
	t.Helper()
	var buf bytes.Buffer
	var fw *flate.Writer
	var err error
	if dict != nil {
		fw, err = flate.NewWriterDict(&buf, level, dict)
	} else {
		fw, err = flate.NewWriter(&buf, level)
	}
	if err != nil {
		t.Fatalf("flate writer: %v", err)
	}
	step := len(data)/chunks + 1
	for off := 0; off < len(data); off += step {
		end := min(off+step, len(data))
		if _, err := fw.Write(data[off:end]); err != nil {
			t.Fatalf("deflate write: %v", err)
		}
		if chunks > 1 {
			if err := fw.Flush(); err != nil {
				t.Fatalf("deflate flush: %v", err)
			}
		}
	}
	if err := fw.Close(); err != nil {
		t.Fatalf("deflate close: %v", err)
	}
	return buf.Bytes()
}

func inflateCorpus() map[string][]byte {
	rng := rand.New(rand.NewPCG(11, 12))
	random := make([]byte, 200_000)
	for i := range random {
		random[i] = byte(rng.UintN(256))
	}
	skewed := make([]byte, 120_000)
	for i := range skewed {
		// Geometric-like distribution produces long dynamic Huffman codes.
		v := 0
		for v < 255 && rng.UintN(4) != 0 {
			v++
		}
		skewed[i] = byte(v)
	}
	text := []byte(strings.Repeat("the quick brown fox jumps over the lazy dog 0123456789 ", 5000))
	mixed := append(append(append([]byte(nil), text[:70_000]...), random[:50_000]...), make([]byte, 90_000)...)
	return map[string][]byte{
		"empty":  {},
		"single": {42},
		"zeros":  make([]byte, 256<<10),
		"random": random,
		"skewed": skewed,
		"text":   text,
		"mixed":  mixed,
	}
}

func readAllInflater(f *inflater, bufSize int, limit int) ([]byte, error) {
	var out []byte
	buf := make([]byte, bufSize)
	for {
		n, err := f.Read(buf)
		out = append(out, buf[:n]...)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		if len(out) > limit {
			return out, errInflateLimit
		}
	}
}

func TestInflateMatchesStandardLibrary(t *testing.T) {
	levels := []int{flate.HuffmanOnly, flate.NoCompression, flate.BestSpeed, 2, 4, flate.DefaultCompression, 7, flate.BestCompression}
	f := newInflater()
	for name, data := range inflateCorpus() {
		for _, level := range levels {
			for _, chunks := range []int{1, 5} {
				comp := stdDeflate(t, data, level, nil, chunks)
				for _, bufSize := range []int{1, 7, 4093, len(data) + 1} {
					if (bufSize == 1 && len(data) > 20_000) || (bufSize == 7 && len(data) > 70_000) {
						continue
					}
					var src bytes.Reader
					src.Reset(comp)
					if err := f.Reset(&src, nil); err != nil {
						t.Fatalf("reset: %v", err)
					}
					got, err := readAllInflater(f, bufSize, len(data)+1)
					if err != nil {
						t.Fatalf("%s level %d chunks %d buf %d: %v", name, level, chunks, bufSize, err)
					}
					if !bytes.Equal(got, data) {
						t.Fatalf("%s level %d chunks %d buf %d: output mismatch", name, level, chunks, bufSize)
					}
					if src.Len() != 0 {
						t.Fatalf("%s level %d: %d unread source bytes", name, level, src.Len())
					}
				}
			}
		}
	}
}

func TestInflateDictionary(t *testing.T) {
	dict := []byte(strings.Repeat("dictionary-prefix-", 3000))
	data := []byte(strings.Repeat("dictionary-prefix-payload-", 2000))
	comp := stdDeflate(t, data, flate.BestCompression, dict, 1)
	f := newInflater()
	var src bytes.Reader
	src.Reset(comp)
	if err := f.Reset(&src, dict); err != nil {
		t.Fatalf("reset: %v", err)
	}
	got, err := readAllInflater(f, 1000, len(data)+1)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("dictionary stream mismatch: %v", err)
	}
}

func TestInflateStopsAtStreamEnd(t *testing.T) {
	data := []byte(strings.Repeat("abc", 1000))
	comp := stdDeflate(t, data, flate.DefaultCompression, nil, 1)
	withTail := append(append([]byte(nil), comp...), 1, 2, 3)
	f := newInflater()
	var src bytes.Reader
	src.Reset(withTail)
	if err := f.Reset(&src, nil); err != nil {
		t.Fatalf("reset: %v", err)
	}
	got, err := readAllInflater(f, len(data), len(data)+1)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("stream mismatch: %v", err)
	}
	if src.Len() != 3 {
		t.Fatalf("inflater consumed trailing bytes: %d left, want 3", src.Len())
	}
	if n, err := f.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read after end = (%d, %v), want (0, EOF)", n, err)
	}
}

func TestInflateRejectsBadInput(t *testing.T) {
	f := newInflater()
	if _, err := f.Read(make([]byte, 1)); err == nil {
		t.Fatal("read before reset succeeded")
	}
	if err := f.Reset(strings.NewReader("x"), nil); err != nil {
		t.Fatalf("strings.Reader implements io.ByteReader: %v", err)
	}
	if err := f.Reset(io.MultiReader(), nil); !errors.Is(err, errInflateSource) {
		t.Fatalf("reset with plain reader: %v", err)
	}
	bad := map[string][]byte{
		"reserved block type": {0x07},
		"stored nlen":         {0x01, 0x05, 0x00, 0x00, 0x00},
		"truncated stored":    {0x01, 0x05, 0x00, 0xFA, 0xFF, 'a'},
		"empty input":         {},
	}
	for name, in := range bad {
		var src bytes.Reader
		src.Reset(in)
		if err := f.Reset(&src, nil); err != nil {
			t.Fatalf("reset: %v", err)
		}
		if _, err := readAllInflater(f, 64, 1<<20); err == nil {
			t.Fatalf("%s: expected error", name)
		}
	}
}

func readAllStdFlate(src *bytes.Reader, dict []byte, limit int) (out []byte, exceeded bool, err error) {
	var fr io.ReadCloser
	if len(dict) > 0 {
		fr = flate.NewReaderDict(src, dict)
	} else {
		fr = flate.NewReader(src)
	}
	defer func() { _ = fr.Close() }()
	buf := make([]byte, 4096)
	for {
		n, rerr := fr.Read(buf)
		out = append(out, buf[:n]...)
		if len(out) > limit {
			return out, true, nil
		}
		if errors.Is(rerr, io.EOF) {
			return out, false, nil
		}
		if rerr != nil {
			return out, false, rerr
		}
	}
}

// checkInflateAgainstStd decodes in with both decoders, enforcing bidirectional
// acceptance, byte-for-byte output parity, exact unread trailing byte counts
// within maxCheckInflateBytes, and clean Reset reuse afterward.
func checkInflateAgainstStd(t *testing.T, f *inflater, in []byte) {
	t.Helper()
	checkInflateDifferential(t, f, in, nil, 4096, maxCheckInflateBytes)
}

func checkInflateDifferential(t *testing.T, f *inflater, in, dict []byte, chunkSize, limit int) {
	t.Helper()
	var src bytes.Reader
	src.Reset(in)
	if err := f.Reset(&src, dict); err != nil {
		t.Fatalf("reset: %v", err)
	}
	got, err := readAllInflater(f, chunkSize, limit)

	var stdSrc bytes.Reader
	stdSrc.Reset(in)
	want, stdExceeded, stdErr := readAllStdFlate(&stdSrc, dict, limit)

	switch {
	case errors.Is(err, errInflateLimit) || stdExceeded:
		if err != nil && !errors.Is(err, errInflateLimit) {
			t.Fatalf("inflater failed on stream exceeding limit: %v", err)
		}
		if stdErr != nil {
			t.Fatalf("inflater exceeded limit on invalid stream (std err %v)", stdErr)
		}
	case err == nil:
		if stdErr != nil {
			t.Fatalf("inflater accepted stream rejected by standard library: %v", stdErr)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("accepted stream differs from standard library (got %d bytes, want %d)", len(got), len(want))
		}
		if src.Len() != stdSrc.Len() {
			t.Fatalf("unread trailing byte mismatch: got %d, want %d", src.Len(), stdSrc.Len())
		}
	default:
		if stdErr == nil {
			t.Fatalf("inflater rejected valid stream (%d output bytes): %v", len(want), err)
		}
	}

	src.Reset(validResetDeflate)
	if rerr := f.Reset(&src, nil); rerr != nil {
		t.Fatalf("post-check reset: %v", rerr)
	}
	recovered, rerr := readAllInflater(f, 16, 16)
	if rerr != nil || string(recovered) != "ok!" || src.Len() != 0 {
		t.Fatalf("post-check decode = (%q, %v, left %d)", recovered, rerr, src.Len())
	}
}

func TestInflateMutationsNeverPanic(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	f := newInflater()
	corpus := inflateCorpus()
	seeds := [][]byte{
		stdDeflate(t, corpus["text"][:20_000], flate.DefaultCompression, nil, 1),
		stdDeflate(t, corpus["skewed"][:20_000], flate.BestCompression, nil, 1),
		stdDeflate(t, corpus["random"][:5_000], flate.HuffmanOnly, nil, 2),
		stdDeflate(t, corpus["mixed"][:30_000], flate.BestSpeed, nil, 3),
	}
	for iter := 0; iter < 3000; iter++ {
		seed := seeds[iter%len(seeds)]
		in := append([]byte(nil), seed...)
		switch iter % 3 {
		case 0:
			for k := 0; k < 1+rng.IntN(4); k++ {
				in[rng.IntN(len(in))] ^= byte(1 << rng.UintN(8))
			}
		case 1:
			in = in[:rng.IntN(len(in))]
		default:
			in = make([]byte, rng.IntN(256))
			for i := range in {
				in[i] = byte(rng.UintN(256))
			}
		}
		checkInflateAgainstStd(t, f, in)
	}
}

func FuzzInflate(f *testing.F) {
	f.Add([]byte{0x03, 0x00})
	f.Add([]byte{0x01, 0x00, 0x00, 0xFF, 0xFF})
	f.Add(stdDeflate(f, []byte(strings.Repeat("fuzz seed ", 200)), flate.BestCompression, nil, 1))
	pool := sync.Pool{New: func() any { return newInflater() }}
	f.Fuzz(func(t *testing.T, in []byte) {
		inf, _ := pool.Get().(*inflater)
		defer pool.Put(inf)
		checkInflateAgainstStd(t, inf, in)
	})
}

func TestInflateZeroAllocs(t *testing.T) {
	data := inflateCorpus()["skewed"]
	comp := stdDeflate(t, data, flate.DefaultCompression, nil, 1)
	f := newInflater()
	out := make([]byte, len(data))
	var probe [1]byte
	var src bytes.Reader
	run := func() {
		src.Reset(comp)
		if err := f.Reset(&src, nil); err != nil {
			t.Fatalf("reset: %v", err)
		}
		if _, err := io.ReadFull(f, out); err != nil {
			t.Fatalf("read: %v", err)
		}
		if n, err := f.Read(probe[:]); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("probe = (%d, %v)", n, err)
		}
	}
	run()
	if allocs := testing.AllocsPerRun(10, run); allocs != 0 {
		t.Fatalf("inflate allocates %.1f times per stream, want 0", allocs)
	}
	if !bytes.Equal(out, data) {
		t.Fatal("output mismatch")
	}
}
