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
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func testStores() []storeSchema {
	return []storeSchema{
		{
			name: "trades", codec: codecFlate, batchSize: MB, segmentSize: 64 * MB,
			fields: []fieldDesc{
				{name: "Price", colType: colTypeFloat64, elemCount: 1},
				{name: "Amount", colType: colTypeFloat64, elemCount: 1},
				{name: "Side", colType: colTypeUint8, elemCount: 1},
				{name: "Book", colType: colTypeFloat32, elemCount: 20},
				{name: "Depth", colType: colTypeFloat32, elemCount: 3},
				{name: "ID", colType: colTypeUint64, elemCount: 1},
			},
		},
		{
			name: "book_l2-0", codec: codecFlate, batchSize: 4 * KB, segmentSize: 4 * KB,
			fields: []fieldDesc{
				{name: "Seq", colType: colTypeInt64, elemCount: 1},
				{name: "Exact", colType: colTypeDecimal, elemCount: 2},
				{name: "Snapshot", colType: colTypeBool, elemCount: 1},
			},
		},
	}
}

func TestValidateStoreName(t *testing.T) {
	for _, ok := range []string{"trades", "0", "a_b-c", strings.Repeat("a", maxStoreNameLen), "cons", "nul1", "com", "com10", "lpt_1", "auxiliary"} {
		if err := validateStoreName(ok); err != nil {
			t.Fatalf("%q: unexpected error %v", ok, err)
		}
	}
	for _, bad := range []string{"", "Trades", "-bad", "_bad", "a/b", "a\\b", ".hidden", "..", "a b", "caf\u00e9", strings.Repeat("a", maxStoreNameLen+1),
		"con", "prn", "aux", "nul", "com0", "com1", "com9", "lpt0", "lpt1", "lpt9"} {
		if err := validateStoreName(bad); !errors.Is(err, ErrInvalidSchema) {
			t.Fatalf("%q: err = %v, want ErrInvalidSchema", bad, err)
		}
	}
}

func TestSchemaRoundTrip(t *testing.T) {
	stores := testStores()
	data, err := encodeSchema(stores)
	if err != nil {
		t.Fatalf("encodeSchema: %v", err)
	}
	got, err := decodeSchema(data)
	if err != nil {
		t.Fatalf("decodeSchema: %v", err)
	}
	if !reflect.DeepEqual(got, stores) {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, stores)
	}
}

func TestSchemaTypeRunCompaction(t *testing.T) {
	stores := testStores()[:1]
	data, err := encodeSchema(stores)
	if err != nil {
		t.Fatalf("encodeSchema: %v", err)
	}
	// magic(4) + version(1) + storeCount(2) + nameLen(1) + name + codec(1) + batch(8) + segment(8).
	pos := 4 + 1 + 2 + 1 + len(stores[0].name) + 1 + 8 + 8
	runCount := binary.LittleEndian.Uint16(data[pos:])
	if runCount != 4 {
		t.Fatalf("runCount = %d, want 4 (float64, uint8, float32, uint64)", runCount)
	}
	pos += 2
	wantRuns := []struct {
		colType uint8
		fields  uint16
	}{{colTypeFloat64, 2}, {colTypeUint8, 1}, {colTypeFloat32, 2}, {colTypeUint64, 1}}
	fi := 0
	for _, want := range wantRuns {
		if data[pos] != want.colType || binary.LittleEndian.Uint16(data[pos+1:]) != want.fields {
			t.Fatalf("run at %d = (%d, %d), want (%d, %d)", pos, data[pos], binary.LittleEndian.Uint16(data[pos+1:]), want.colType, want.fields)
		}
		pos += 3
		for k := 0; k < int(want.fields); k++ {
			pos += 1 + len(stores[0].fields[fi].name) + 4
			fi++
		}
	}
	if pos+4 != len(data) {
		t.Fatalf("unexpected encoded length %d, parsed %d", len(data), pos+4)
	}
}

func TestEncodeSchemaRejects(t *testing.T) {
	if _, err := encodeSchema(nil); !errors.Is(err, ErrInvalidSchema) {
		t.Fatalf("empty: err = %v", err)
	}
	s := testStores()[:1]
	s[0].fields = nil
	if _, err := encodeSchema(s); !errors.Is(err, ErrInvalidSchema) {
		t.Fatalf("no fields: err = %v", err)
	}
}

// reseal recomputes the trailing checksum after a deliberate body mutation.
func reseal(b []byte) []byte {
	binary.LittleEndian.PutUint32(b[len(b)-4:], crc32.ChecksumIEEE(b[:len(b)-4]))
	return b
}

func TestDecodeSchemaCorruption(t *testing.T) {
	good, err := encodeSchema(testStores())
	if err != nil {
		t.Fatalf("encodeSchema: %v", err)
	}
	nameOff := 4 + 1 + 2 + 1
	codecOff := nameOff + len("trades")
	batchOff := codecOff + 1
	cases := map[string]func([]byte) []byte{
		"crc flip":      func(b []byte) []byte { b[len(b)-1] ^= 0xFF; return b },
		"body flip":     func(b []byte) []byte { b[10] ^= 0x01; return b },
		"bad magic":     func(b []byte) []byte { b[0] = 'X'; return reseal(b) },
		"bad version":   func(b []byte) []byte { b[4] = 2; return reseal(b) },
		"zero stores":   func(b []byte) []byte { binary.LittleEndian.PutUint16(b[5:], 0); return reseal(b) },
		"bad codec":     func(b []byte) []byte { b[codecOff] = 7; return reseal(b) },
		"none codec":    func(b []byte) []byte { b[codecOff] = codecNone; return reseal(b) },
		"bad name":      func(b []byte) []byte { b[nameOff] = 'T'; return reseal(b) },
		"bad batch":     func(b []byte) []byte { binary.LittleEndian.PutUint64(b[batchOff:], 1); return reseal(b) },
		"truncated":     func(b []byte) []byte { return reseal(append([]byte(nil), b[:len(b)-12]...)) },
		"trailing":      func(b []byte) []byte { return reseal(append(append([]byte(nil), b[:len(b)-4]...), 0, 0, 0, 0, 0)) },
		"tiny":          func(b []byte) []byte { return b[:3] },
		"extra store":   func(b []byte) []byte { binary.LittleEndian.PutUint16(b[5:], 3); return reseal(b) },
		"empty payload": func([]byte) []byte { return nil },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			b := mutate(append([]byte(nil), good...))
			if _, err := decodeSchema(b); !errors.Is(err, ErrCorruptDatabase) {
				t.Fatalf("err = %v, want ErrCorruptDatabase", err)
			}
		})
	}
}

func TestWriteSchemaFileAtomic(t *testing.T) {
	dir := t.TempDir()
	data, err := encodeSchema(testStores())
	if err != nil {
		t.Fatalf("encodeSchema: %v", err)
	}
	if err := writeSchemaFileAtomic(dir, data); err != nil {
		t.Fatalf("writeSchemaFileAtomic: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, schemaTempFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temp file still present: %v", err)
	}
	got, err := readSchemaFile(dir)
	if err != nil {
		t.Fatalf("readSchemaFile: %v", err)
	}
	if !reflect.DeepEqual(got, testStores()) {
		t.Fatalf("persisted schema mismatch")
	}
	if _, err := readSchemaFile(t.TempDir()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing schema err = %v, want ErrNotFound", err)
	}
}
