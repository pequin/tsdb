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
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
)

// storeSchema is the persisted definition of one store.
type storeSchema struct {
	name        string
	codec       uint8
	batchSize   uint64
	segmentSize uint64
	fields      []fieldDesc // offsets are not persisted and stay zero
}

// wireRowBytes returns the packed width of one row including the timestamp.
func (s *storeSchema) wireRowBytes() uint64 {
	n := uint64(timestampWireBytes)
	for _, f := range s.fields {
		n += f.wireBytes()
	}
	return n
}

// validateStoreName enforces 1..64 bytes of [a-z0-9_-] starting with [a-z0-9]
// and rejects device names reserved by Windows, so every database can be
// created and opened on every supported operating system.
func validateStoreName(name string) error {
	if len(name) == 0 || len(name) > maxStoreNameLen {
		return fmt.Errorf("%w: store name %q must be 1 to %d bytes", ErrInvalidSchema, name, maxStoreNameLen)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case (c == '_' || c == '-') && i > 0:
		default:
			return fmt.Errorf("%w: store name %q must match [a-z0-9][a-z0-9_-]*", ErrInvalidSchema, name)
		}
	}
	if reservedDeviceName(name) {
		return fmt.Errorf("%w: store name %q is a reserved Windows device name", ErrInvalidSchema, name)
	}
	return nil
}

// reservedDeviceName reports whether name is a Windows device name (CON, PRN,
// AUX, NUL, COM0..COM9, LPT0..LPT9) in the lowercase form store names use.
func reservedDeviceName(name string) bool {
	switch name {
	case "con", "prn", "aux", "nul":
		return true
	}
	return len(name) == 4 && (name[:3] == "com" || name[:3] == "lpt") && name[3] >= '0' && name[3] <= '9'
}

// encodeSchema serializes stores into the binary schema file format,
// grouping consecutive fields of the same column type into runs.
func encodeSchema(stores []storeSchema) ([]byte, error) {
	if len(stores) == 0 || len(stores) > maxStoresPerDB {
		return nil, fmt.Errorf("%w: database must define 1 to %d stores", ErrInvalidSchema, maxStoresPerDB)
	}
	buf := make([]byte, 0, 256)
	buf = append(buf, schemaMagic[:]...)
	buf = append(buf, schemaVersion)
	buf = binary.LittleEndian.AppendUint16(buf, uint16(len(stores))) //nolint:gosec // Checked to be 1..4096 above.
	for i := range stores {
		s := &stores[i]
		if len(s.fields) == 0 || len(s.fields) > maxColumnsPerStore {
			return nil, fmt.Errorf("%w: store %s must define 1 to %d fields", ErrInvalidSchema, s.name, maxColumnsPerStore)
		}
		buf = append(buf, uint8(len(s.name))) //nolint:gosec // Store names are validated to 1..64 bytes.
		buf = append(buf, s.name...)
		buf = append(buf, s.codec)
		buf = binary.LittleEndian.AppendUint64(buf, s.batchSize)
		buf = binary.LittleEndian.AppendUint64(buf, s.segmentSize)
		runs := typeRuns(s.fields)
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(runs))) //nolint:gosec // At most one run per field, checked to be <= 65535.
		for _, run := range runs {
			buf = append(buf, run[0].colType)
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(run))) //nolint:gosec // A run never exceeds the field count (<= 65535).
			for _, f := range run {
				buf = append(buf, uint8(len(f.name))) //nolint:gosec // Field names are validated to 1..255 bytes.
				buf = append(buf, f.name...)
				buf = binary.LittleEndian.AppendUint32(buf, f.elemCount)
			}
		}
	}
	return binary.LittleEndian.AppendUint32(buf, crc32.ChecksumIEEE(buf)), nil
}

// typeRuns splits fields into maximal runs of consecutive equal column types.
func typeRuns(fields []fieldDesc) [][]fieldDesc {
	var runs [][]fieldDesc
	start := 0
	for i := 1; i <= len(fields); i++ {
		if i == len(fields) || fields[i].colType != fields[start].colType {
			runs = append(runs, fields[start:i])
			start = i
		}
	}
	return runs
}

// schemaDecoder is a bounds-checked little-endian cursor over schema bytes.
type schemaDecoder struct {
	b   []byte
	pos int
	err bool
}

func (d *schemaDecoder) take(n int) []byte {
	if d.err || n < 0 || len(d.b)-d.pos < n {
		d.err = true
		return nil
	}
	out := d.b[d.pos : d.pos+n]
	d.pos += n
	return out
}

func (d *schemaDecoder) u8() uint8 {
	if b := d.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (d *schemaDecoder) u16() uint16 {
	if b := d.take(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}

func (d *schemaDecoder) u32() uint32 {
	if b := d.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (d *schemaDecoder) u64() uint64 {
	if b := d.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

// corruptSchema wraps a schema integrity failure in ErrCorruptDatabase.
func corruptSchema(format string, args ...any) error {
	return fmt.Errorf("%w: schema file: "+format, append([]any{ErrCorruptDatabase}, args...)...)
}

// decodeSchema parses and validates schema file bytes.
func decodeSchema(b []byte) ([]storeSchema, error) {
	if len(b) < len(schemaMagic)+1+2+4 {
		return nil, corruptSchema("truncated")
	}
	body := b[:len(b)-4]
	if crc32.ChecksumIEEE(body) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
		return nil, corruptSchema("checksum mismatch")
	}
	d := &schemaDecoder{b: body}
	if string(d.take(len(schemaMagic))) != string(schemaMagic[:]) {
		return nil, corruptSchema("bad magic")
	}
	if v := d.u8(); v != schemaVersion {
		return nil, corruptSchema("unsupported version %d", v)
	}
	count := int(d.u16())
	if count < 1 || count > maxStoresPerDB {
		return nil, corruptSchema("invalid store count %d", count)
	}
	stores := make([]storeSchema, 0, count)
	seen := make(map[string]bool, count)
	for i := 0; i < count; i++ {
		s, err := decodeStore(d)
		if err != nil {
			return nil, err
		}
		if seen[s.name] {
			return nil, corruptSchema("duplicate store %s", s.name)
		}
		seen[s.name] = true
		stores = append(stores, s)
	}
	if d.err {
		return nil, corruptSchema("truncated")
	}
	if d.pos != len(body) {
		return nil, corruptSchema("trailing bytes")
	}
	return stores, nil
}

// decodeStore parses and validates one store definition.
func decodeStore(d *schemaDecoder) (storeSchema, error) {
	var s storeSchema
	s.name = string(d.take(int(d.u8())))
	s.codec = d.u8()
	s.batchSize = d.u64()
	s.segmentSize = d.u64()
	runCount := int(d.u16())
	if d.err {
		return s, corruptSchema("truncated")
	}
	if validateStoreName(s.name) != nil {
		return s, corruptSchema("invalid store name %q", s.name)
	}
	if s.codec != codecFlate {
		return s, corruptSchema("store %s has unsupported codec %d", s.name, s.codec)
	}
	if runCount < 1 {
		return s, corruptSchema("store %s has no columns", s.name)
	}
	seen := make(map[string]bool)
	totalCols := 0
	for r := 0; r < runCount; r++ {
		ct := d.u8()
		fieldCount := int(d.u16())
		if d.err {
			return s, corruptSchema("truncated")
		}
		if colTypeWidth(ct) == 0 || fieldCount < 1 {
			return s, corruptSchema("store %s has invalid column run", s.name)
		}
		for f := 0; f < fieldCount; f++ {
			name := string(d.take(int(d.u8())))
			elems := d.u32()
			if d.err {
				return s, corruptSchema("truncated")
			}
			if !validFieldName(name) || seen[name] || elems < 1 || elems > maxColumnsPerStore {
				return s, corruptSchema("store %s has invalid field %q", s.name, name)
			}
			seen[name] = true
			totalCols += int(elems)
			if totalCols > maxColumnsPerStore {
				return s, corruptSchema("store %s exceeds %d columns", s.name, maxColumnsPerStore)
			}
			s.fields = append(s.fields, fieldDesc{name: name, colType: ct, elemCount: elems})
		}
	}
	if _, err := computeMaxBatchRows(s.wireRowBytes(), s.batchSize, s.segmentSize); err != nil {
		return s, corruptSchema("store %s: %v", s.name, err)
	}
	return s, nil
}

// stageSchemaTempFile writes and fsyncs <dir>/schema.tmp before store
// directories are created or committed.
func stageSchemaTempFile(dir string, data []byte) error {
	tmp := filepath.Join(dir, schemaTempFileName)
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644) //nolint:gosec // The schema file is world-readable by design (0o644).
	if err != nil {
		return fmt.Errorf("tsdb: create schema temp file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close() // The write error is the meaningful one.
		return fmt.Errorf("tsdb: write schema temp file: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close() // The sync error is the meaningful one.
		return fmt.Errorf("tsdb: sync schema temp file: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("tsdb: close schema temp file: %w", err)
	}
	return nil
}

// commitSchemaTempFile atomically publishes <dir>/schema.tmp as <dir>/schema
// and fsyncs the parent directory.
func commitSchemaTempFile(dir string) error {
	tmp := filepath.Join(dir, schemaTempFileName)
	if err := os.Rename(tmp, filepath.Join(dir, schemaFileName)); err != nil {
		return fmt.Errorf("tsdb: rename schema file: %w", err)
	}
	return syncDir(dir)
}

// writeSchemaFileAtomic durably replaces <dir>/schema with data via
// schema.tmp, fsync, close, and rename.
func writeSchemaFileAtomic(dir string, data []byte) error {
	if err := stageSchemaTempFile(dir, data); err != nil {
		return err
	}
	return commitSchemaTempFile(dir)
}

// readSchemaFile loads and validates <dir>/schema.
func readSchemaFile(dir string) ([]storeSchema, error) {
	b, err := os.ReadFile(filepath.Join(dir, schemaFileName)) //nolint:gosec // The caller chooses the database location.
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return nil, fmt.Errorf("tsdb: read schema file: %w", err)
	}
	return decodeSchema(b)
}

// syncDir fsyncs a directory so renames and file creations inside it are
// durable. Windows does not support fsync on directory handles.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir) //nolint:gosec // Internal database or store directory path.
	if err != nil {
		return fmt.Errorf("tsdb: open directory for sync: %w", err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil && !errors.Is(syncErr, syscall.EINVAL) && !errors.Is(syncErr, errors.ErrUnsupported) {
		return fmt.Errorf("tsdb: sync directory: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("tsdb: close directory: %w", closeErr)
	}
	return nil
}
