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
	"fmt"
	"math"
	"reflect"
	"unsafe"

	"github.com/pequin/dnum"
)

// Column type identifiers stored in the schema file.
const (
	colTypeInt64   uint8 = 1
	colTypeUint64  uint8 = 2
	colTypeFloat64 uint8 = 3
	colTypeFloat32 uint8 = 4
	colTypeUint8   uint8 = 5
	colTypeDecimal uint8 = 6
	colTypeBool    uint8 = 7
)

// timestampWireBytes is the width of the built-in int64 system timestamp column.
const timestampWireBytes = 8

// colTypeWidth returns the wire width in bytes of one scalar of type ct, or 0
// if ct is not a known column type.
func colTypeWidth(ct uint8) uint64 {
	switch ct {
	case colTypeInt64, colTypeUint64, colTypeFloat64:
		return 8
	case colTypeFloat32:
		return 4
	case colTypeUint8, colTypeBool:
		return 1
	case colTypeDecimal:
		return 9 // the mantissa and the places
	default:
		return 0
	}
}

// colTypeSize returns the size in memory of one scalar of type ct: the
// distance between the elements of an array field.
func colTypeSize(ct uint8) uintptr {
	if ct == colTypeDecimal {
		return unsafe.Sizeof(dnum.Decimal{})
	}
	return uintptr(colTypeWidth(ct))
}

// fieldDesc describes one struct field mapped to elemCount scalar columns.
type fieldDesc struct {
	name      string
	colType   uint8
	elemCount uint32
	offset    uintptr
}

// wireBytes returns the packed width of the field in one wire row.
func (f fieldDesc) wireBytes() uint64 {
	return colTypeWidth(f.colType) * uint64(f.elemCount)
}

// structLayout is the read-only compiled description of a validated row struct.
type structLayout struct {
	structSize   uintptr
	wireRowBytes uint64
	rowBytes     int // wireRowBytes as int, bounded by 8 + 65535*9
	maxBatchRows int
	totalCols    int
	fields       []fieldDesc
}

// scalarColType maps dnum.Decimal or an allowed predeclared scalar type to its
// column type.
// It returns false for every other type, including user-defined wrapper types.
func scalarColType(rt reflect.Type) (uint8, bool) {
	if rt == reflect.TypeFor[dnum.Decimal]() {
		return colTypeDecimal, true
	}
	if rt.PkgPath() != "" {
		return 0, false
	}
	switch rt.Kind() {
	case reflect.Int64:
		return colTypeInt64, true
	case reflect.Uint64:
		return colTypeUint64, true
	case reflect.Float64:
		return colTypeFloat64, true
	case reflect.Float32:
		return colTypeFloat32, true
	case reflect.Uint8:
		return colTypeUint8, true
	case reflect.Bool:
		return colTypeBool, true
	default:
		return 0, false
	}
}

// compileLayout validates rt against the row struct rules and compiles its
// layout. maxBatchRows is left zero; it depends on the store batch size.
func compileLayout(rt reflect.Type) (*structLayout, error) {
	if rt == nil {
		return nil, fmt.Errorf("%w: row model must be a non-nil value struct", ErrInvalidSchema)
	}
	if rt.Kind() == reflect.Pointer && rt.Elem().Kind() == reflect.Struct {
		return nil, fmt.Errorf("%w: row model %s is a pointer, pass the value struct %s", ErrInvalidSchema, rt, rt.Elem())
	}
	if rt.Kind() != reflect.Struct {
		return nil, fmt.Errorf("%w: row model %s is not a struct", ErrInvalidSchema, rt)
	}
	if rt.NumField() == 0 {
		return nil, fmt.Errorf("%w: row struct %s has no fields", ErrInvalidSchema, rt)
	}
	layout := &structLayout{
		structSize:   rt.Size(),
		wireRowBytes: timestampWireBytes,
		fields:       make([]fieldDesc, 0, rt.NumField()),
	}
	for i := 0; i < rt.NumField(); i++ {
		sf := rt.Field(i)
		desc, err := compileField(rt, sf)
		if err != nil {
			return nil, err
		}
		layout.totalCols += int(desc.elemCount)
		if layout.totalCols > maxColumnsPerStore {
			return nil, fmt.Errorf("%w: row struct %s exceeds %d columns", ErrInvalidSchema, rt, maxColumnsPerStore)
		}
		layout.wireRowBytes += desc.wireBytes()
		layout.fields = append(layout.fields, desc)
	}
	layout.rowBytes = int(layout.wireRowBytes) //nolint:gosec // At most 8 + 65535*9 bytes.
	return layout, nil
}

// compileField validates one struct field and returns its descriptor.
func compileField(rt reflect.Type, sf reflect.StructField) (fieldDesc, error) {
	if sf.Anonymous {
		return fieldDesc{}, fmt.Errorf("%w: row struct %s has embedded field %s", ErrInvalidSchema, rt, sf.Name)
	}
	if !sf.IsExported() {
		return fieldDesc{}, fmt.Errorf("%w: row struct %s has unexported field %s", ErrInvalidSchema, rt, sf.Name)
	}
	if !validFieldName(sf.Name) {
		return fieldDesc{}, fmt.Errorf("%w: row struct %s field %s must be 1 to %d ASCII identifier bytes", ErrInvalidSchema, rt, sf.Name, maxColumnNameLen)
	}
	ft := sf.Type
	if ct, ok := scalarColType(ft); ok {
		return fieldDesc{name: sf.Name, colType: ct, elemCount: 1, offset: sf.Offset}, nil
	}
	switch {
	case ft.Kind() == reflect.Slice:
		return fieldDesc{}, fmt.Errorf("%w: row struct %s field %s has slice type %s, use a fixed array [N]%s", ErrInvalidSchema, rt, sf.Name, ft, ft.Elem())
	case ft.Kind() == reflect.Array && ft.Elem().Kind() == reflect.Array:
		return fieldDesc{}, fmt.Errorf("%w: row struct %s field %s has multi-dimensional array type %s", ErrInvalidSchema, rt, sf.Name, ft)
	case ft.Kind() == reflect.Array && ft.PkgPath() == "":
		ct, ok := scalarColType(ft.Elem())
		if !ok {
			return fieldDesc{}, fmt.Errorf("%w: row struct %s field %s has unsupported array element type %s", ErrInvalidSchema, rt, sf.Name, ft.Elem())
		}
		if ft.Len() < 1 || ft.Len() > maxColumnsPerStore {
			return fieldDesc{}, fmt.Errorf("%w: row struct %s field %s array length must be 1 to %d", ErrInvalidSchema, rt, sf.Name, maxColumnsPerStore)
		}
		elems := uint32(ft.Len()) //nolint:gosec // Bounded to 1..65535 just above.
		return fieldDesc{name: sf.Name, colType: ct, elemCount: elems, offset: sf.Offset}, nil
	default:
		return fieldDesc{}, fmt.Errorf("%w: row struct %s field %s has unsupported type %s, allowed are int64, uint64, float64, float32, uint8, bool, dnum.Decimal and fixed arrays of them", ErrInvalidSchema, rt, sf.Name, ft)
	}
}

// validFieldName reports whether name is a 1..255 byte ASCII identifier.
func validFieldName(name string) bool {
	if len(name) == 0 || len(name) > maxColumnNameLen {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c == '_':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// computeMaxBatchRows validates batch and segment sizes against wireRowBytes
// and returns the number of rows that fit in one batch.
func computeMaxBatchRows(wireRowBytes, batchSize, segmentSize uint64) (int, error) {
	if wireRowBytes == 0 || batchSize < wireRowBytes || batchSize > maxBatchSize {
		return 0, fmt.Errorf("batch size %d must be between row width %d and %d", batchSize, wireRowBytes, maxBatchSize)
	}
	if segmentSize < batchSize || segmentSize > maxSegmentSize {
		return 0, fmt.Errorf("segment size %d must be between batch size %d and %d", segmentSize, batchSize, maxSegmentSize)
	}
	rows := batchSize / wireRowBytes
	if rows > math.MaxUint32 {
		rows = math.MaxUint32
	}
	return int(rows), nil
}

// matchStoreSchema reports ErrSchemaMismatch unless layout has exactly the
// fields of the on-disk store definition in the same order.
func matchStoreSchema(onDisk storeSchema, layout *structLayout) error {
	if len(onDisk.fields) != len(layout.fields) {
		return fmt.Errorf("%w: store %s has %d fields, row struct has %d", ErrSchemaMismatch, onDisk.name, len(onDisk.fields), len(layout.fields))
	}
	for i, want := range onDisk.fields {
		got := layout.fields[i]
		if got.name != want.name || got.colType != want.colType || got.elemCount != want.elemCount {
			return fmt.Errorf("%w: store %s field %d is %s, row struct has %s", ErrSchemaMismatch, onDisk.name, i, describeField(want), describeField(got))
		}
	}
	return nil
}

// describeField renders a field as "Name [N]type" for error messages.
func describeField(f fieldDesc) string {
	names := [...]string{"invalid", "int64", "uint64", "float64", "float32", "uint8", "dnum.Decimal", "bool"}
	typeName := names[0]
	if int(f.colType) < len(names) {
		typeName = names[f.colType]
	}
	if f.elemCount == 1 {
		return f.name + " " + typeName
	}
	return fmt.Sprintf("%s [%d]%s", f.name, f.elemCount, typeName)
}
