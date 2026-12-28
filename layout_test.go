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
	"errors"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/pequin/dnum"
)

type layoutTrade struct {
	Price  float64
	Amount float64
	Side   uint8
	ID     uint64
	Seq    int64
	Book   [4]float32
	Flags  [3]byte
	Exact  dnum.Decimal
	Levels [2]dnum.Decimal
	Buy    bool
	Marks  [2]bool
}

type layoutEmpty struct{}

type layoutUnexported struct {
	Price float64
	qty   float64
}

type layoutBlank struct {
	Price float64
	_     [4]byte
}

type layoutInner struct {
	A float64
}

type layoutEmbedded struct {
	layoutInner
	B float64
}

type layoutString struct{ S string }
type layoutSlice struct{ S []float64 }
type layoutMulti struct{ M [2][3]float64 }
type layoutInt struct{ I int }
type layoutInt32 struct{ I int32 }
type layoutUint32 struct{ U uint32 }
type layoutPointer struct{ P *float64 }
type layoutMap struct{ M map[string]float64 }
type layoutNested struct{ N layoutInner }
type layoutZeroArray struct{ Z [0]float64 }

type myFloat float64

type layoutCustom struct{ F myFloat }
type layoutCustomArray struct{ F [2]myFloat }

type myVec [2]float64

type layoutNamedArray struct{ V myVec }

type myBool bool
type myDecimal dnum.Decimal

type layoutCustomBool struct{ B myBool }
type layoutCustomDecimal struct{ D myDecimal }
type layoutDecimalPointer struct{ D *dnum.Decimal }
type layoutDecimalSlice struct{ D []dnum.Decimal }

type layoutTooWide struct {
	A [40000]uint8
	B [30000]uint8
}

func TestCompileLayoutValid(t *testing.T) {
	l, err := compileLayout(reflect.TypeFor[layoutTrade]())
	if err != nil {
		t.Fatalf("compileLayout: %v", err)
	}
	var zero layoutTrade
	if l.structSize != unsafe.Sizeof(zero) {
		t.Fatalf("structSize = %d, want %d", l.structSize, unsafe.Sizeof(zero))
	}
	wantWire := uint64(8 + 8 + 8 + 1 + 8 + 8 + 16 + 3 + 9 + 18 + 1 + 2)
	if l.wireRowBytes != wantWire {
		t.Fatalf("wireRowBytes = %d, want %d", l.wireRowBytes, wantWire)
	}
	if l.totalCols != 1+1+1+1+1+4+3+1+2+1+2 {
		t.Fatalf("totalCols = %d", l.totalCols)
	}
	want := []fieldDesc{
		{name: "Price", colType: colTypeFloat64, elemCount: 1, offset: unsafe.Offsetof(zero.Price)},
		{name: "Amount", colType: colTypeFloat64, elemCount: 1, offset: unsafe.Offsetof(zero.Amount)},
		{name: "Side", colType: colTypeUint8, elemCount: 1, offset: unsafe.Offsetof(zero.Side)},
		{name: "ID", colType: colTypeUint64, elemCount: 1, offset: unsafe.Offsetof(zero.ID)},
		{name: "Seq", colType: colTypeInt64, elemCount: 1, offset: unsafe.Offsetof(zero.Seq)},
		{name: "Book", colType: colTypeFloat32, elemCount: 4, offset: unsafe.Offsetof(zero.Book)},
		{name: "Flags", colType: colTypeUint8, elemCount: 3, offset: unsafe.Offsetof(zero.Flags)},
		{name: "Exact", colType: colTypeDecimal, elemCount: 1, offset: unsafe.Offsetof(zero.Exact)},
		{name: "Levels", colType: colTypeDecimal, elemCount: 2, offset: unsafe.Offsetof(zero.Levels)},
		{name: "Buy", colType: colTypeBool, elemCount: 1, offset: unsafe.Offsetof(zero.Buy)},
		{name: "Marks", colType: colTypeBool, elemCount: 2, offset: unsafe.Offsetof(zero.Marks)},
	}
	if !reflect.DeepEqual(l.fields, want) {
		t.Fatalf("fields = %+v, want %+v", l.fields, want)
	}
}

func TestCompileLayoutRejects(t *testing.T) {
	if (layoutUnexported{qty: 1}).qty != 1 {
		t.Fatal("unexpected fixture value")
	}
	tests := []struct {
		name string
		rt   reflect.Type
		hint string
	}{
		{name: "nil", rt: reflect.TypeOf(nil), hint: "non-nil"},
		{name: "pointer", rt: reflect.TypeOf(&layoutTrade{}), hint: "pass the value struct"},
		{name: "primitive", rt: reflect.TypeFor[float64](), hint: "not a struct"},
		{name: "slice model", rt: reflect.TypeFor[[]layoutTrade](), hint: "not a struct"},
		{name: "empty", rt: reflect.TypeFor[layoutEmpty](), hint: "no fields"},
		{name: "unexported", rt: reflect.TypeFor[layoutUnexported](), hint: "unexported"},
		{name: "blank", rt: reflect.TypeFor[layoutBlank](), hint: "unexported"},
		{name: "embedded", rt: reflect.TypeFor[layoutEmbedded](), hint: "embedded"},
		{name: "string", rt: reflect.TypeFor[layoutString](), hint: "unsupported type string"},
		{name: "slice", rt: reflect.TypeFor[layoutSlice](), hint: "[N]float64"},
		{name: "multi-dimensional", rt: reflect.TypeFor[layoutMulti](), hint: "multi-dimensional"},
		{name: "int", rt: reflect.TypeFor[layoutInt](), hint: "unsupported type int"},
		{name: "custom bool", rt: reflect.TypeFor[layoutCustomBool](), hint: "myBool"},
		{name: "custom decimal", rt: reflect.TypeFor[layoutCustomDecimal](), hint: "myDecimal"},
		{name: "decimal pointer", rt: reflect.TypeFor[layoutDecimalPointer](), hint: "*dnum.Decimal"},
		{name: "decimal slice", rt: reflect.TypeFor[layoutDecimalSlice](), hint: "[N]dnum.Decimal"},
		{name: "int32", rt: reflect.TypeFor[layoutInt32](), hint: "int32"},
		{name: "uint32", rt: reflect.TypeFor[layoutUint32](), hint: "uint32"},
		{name: "pointer field", rt: reflect.TypeFor[layoutPointer](), hint: "*float64"},
		{name: "map", rt: reflect.TypeFor[layoutMap](), hint: "map"},
		{name: "nested struct", rt: reflect.TypeFor[layoutNested](), hint: "layoutInner"},
		{name: "custom scalar", rt: reflect.TypeFor[layoutCustom](), hint: "myFloat"},
		{name: "custom array element", rt: reflect.TypeFor[layoutCustomArray](), hint: "myFloat"},
		{name: "named array", rt: reflect.TypeFor[layoutNamedArray](), hint: "myVec"},
		{name: "zero array", rt: reflect.TypeFor[layoutZeroArray](), hint: "array length"},
		{name: "too wide", rt: reflect.TypeFor[layoutTooWide](), hint: "columns"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := compileLayout(tc.rt)
			if !errors.Is(err, ErrInvalidSchema) {
				t.Fatalf("err = %v, want ErrInvalidSchema", err)
			}
			if !strings.Contains(err.Error(), tc.hint) {
				t.Fatalf("err %q does not contain %q", err, tc.hint)
			}
		})
	}
}

func TestValidFieldName(t *testing.T) {
	if !validFieldName("Price_2") || validFieldName("") || validFieldName("9x") || validFieldName("Prix\u00e9") {
		t.Fatal("unexpected field name validation result")
	}
	if validFieldName(strings.Repeat("A", maxColumnNameLen+1)) || !validFieldName(strings.Repeat("A", maxColumnNameLen)) {
		t.Fatal("unexpected field name length validation result")
	}
}

func TestComputeMaxBatchRows(t *testing.T) {
	rows, err := computeMaxBatchRows(32, 1000, 4000)
	if err != nil || rows != 31 {
		t.Fatalf("rows = %d, err = %v", rows, err)
	}
	if rows, err := computeMaxBatchRows(32, 32, 32); err != nil || rows != 1 {
		t.Fatalf("minimal sizes: rows = %d, err = %v", rows, err)
	}
	bad := []struct {
		name                 string
		wire, batch, segment uint64
	}{
		{name: "zero batch", wire: 32, batch: 0, segment: 64},
		{name: "batch below row width", wire: 32, batch: 31, segment: 64},
		{name: "batch above maximum", wire: 32, batch: maxBatchSize + 1, segment: maxSegmentSize},
		{name: "segment below batch", wire: 32, batch: 64, segment: 63},
		{name: "segment above maximum", wire: 32, batch: 64, segment: maxSegmentSize + 1},
	}
	for _, tc := range bad {
		if _, err := computeMaxBatchRows(tc.wire, tc.batch, tc.segment); err == nil {
			t.Fatalf("%s: expected error", tc.name)
		}
	}
}

func TestMatchStoreSchema(t *testing.T) {
	l, err := compileLayout(reflect.TypeFor[layoutTrade]())
	if err != nil {
		t.Fatalf("compileLayout: %v", err)
	}
	base := storeSchema{name: "trades", codec: codecFlate, batchSize: MB, segmentSize: GB, fields: append([]fieldDesc(nil), l.fields...)}
	for i := range base.fields {
		base.fields[i].offset = 0
	}
	if err := matchStoreSchema(base, l); err != nil {
		t.Fatalf("matching schema: %v", err)
	}
	mutate := func(fn func(fs []fieldDesc) []fieldDesc) storeSchema {
		s := base
		s.fields = fn(append([]fieldDesc(nil), base.fields...))
		return s
	}
	cases := map[string]storeSchema{
		"rename":       mutate(func(fs []fieldDesc) []fieldDesc { fs[0].name = "Cost"; return fs }),
		"type change":  mutate(func(fs []fieldDesc) []fieldDesc { fs[1].colType = colTypeFloat32; return fs }),
		"exact type":   mutate(func(fs []fieldDesc) []fieldDesc { fs[0].colType = colTypeDecimal; return fs }),
		"bool type":    mutate(func(fs []fieldDesc) []fieldDesc { fs[2].colType = colTypeBool; return fs }),
		"array resize": mutate(func(fs []fieldDesc) []fieldDesc { fs[5].elemCount = 5; return fs }),
		"reorder":      mutate(func(fs []fieldDesc) []fieldDesc { fs[0], fs[1] = fs[1], fs[0]; return fs }),
		"extra field": mutate(func(fs []fieldDesc) []fieldDesc {
			return append(fs, fieldDesc{name: "X", colType: colTypeInt64, elemCount: 1})
		}),
		"missing": mutate(func(fs []fieldDesc) []fieldDesc { return fs[:len(fs)-1] }),
	}
	for name, s := range cases {
		if err := matchStoreSchema(s, l); !errors.Is(err, ErrSchemaMismatch) {
			t.Fatalf("%s: err = %v, want ErrSchemaMismatch", name, err)
		}
	}
}
