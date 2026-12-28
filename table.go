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
	"reflect"
)

// Table binds compile-time row struct T to a named store inside db.
type Table[T any] struct {
	db     *DB
	store  *storeHandle
	layout *structLayout
}

// Store validates that struct T matches the on-disk schema of store name in db and returns
// a typed Table handle for opening writers and readers.
func Store[T any](db *DB, name string) (*Table[T], error) {
	if db == nil || db.isClosed() {
		return nil, ErrClosed
	}
	h, ok := db.byName[name]
	if !ok {
		return nil, fmt.Errorf("%w: store %q", ErrNotFound, name)
	}
	layout, err := compileLayout(reflect.TypeFor[T]())
	if err != nil {
		return nil, err
	}
	if err := matchStoreSchema(h.schema, layout); err != nil {
		return nil, err
	}
	layout.maxBatchRows = h.maxBatchRows
	return &Table[T]{db: db, store: h, layout: layout}, nil
}
