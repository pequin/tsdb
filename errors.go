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
	"errors"
	"log"
)

// Sentinel errors returned by tsdb. All of them are checkable via errors.Is,
// including when they wrap an underlying operating system error.
var (
	// ErrAlreadyExists reports that a database already exists at the target directory.
	ErrAlreadyExists = errors.New("tsdb: database already exists")
	// ErrNotFound reports a missing database directory, schema file, or store.
	ErrNotFound = errors.New("tsdb: database or store not found")
	// ErrInvalidSchema reports an invalid store definition or row struct.
	ErrInvalidSchema = errors.New("tsdb: invalid schema")
	// ErrSchemaMismatch reports a row struct that does not match the stored schema.
	ErrSchemaMismatch = errors.New("tsdb: row struct does not match stored schema")
	// ErrInvalidTimestamp reports a zero, out-of-range, or inverted timestamp argument.
	ErrInvalidTimestamp = errors.New("tsdb: invalid timestamp")
	// ErrTimestampOutOfOrder reports a write earlier than the latest stored record.
	ErrTimestampOutOfOrder = errors.New("tsdb: timestamp out of order")
	// ErrWriterAlreadyOpen reports that another writer holds the store.
	ErrWriterAlreadyOpen = errors.New("tsdb: writer already open")
	// ErrWriterFailed reports that an fsync failed: what was written since the last
	// successful Flush is lost, and the writer must be closed.
	ErrWriterFailed = errors.New("tsdb: writer failed")
	// ErrSegmentDeleted reports that a reader fell behind a deleted segment.
	ErrSegmentDeleted = errors.New("tsdb: segment deleted")
	// ErrCorruptDatabase reports an integrity violation in schema or segment files.
	ErrCorruptDatabase = errors.New("tsdb: corrupt database")
	// ErrClosed reports an operation on a closed database, writer, or reader.
	ErrClosed = errors.New("tsdb: closed")
)

// fatalFn terminates the process on unrecoverable programmer bugs that cannot
// be reported through a returned error. tsdb never panics.
var fatalFn = log.Fatal
