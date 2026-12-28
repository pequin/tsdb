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
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sync"
)

// Builder configures a new tsdb database directory before creating it on disk.
// A Builder is not safe for concurrent use.
type Builder struct {
	dir    string
	stores []storeSchema
	names  map[string]bool
	errs   []error
}

// New creates a Builder for a new database at dir. Does not touch the filesystem.
func New(dir string) *Builder {
	return &Builder{dir: dir, names: make(map[string]bool)}
}

// Schema registers a named store backed by the exported value struct model (e.g. Trade{}),
// setting the maximum uncompressed batch buffer size in RAM (batchSize) and the target
// segment file rotation threshold on disk (segmentSize). Validation errors are reported by Create.
func (b *Builder) Schema(store string, model any, batchSize, segmentSize uint64) {
	if b == nil {
		fatalFn("tsdb: Schema called on a nil *Builder")
		return
	}
	if err := validateStoreName(store); err != nil {
		b.errs = append(b.errs, err)
		return
	}
	if b.names[store] {
		b.errs = append(b.errs, fmt.Errorf("%w: duplicate store name %q", ErrInvalidSchema, store))
		return
	}
	b.names[store] = true
	layout, err := compileLayout(reflect.TypeOf(model))
	if err != nil {
		b.errs = append(b.errs, fmt.Errorf("store %s: %w", store, err))
		return
	}
	if _, err := computeMaxBatchRows(layout.wireRowBytes, batchSize, segmentSize); err != nil {
		b.errs = append(b.errs, fmt.Errorf("%w: store %s: %v", ErrInvalidSchema, store, err)) //nolint:errorlint // The cause is a plain message.
		return
	}
	fields := make([]fieldDesc, len(layout.fields))
	for i, f := range layout.fields {
		fields[i] = fieldDesc{name: f.name, colType: f.colType, elemCount: f.elemCount}
	}
	b.stores = append(b.stores, storeSchema{
		name:        store,
		codec:       codecFlate,
		batchSize:   batchSize,
		segmentSize: segmentSize,
		fields:      fields,
	})
}

// Create validates all registered store schemas, creates dir and store subdirectories,
// and atomically writes the unified schema file. Fails with ErrAlreadyExists if a database
// already exists at dir.
func (b *Builder) Create() error {
	if b == nil {
		return fmt.Errorf("%w: nil builder", ErrInvalidSchema)
	}
	switch {
	case len(b.errs) == 1:
		return b.errs[0]
	case len(b.errs) > 1:
		return fmt.Errorf("%w (and %d more schema errors)", b.errs[0], len(b.errs)-1)
	case len(b.stores) == 0:
		return fmt.Errorf("%w: no stores registered", ErrInvalidSchema)
	case len(b.stores) > maxStoresPerDB:
		return fmt.Errorf("%w: more than %d stores registered", ErrInvalidSchema, maxStoresPerDB)
	}
	if err := checkCreateTarget(b.dir, b.names); err != nil {
		return err
	}
	data, err := encodeSchema(b.stores)
	if err != nil {
		return err
	}
	if err := makeDurableDir(b.dir); err != nil {
		return err
	}
	if err := stageSchemaTempFile(b.dir, data); err != nil {
		return err
	}
	for _, s := range b.stores {
		if err := ensureEmptyStoreDir(filepath.Join(b.dir, s.name)); err != nil {
			return err
		}
	}
	return commitSchemaTempFile(b.dir)
}

// makeDurableDir creates dir and the directories above it that are missing, and
// fsyncs every parent of a new one: without that a power loss takes away the
// whole database, however well its files are written.
func makeDurableDir(dir string) error {
	_, err := os.Stat(dir) //nolint:gosec // The caller chooses the database location.
	if err == nil {
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("tsdb: stat database directory: %w", err)
	}
	parent := filepath.Dir(dir)
	if err := makeDurableDir(parent); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) { //nolint:gosec // Database directories are world-readable by design (0o755).
		return fmt.Errorf("tsdb: create database directory: %w", err)
	}
	return syncDir(parent)
}

// ensureEmptyStoreDir creates storeDir, or accepts an existing empty store
// directory left behind by an earlier aborted Create.
func ensureEmptyStoreDir(storeDir string) error {
	err := os.Mkdir(storeDir, 0o755) //nolint:gosec // Store directories are world-readable by design (0o755).
	if err == nil {
		return nil
	}
	if !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("tsdb: create store directory: %w", err)
	}
	ok, verr := isEmptyRegularDir(storeDir)
	if verr != nil {
		return verr
	}
	if !ok {
		return fmt.Errorf("%w: %w", ErrAlreadyExists, err)
	}
	return nil
}

// checkCreateTarget rejects a target that already holds a database or any
// entry other than a stale schema.tmp (and empty directories of registered
// stores) left by an aborted Create.
func checkCreateTarget(dir string, allowedStores map[string]bool) error {
	fi, err := os.Stat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("tsdb: stat database directory: %w", err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("%w: %s is not a directory", ErrAlreadyExists, dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("tsdb: list database directory: %w", err)
	}
	hasTemp := false
	for _, e := range entries {
		if e.Name() == schemaFileName {
			return fmt.Errorf("%w: schema file present in %s", ErrAlreadyExists, dir)
		}
		if e.Name() == schemaTempFileName {
			if !e.Type().IsRegular() {
				return fmt.Errorf("%w: directory %s is not empty", ErrAlreadyExists, dir)
			}
			hasTemp = true
		}
	}
	if !hasTemp {
		if len(entries) > 0 {
			return fmt.Errorf("%w: directory %s is not empty", ErrAlreadyExists, dir)
		}
		return nil
	}
	for _, e := range entries {
		if e.Name() == schemaTempFileName {
			continue
		}
		if !e.IsDir() || !e.Type().IsDir() || !allowedStores[e.Name()] {
			return fmt.Errorf("%w: directory %s is not empty", ErrAlreadyExists, dir)
		}
		ok, err := isEmptyRegularDir(filepath.Join(dir, e.Name()))
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w: directory %s is not empty", ErrAlreadyExists, dir)
		}
	}
	return nil
}

// isEmptyRegularDir reports whether path is a non-symlink directory with zero
// entries.
func isEmptyRegularDir(path string) (bool, error) {
	fi, err := os.Lstat(path)
	if err != nil {
		return false, fmt.Errorf("tsdb: stat store directory: %w", err)
	}
	if !fi.Mode().IsDir() {
		return false, nil
	}
	sub, err := os.ReadDir(path)
	if err != nil {
		return false, fmt.Errorf("tsdb: list store directory: %w", err)
	}
	return len(sub) == 0, nil
}

// storeHandle is the per-store state shared by all tables, writers, and
// readers of one DB. The tail fields publish how many bytes of the active
// segment hold complete frames while a writer of this DB is open, so
// readers never observe a frame that is still being written.
type storeHandle struct {
	schema       storeSchema
	dir          string
	wireRowBytes uint64
	maxBatchRows int

	tailMu     sync.RWMutex
	tailActive bool
	tailSeg    uint64
	tailBytes  int64
	// tailEpoch increments whenever a writer of this DB attaches or detaches.
	// A reader that read without a bound compares epochs before and after the
	// read to detect a writer that started appending meanwhile.
	tailEpoch uint64

	// unsynced is where the data ends that is known to be on disk, if an fsync
	// has failed and what is after it could not be cut off. Only the owner of
	// the writer lock uses it.
	unsynced *segmentEnd

	// afterUnboundedRead, when set by tests, runs right after a reader read a
	// segment without a committed limit, to make the attach race deterministic.
	afterUnboundedRead func()
}

// segmentEnd is an end of the data in a segment.
type segmentEnd struct {
	id    uint64
	bytes int64
}

// cutUnsynced cuts off what a failed fsync has left in segment id, the file f. It
// must be gone before the segment is recovered: the system may still give it back
// when read, with a right checksum, and report the next fsync as good, although it
// is not on disk.
func (s *storeHandle) cutUnsynced(f segmentFile, id uint64) error {
	if s.unsynced == nil || s.unsynced.id != id {
		return nil
	}
	if err := f.Truncate(s.unsynced.bytes); err != nil {
		return fmt.Errorf("tsdb: truncate unsynced data: %w", err)
	}
	s.unsynced = nil
	return nil
}

// checkHeader validates a frame header against this store's layout bounds.
func (s *storeHandle) checkHeader(h frameHeader) error {
	return checkFrameHeader(h, s.wireRowBytes, s.maxBatchRows, s.schema.codec)
}

// setTail publishes the committed end of the active segment.
func (s *storeHandle) setTail(active bool, seg uint64, bytes int64) {
	s.tailMu.Lock()
	if active != s.tailActive {
		s.tailEpoch++
	}
	s.tailActive, s.tailSeg, s.tailBytes = active, seg, bytes
	s.tailMu.Unlock()
}

// committedState returns the readable byte limit of segment seg, whether a
// limit applies, and the current writer epoch. While a writer of this DB is
// open, its active segment is limited to the committed size and every later
// segment to zero bytes (nothing in it is committed yet); earlier segments are
// sealed and unlimited.
func (s *storeHandle) committedState(seg uint64) (limit int64, limited bool, epoch uint64) {
	s.tailMu.RLock()
	defer s.tailMu.RUnlock()
	switch {
	case !s.tailActive || seg < s.tailSeg:
		return 0, false, s.tailEpoch
	case seg == s.tailSeg:
		return s.tailBytes, true, s.tailEpoch
	default:
		return 0, true, s.tailEpoch
	}
}

// committedLimit is committedState without the epoch.
func (s *storeHandle) committedLimit(seg uint64) (int64, bool) {
	limit, limited, _ := s.committedState(seg)
	return limit, limited
}

// unboundedReadRaced reports whether a read of segment seg that started
// without a limit at writer epoch epoch may have overlapped a writer of this
// DB that attached meanwhile, so its result must be re-evaluated.
func (s *storeHandle) unboundedReadRaced(seg uint64, epoch uint64) bool {
	_, limited, now := s.committedState(seg)
	return limited || now != epoch
}

// DB represents an opened tsdb database directory.
type DB struct {
	dir    string
	stores []*storeHandle
	byName map[string]*storeHandle

	closeOnce sync.Once
	mu        sync.Mutex
	closed    bool
	writers   map[string]io.Closer // a nil value reserves the store during Writer setup
	readers   map[io.Closer]struct{}
	// openWG counts Table.Writer and Table.Reader calls in flight. Close waits
	// for them, so it never returns while a half-built handle still holds a
	// lock file or a segment handle. Add only happens under mu
	// while closed is false, which orders every Add before Close's Wait.
	openWG sync.WaitGroup
}

// Open opens an existing tsdb database at dir and loads its immutable schema file.
// Fails with ErrNotFound if dir does not contain an initialized tsdb database.
func Open(dir string) (*DB, error) {
	fi, err := os.Stat(dir) //nolint:gosec // The caller chooses the database location.
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return nil, fmt.Errorf("tsdb: stat database directory: %w", err)
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("%w: %s is not a directory", ErrNotFound, dir)
	}
	schemas, err := readSchemaFile(dir)
	if err != nil {
		return nil, err
	}
	db := &DB{
		dir:     dir,
		stores:  make([]*storeHandle, 0, len(schemas)),
		byName:  make(map[string]*storeHandle, len(schemas)),
		writers: make(map[string]io.Closer),
		readers: make(map[io.Closer]struct{}),
	}
	for _, s := range schemas {
		storeDir := filepath.Join(dir, s.name)
		sfi, err := os.Stat(storeDir) //nolint:gosec // Store names are validated to [a-z0-9][a-z0-9_-]*.
		if err != nil || !sfi.IsDir() {
			return nil, fmt.Errorf("%w: store directory %s is missing", ErrCorruptDatabase, s.name)
		}
		rows, err := computeMaxBatchRows(s.wireRowBytes(), s.batchSize, s.segmentSize)
		if err != nil {
			return nil, fmt.Errorf("%w: store %s: %v", ErrCorruptDatabase, s.name, err) //nolint:errorlint // The cause is a plain message.
		}
		h := &storeHandle{schema: s, dir: storeDir, wireRowBytes: s.wireRowBytes(), maxBatchRows: rows}
		db.stores = append(db.stores, h)
		db.byName[s.name] = h
	}
	return db, nil
}

// Stores returns the names of all stores in the database in registration order.
func (db *DB) Stores() []string {
	if db == nil {
		return nil
	}
	names := make([]string, len(db.stores))
	for i, s := range db.stores {
		names[i] = s.schema.name
	}
	return names
}

// Close closes any writers and readers still open under db (flushing pending writer tails).
// Idempotent; subsequent calls return nil.
func (db *DB) Close() error {
	if db == nil {
		return ErrClosed
	}
	var err error
	db.closeOnce.Do(func() {
		db.mu.Lock()
		db.closed = true
		closers := make([]io.Closer, 0, len(db.writers)+len(db.readers))
		for _, w := range db.writers {
			if w != nil {
				closers = append(closers, w)
			}
		}
		for r := range db.readers {
			closers = append(closers, r)
		}
		db.mu.Unlock()
		errs := make([]error, 0, len(closers))
		for _, c := range closers {
			if cerr := c.Close(); cerr != nil {
				errs = append(errs, cerr)
			}
		}
		err = errors.Join(errs...)
		// Openers that were in flight when closed was set fail registration and
		// tear themselves down; wait until they have released everything.
		db.openWG.Wait()
	})
	return err
}

// reserveWriter claims the single writer slot of store and registers the
// caller as an in-flight opener (released with openWG.Done).
func (db *DB) reserveWriter(store string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if _, busy := db.writers[store]; busy {
		return ErrWriterAlreadyOpen
	}
	db.writers[store] = nil
	db.openWG.Add(1)
	return nil
}

// beginReaderOpen registers the caller as an in-flight reader opener
// (released with openWG.Done).
func (db *DB) beginReaderOpen() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	db.openWG.Add(1)
	return nil
}

// registerWriter replaces the reservation of store with the running writer.
func (db *DB) registerWriter(store string, w io.Closer) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	db.writers[store] = w
	return nil
}

// releaseWriter frees the writer slot of store if it is held by w (or is a
// bare reservation when w is nil).
func (db *DB) releaseWriter(store string, w io.Closer) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if cur, ok := db.writers[store]; ok && (cur == nil || cur == w) {
		delete(db.writers, store)
	}
}

// registerReader tracks r so Close can close it.
func (db *DB) registerReader(r io.Closer) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	db.readers[r] = struct{}{}
	return nil
}

// releaseReader stops tracking r.
func (db *DB) releaseReader(r io.Closer) {
	db.mu.Lock()
	defer db.mu.Unlock()
	delete(db.readers, r)
}

// isClosed reports whether Close has been called.
func (db *DB) isClosed() bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.closed
}
