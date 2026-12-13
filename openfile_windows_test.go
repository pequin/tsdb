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

//nolint:gosec // Test fixtures intentionally use temp-dir paths and 0o644 files.
package tsdb

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

const errSharingViolation = syscall.Errno(32) // ERROR_SHARING_VIOLATION

func TestRemoveSegmentFileExclusiveFallback(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, segmentFileName(1))
	if err := os.WriteFile(path, []byte("frame"), 0o644); err != nil {
		t.Fatal(err)
	}
	reader, err := openSegmentFile(path, os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	// With a reader holding the segment, the classic fallback must refuse
	// instead of leaving a delete-pending entry in the directory.
	if err := removeSegmentFileExclusive(path); !errors.Is(err, errSharingViolation) {
		_ = reader.Close()
		t.Fatalf("exclusive remove with open reader = %v, want ERROR_SHARING_VIOLATION", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	// The file is fully intact: listed, openable, and readable.
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "frame" {
		t.Fatalf("segment damaged by refused delete: %q %v", data, err)
	}
	if err := removeSegmentFileExclusive(path); err != nil {
		t.Fatalf("exclusive remove without readers: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("segment still listed after exclusive remove: %v %v", entries, err)
	}
	if err := removeSegmentFileExclusive(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("exclusive remove of missing file = %v, want os.ErrNotExist", err)
	}
}
