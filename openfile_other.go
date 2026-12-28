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

//go:build !windows

package tsdb

import "os"

// openSegmentFile opens a segment file. POSIX systems always allow unlinking
// files that other descriptors still hold open, so os.OpenFile suffices.
func openSegmentFile(path string, flag int, perm os.FileMode) (*os.File, error) {
	return os.OpenFile(path, flag, perm) //nolint:gosec // Paths are built from the store directory and canonical segment names.
}

// removeSegmentFile unlinks a segment file. POSIX unlink removes the name
// immediately while open descriptors keep the data readable.
func removeSegmentFile(path string) error {
	return os.Remove(path)
}
