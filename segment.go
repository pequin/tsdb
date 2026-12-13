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
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
)

const (
	segmentExt            = ".dat"
	segmentDigits         = 20
	segmentNameBytes      = segmentDigits + len(segmentExt)
	maxListSegmentRetries = 3
)

// segmentFileName formats id as a 20-digit zero-padded name with .dat suffix.
func segmentFileName(id uint64) string {
	var buf [segmentNameBytes]byte
	digits := strconv.AppendUint(buf[:0], id, 10)
	n := len(digits)
	copy(buf[segmentDigits-n:], digits)
	for i := 0; i < segmentDigits-n; i++ {
		buf[i] = '0'
	}
	copy(buf[segmentDigits:], segmentExt)
	return string(buf[:])
}

// segmentPath returns the path of segment id inside storeDir.
func segmentPath(storeDir string, id uint64) string {
	return filepath.Join(storeDir, segmentFileName(id))
}

// parseSegmentName parses a canonical segment file name. It accepts exactly
// 20 ASCII digits followed by .dat whose value is a non-zero uint64.
func parseSegmentName(name string) (uint64, bool) {
	if len(name) != segmentNameBytes || name[segmentDigits:] != segmentExt {
		return 0, false
	}
	for i := 0; i < segmentDigits; i++ {
		if name[i] < '0' || name[i] > '9' {
			return 0, false
		}
	}
	id, err := strconv.ParseUint(name[:segmentDigits], 10, 64)
	if err != nil || id == 0 {
		return 0, false
	}
	return id, true
}

// listSegments returns the contiguous, ascending segment IDs of storeDir. Any
// entry other than .lock and canonical segment files, or a persistent gap in
// numbering, is reported as ErrCorruptDatabase. When concurrent pruning or
// rotation spans multiple kernel Readdir buffers (for example on hash-indexed
// directories with hundreds of segments), a transient gap is re-read while the
// directory snapshot is actively changing.
func listSegments(storeDir string) ([]uint64, error) {
	var prev []uint64
	for attempt := 0; ; attempt++ {
		segs, missing, gap, err := readSegmentsOnce(storeDir)
		if err != nil {
			return nil, err
		}
		if !gap {
			return segs, nil
		}
		if attempt >= maxListSegmentRetries || slices.Equal(segs, prev) {
			return nil, fmt.Errorf("%w: missing segment %d", ErrCorruptDatabase, missing)
		}
		prev = segs
	}
}

// readSegmentsOnce performs a single directory scan of storeDir and reports
// whether the discovered segment IDs contain a gap.
func readSegmentsOnce(storeDir string) (segs []uint64, missing uint64, gap bool, err error) {
	entries, err := os.ReadDir(storeDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, 0, false, fmt.Errorf("%w: store directory: %w", ErrCorruptDatabase, err)
		}
		return nil, 0, false, fmt.Errorf("tsdb: list store directory: %w", err)
	}
	segs = make([]uint64, 0, len(entries))
	for _, e := range entries {
		name := e.Name()
		if name == lockFileName && e.Type().IsRegular() {
			continue
		}
		id, ok := parseSegmentName(name)
		if !ok || !e.Type().IsRegular() {
			return nil, 0, false, fmt.Errorf("%w: unexpected entry %q in store directory", ErrCorruptDatabase, name)
		}
		segs = append(segs, id)
	}
	// os.ReadDir sorts by name, and fixed-width names sort numerically.
	for i := 1; i < len(segs); i++ {
		if segs[i] != segs[i-1]+1 {
			return segs, segs[i-1] + 1, true, nil
		}
	}
	return segs, 0, false, nil
}
