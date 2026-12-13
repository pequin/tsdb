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
	"math"
	"time"
)

// Byte-size unit constants for configuring batch RAM caps and segment file thresholds.
const (
	KB uint64 = 1 << 10
	MB uint64 = 1 << 20
	GB uint64 = 1 << 30
)

// Hardcoded internal invariants and limits.
const (
	schemaFileName     = "schema"
	schemaTempFileName = "schema.tmp"
	lockFileName       = ".lock"

	schemaVersion uint8 = 1

	codecNone  uint8 = 0
	codecFlate uint8 = 1

	frameHeaderSize = 28

	maxStoreNameLen    = 64
	maxColumnNameLen   = 255
	maxStoresPerDB     = 4096
	maxColumnsPerStore = 65535

	maxBatchSize   uint64 = 512 * MB
	maxSegmentSize uint64 = 1 << 62

	defaultWriteQueueSize = 256
	defaultReadQueueSize  = 64

	recoveryVerifyChunkSize = 64 * 1024
	maxClosedMaxTsCache     = 4096
)

// schemaMagic opens every schema file.
var schemaMagic = [4]byte{'T', 'S', 'D', 'B'}

// Inclusive bounds of time values representable as int64 Unix nanoseconds.
var (
	minIndexTime = time.Unix(0, math.MinInt64).UTC()
	maxIndexTime = time.Unix(0, math.MaxInt64).UTC()
)

// timeToUnixNano converts t to UTC Unix nanoseconds, rejecting the zero time
// and values outside the int64 nanosecond range.
func timeToUnixNano(t time.Time) (int64, error) {
	if t.IsZero() || t.Before(minIndexTime) || t.After(maxIndexTime) {
		return 0, ErrInvalidTimestamp
	}
	return t.UTC().UnixNano(), nil
}

// unixNanoToTime converts stored Unix nanoseconds back to a UTC time.
func unixNanoToTime(ns int64) time.Time {
	return time.Unix(0, ns).UTC()
}

// parseReaderBounds converts an inclusive [from, to] reader window to nanoseconds.
// A zero from or to denotes an open lower or upper bound respectively.
func parseReaderBounds(from, to time.Time) (fromNs, toNs int64, err error) {
	fromNs, toNs = math.MinInt64, math.MaxInt64
	if !from.IsZero() {
		if fromNs, err = timeToUnixNano(from); err != nil {
			return 0, 0, err
		}
	}
	if !to.IsZero() {
		if toNs, err = timeToUnixNano(to); err != nil {
			return 0, 0, err
		}
	}
	if fromNs > toNs {
		return 0, 0, ErrInvalidTimestamp
	}
	return fromNs, toNs, nil
}
