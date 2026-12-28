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
	"fmt"
	"math"
	"testing"
	"time"
)

func TestByteUnits(t *testing.T) {
	if KB != 1024 || MB != 1024*1024 || GB != 1024*1024*1024 {
		t.Fatalf("unexpected byte units: KB=%d MB=%d GB=%d", KB, MB, GB)
	}
	if maxBatchSize != 512*MB {
		t.Fatalf("maxBatchSize = %d", maxBatchSize)
	}
	if maxSegmentSize > math.MaxInt64 {
		t.Fatalf("maxSegmentSize exceeds int64 offsets")
	}
	if codecNone == codecFlate {
		t.Fatalf("codec identifiers must differ")
	}
}

func TestTimeToUnixNano(t *testing.T) {
	loc := time.FixedZone("UTC+3", 3*3600)
	tests := []struct {
		name    string
		in      time.Time
		want    int64
		wantErr bool
	}{
		{name: "zero", in: time.Time{}, wantErr: true},
		{name: "epoch", in: time.Unix(0, 0), want: 0},
		{name: "non-utc normalized", in: time.Date(2024, 1, 1, 3, 0, 0, 0, loc), want: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()},
		{name: "minimum", in: time.Unix(0, math.MinInt64), want: math.MinInt64},
		{name: "maximum", in: time.Unix(0, math.MaxInt64), want: math.MaxInt64},
		{name: "year 1500", in: time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC), wantErr: true},
		{name: "year 2500", in: time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC), wantErr: true},
		{name: "just below minimum", in: time.Unix(0, math.MinInt64).Add(-time.Nanosecond), wantErr: true},
		{name: "just above maximum", in: time.Unix(0, math.MaxInt64).Add(time.Nanosecond), wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := timeToUnixNano(tc.in)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidTimestamp) {
					t.Fatalf("err = %v, want ErrInvalidTimestamp", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %d, want %d", got, tc.want)
			}
		})
	}
}

func TestUnixNanoToTime(t *testing.T) {
	ts := unixNanoToTime(1_700_000_000_123_456_789)
	if ts.Location() != time.UTC {
		t.Fatalf("location = %v, want UTC", ts.Location())
	}
	if ts.UnixNano() != 1_700_000_000_123_456_789 {
		t.Fatalf("round trip mismatch: %d", ts.UnixNano())
	}
}

func TestParseReaderBounds(t *testing.T) {
	a := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	b := a.Add(time.Hour)
	tests := []struct {
		name     string
		from, to time.Time
		wantFrom int64
		wantTo   int64
		wantErr  bool
	}{
		{name: "both open", wantFrom: math.MinInt64, wantTo: math.MaxInt64},
		{name: "open upper", from: a, wantFrom: a.UnixNano(), wantTo: math.MaxInt64},
		{name: "open lower", to: b, wantFrom: math.MinInt64, wantTo: b.UnixNano()},
		{name: "closed", from: a, to: b, wantFrom: a.UnixNano(), wantTo: b.UnixNano()},
		{name: "single instant", from: a, to: a, wantFrom: a.UnixNano(), wantTo: a.UnixNano()},
		{name: "inverted", from: b, to: a, wantErr: true},
		{name: "from out of range", from: time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC), wantErr: true},
		{name: "to out of range", to: time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC), wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			from, to, err := parseReaderBounds(tc.from, tc.to)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidTimestamp) {
					t.Fatalf("err = %v, want ErrInvalidTimestamp", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if from != tc.wantFrom || to != tc.wantTo {
				t.Fatalf("got [%d, %d], want [%d, %d]", from, to, tc.wantFrom, tc.wantTo)
			}
		})
	}
}

func TestSentinelErrors(t *testing.T) {
	sentinels := []error{
		ErrAlreadyExists, ErrNotFound, ErrInvalidSchema, ErrSchemaMismatch,
		ErrInvalidTimestamp, ErrTimestampOutOfOrder, ErrWriterAlreadyOpen,
		ErrSegmentDeleted, ErrCorruptDatabase, ErrClosed,
	}
	seen := make(map[string]bool, len(sentinels))
	for i, s := range sentinels {
		msg := s.Error()
		if len(msg) < len("tsdb: x") || msg[:6] != "tsdb: " {
			t.Fatalf("sentinel %q lacks the package prefix", msg)
		}
		if seen[msg] {
			t.Fatalf("duplicate sentinel message %q", msg)
		}
		seen[msg] = true
		wrapped := fmt.Errorf("%w: %w", s, errors.New("cause"))
		if !errors.Is(wrapped, s) {
			t.Fatalf("errors.Is failed for wrapped %q", msg)
		}
		for j, other := range sentinels {
			if i != j && errors.Is(wrapped, other) {
				t.Fatalf("%q unexpectedly matches %q", msg, other.Error())
			}
		}
	}
}
