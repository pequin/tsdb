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
	"bytes"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

// TestOpenDisk reads files of many sizes, at any place and of any length, and compares
// with what has been written.
func TestOpenDisk(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 0))
	for _, size := range []int{0, 1, 511, 4096, 4097, 256 * 1024, 256*1024 + 1, 600_001} {
		want := make([]byte, size)
		for i := range want {
			want[i] = byte(r.Uint32())
		}
		f, err := os.Create(filepath.Join(t.TempDir(), "f"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(want); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		disk, release, err := openDisk(f)
		if err != nil {
			t.Fatal(err)
		}
		for range 300 {
			off, n := r.IntN(size+10), r.IntN(1+r.IntN(300_000))
			got := make([]byte, n)
			done, err := disk.ReadAt(got, int64(off))
			left := want[min(off, size):min(off+n, size)]
			if !bytes.Equal(got[:done], left) || (done < n) != (err == io.EOF) || err != nil && err != io.EOF {
				t.Fatalf("size %d, ReadAt(%d bytes, %d) = %d, %v; want %d bytes", size, n, off, done, err, len(left))
			}
		}
		release()
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
