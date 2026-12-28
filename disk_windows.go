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
	"io"
	"os"
	"syscall"
	"unsafe"
)

const (
	fileFlagNoBuffering = 0x20000000

	// Reads without a buffer begin at a sector, are whole sectors long and go to
	// memory that is aligned to them. No disk has sectors above this.
	sectorSize = 4096
)

// openDisk returns a reader of what the disk has of f, not of what the system holds in
// memory. Data on their way to the disk are not there: call Sync before. The reader is
// not safe for concurrent use.
func openDisk(f *os.File) (disk io.ReaderAt, release func(), err error) {
	p, err := syscall.UTF16PtrFromString(f.Name())
	if err != nil {
		return nil, nil, &os.PathError{Op: "open", Path: f.Name(), Err: err}
	}
	h, err := syscall.CreateFile(p, syscall.GENERIC_READ,
		syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
		nil, syscall.OPEN_EXISTING, fileFlagNoBuffering, 0)
	if err != nil {
		return nil, nil, &os.PathError{Op: "open", Path: f.Name(), Err: err}
	}
	const size = 256 * 1024
	mem := make([]byte, size+sectorSize)
	skip := -uintptr(unsafe.Pointer(&mem[0])) & (sectorSize - 1) //nolint:gosec // Audited: only the address is used.
	return &unbufferedReader{h: h, name: f.Name(), buf: mem[skip : skip+size]},
		func() { _ = syscall.CloseHandle(h) }, nil // Read-only; close errors carry no data loss.
}

// unbufferedReader reads whole buffers and serves from there what it has.
type unbufferedReader struct {
	h    syscall.Handle
	name string
	buf  []byte
	from int64 // where in the file the buffer begins
	n    int64 // how much of it is filled
}

func (r *unbufferedReader) ReadAt(p []byte, off int64) (done int, err error) {
	for done < len(p) {
		at := off + int64(done)
		if at < r.from || at >= r.from+r.n {
			if err := r.fill(at &^ (sectorSize - 1)); err != nil {
				return done, err
			}
			if at >= r.from+r.n {
				return done, io.EOF
			}
		}
		done += copy(p[done:], r.buf[at-r.from:r.n])
	}
	return done, nil
}

// fill reads the buffer once. Only at the end of the file it is not filled.
func (r *unbufferedReader) fill(from int64) error {
	r.from, r.n = from, 0
	var n uint32
	at := syscall.Overlapped{Offset: uint32(from), OffsetHigh: uint32(from >> 32)}
	err := syscall.ReadFile(r.h, r.buf, &n, &at)
	if err != nil && !errors.Is(err, syscall.ERROR_HANDLE_EOF) {
		return &os.PathError{Op: "read", Path: r.name, Err: err}
	}
	r.n = int64(n)
	return nil
}
