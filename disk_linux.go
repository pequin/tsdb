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

//go:build amd64 || arm64 || riscv64

package tsdb

import (
	"io"
	"os"
	"syscall"
)

const adviceDontNeed = 4 // POSIX_FADV_DONTNEED

// openDisk returns a reader of what the disk has of f, not of what the system holds in
// memory. Data on their way to the disk are not there: call Sync before.
//
// Here the system is told to forget what it holds. That is an advice, so there is no
// error to learn from; a page that somebody reads at this very moment may stay.
func openDisk(f *os.File) (disk io.ReaderAt, release func(), err error) {
	_, _, _ = syscall.Syscall6(syscall.SYS_FADVISE64, f.Fd(), 0, 0, adviceDontNeed, 0, 0)
	return f, func() {}, nil
}
