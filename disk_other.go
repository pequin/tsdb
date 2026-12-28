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

//go:build !windows && !(linux && (amd64 || arm64 || riscv64))

package tsdb

import (
	"io"
	"os"
)

// openDisk returns a reader of f. The standard library has no way here to read past what
// the system holds in memory.
func openDisk(f *os.File) (disk io.ReaderAt, release func(), err error) {
	return f, func() {}, nil
}
