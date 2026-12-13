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

//go:build !windows && !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !solaris && !aix

package tsdb

import (
	"errors"
	"fmt"
	"runtime"
)

// dirLock is unavailable on platforms without a kernel file lock primitive in
// the standard library. Writers cannot be opened there because exclusive
// access across processes could not be guaranteed; readers work normally.
type dirLock struct{}

// acquireDirLock reports that writer locking is unsupported on this platform.
func acquireDirLock(string) (*dirLock, error) {
	return nil, fmt.Errorf("tsdb: writer lock is not supported on %s: %w", runtime.GOOS, errors.ErrUnsupported)
}

// Release is a no-op.
func (*dirLock) Release() error {
	return nil
}
