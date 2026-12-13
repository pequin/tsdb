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

//go:build darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd

package tsdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// dirLock is an exclusive, non-blocking kernel advisory lock on <store>/.lock.
// The kernel releases it automatically when the owning process exits.
type dirLock struct {
	f *os.File
}

// acquireDirLock takes the exclusive writer lock of storeDir without blocking.
// It returns ErrWriterAlreadyOpen if another file description holds the lock.
func acquireDirLock(storeDir string) (*dirLock, error) {
	f, err := os.OpenFile(filepath.Join(storeDir, lockFileName), os.O_RDWR|os.O_CREATE, 0o644) //nolint:gosec // Fixed lock file name inside the store directory.
	if err != nil {
		return nil, fmt.Errorf("tsdb: open lock file: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close() // The lock error is the meaningful one.
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, ErrWriterAlreadyOpen
		}
		return nil, fmt.Errorf("tsdb: lock store directory: %w", err)
	}
	return &dirLock{f: f}, nil
}

// Release unlocks and closes the lock file. It is safe to call more than once.
func (l *dirLock) Release() error {
	if l == nil || l.f == nil {
		return nil
	}
	f := l.f
	l.f = nil
	unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	closeErr := f.Close()
	if unlockErr != nil {
		return fmt.Errorf("tsdb: unlock store directory: %w", unlockErr)
	}
	if closeErr != nil {
		return fmt.Errorf("tsdb: close lock file: %w", closeErr)
	}
	return nil
}
