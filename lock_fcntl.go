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

//go:build aix || (solaris && !illumos)

package tsdb

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// lockKey identifies a lock file by device and inode.
type lockKey struct {
	dev uint64
	ino uint64
}

// POSIX record locks belong to the process and are dropped when any of its
// descriptors for the file is closed, so they cannot detect contention inside
// one process. fcntlHeld tracks the lock files this process holds; it is
// consulted before a second descriptor is ever opened.
var (
	fcntlMu   sync.Mutex
	fcntlHeld = make(map[lockKey]bool)
)

// dirLock is an exclusive, non-blocking POSIX record lock on <store>/.lock.
// The kernel releases it automatically when the owning process exits.
type dirLock struct {
	f   *os.File
	key lockKey
}

// acquireDirLock takes the exclusive writer lock of storeDir without blocking.
// It returns ErrWriterAlreadyOpen if this or another process holds the lock.
func acquireDirLock(storeDir string) (*dirLock, error) {
	path := filepath.Join(storeDir, lockFileName)
	fcntlMu.Lock()
	defer fcntlMu.Unlock()
	if fi, err := os.Stat(path); err == nil && fcntlHeld[fileLockKey(fi)] { //nolint:gosec // Fixed lock file name inside the store directory.
		return nil, ErrWriterAlreadyOpen
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644) //nolint:gosec // Fixed lock file name inside the store directory.
	if err != nil {
		return nil, fmt.Errorf("tsdb: open lock file: %w", err)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close() // The stat error is the meaningful one.
		return nil, fmt.Errorf("tsdb: stat lock file: %w", err)
	}
	lk := syscall.Flock_t{Type: syscall.F_WRLCK, Whence: io.SeekStart}
	if err := syscall.FcntlFlock(f.Fd(), syscall.F_SETLK, &lk); err != nil {
		_ = f.Close() // The lock error is the meaningful one.
		if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EACCES) {
			return nil, ErrWriterAlreadyOpen
		}
		return nil, fmt.Errorf("tsdb: lock store directory: %w", err)
	}
	key := fileLockKey(fi)
	fcntlHeld[key] = true
	return &dirLock{f: f, key: key}, nil
}

// Release unlocks and closes the lock file. It is safe to call more than once.
func (l *dirLock) Release() error {
	if l == nil || l.f == nil {
		return nil
	}
	fcntlMu.Lock()
	defer fcntlMu.Unlock()
	f := l.f
	l.f = nil
	lk := syscall.Flock_t{Type: syscall.F_UNLCK, Whence: io.SeekStart}
	unlockErr := syscall.FcntlFlock(f.Fd(), syscall.F_SETLK, &lk)
	closeErr := f.Close()
	delete(fcntlHeld, l.key)
	if unlockErr != nil {
		return fmt.Errorf("tsdb: unlock store directory: %w", unlockErr)
	}
	if closeErr != nil {
		return fmt.Errorf("tsdb: close lock file: %w", closeErr)
	}
	return nil
}

// fileLockKey extracts the device and inode of a lock file.
func fileLockKey(fi os.FileInfo) lockKey {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return lockKey{}
	}
	return lockKey{dev: uint64(st.Dev), ino: uint64(st.Ino)} //nolint:unconvert,gosec // Field widths differ by platform.
}
