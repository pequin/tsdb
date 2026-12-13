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

//go:build windows

package tsdb

import (
	"errors"
	"fmt"
	"path/filepath"
	"syscall"
	"unsafe"
)

const (
	lockfileFailImmediately = 0x00000001
	lockfileExclusiveLock   = 0x00000002
	errLockViolation        = syscall.Errno(33) // ERROR_LOCK_VIOLATION
)

var (
	modKernel32      = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = modKernel32.NewProc("LockFileEx")
	procUnlockFileEx = modKernel32.NewProc("UnlockFileEx")
)

// dirLock is an exclusive, non-blocking kernel byte-range lock on <store>/.lock.
// The kernel releases it automatically when the owning process exits.
type dirLock struct {
	h syscall.Handle
}

// acquireDirLock takes the exclusive writer lock of storeDir without blocking.
// It returns ErrWriterAlreadyOpen if another handle holds the lock.
func acquireDirLock(storeDir string) (*dirLock, error) {
	path, err := syscall.UTF16PtrFromString(filepath.Join(storeDir, lockFileName))
	if err != nil {
		return nil, fmt.Errorf("tsdb: open lock file: %w", err)
	}
	h, err := syscall.CreateFile(path,
		syscall.GENERIC_READ|syscall.GENERIC_WRITE,
		syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE,
		nil,
		syscall.OPEN_ALWAYS,
		syscall.FILE_ATTRIBUTE_NORMAL,
		0)
	if err != nil {
		return nil, fmt.Errorf("tsdb: open lock file: %w", err)
	}
	var ol syscall.Overlapped
	r1, _, callErr := procLockFileEx.Call(uintptr(h),
		lockfileExclusiveLock|lockfileFailImmediately,
		0, 1, 0, uintptr(unsafe.Pointer(&ol))) //nolint:gosec // Audited: syscall argument kept alive for the call.
	if r1 == 0 {
		_ = syscall.CloseHandle(h) // The lock error is the meaningful one.
		if errors.Is(callErr, errLockViolation) {
			return nil, ErrWriterAlreadyOpen
		}
		return nil, fmt.Errorf("tsdb: lock store directory: %w", callErr)
	}
	return &dirLock{h: h}, nil
}

// Release unlocks and closes the lock file. It is safe to call more than once.
func (l *dirLock) Release() error {
	if l == nil || l.h == 0 {
		return nil
	}
	h := l.h
	l.h = 0
	var ol syscall.Overlapped
	r1, _, unlockErr := procUnlockFileEx.Call(uintptr(h), 0, 1, 0, uintptr(unsafe.Pointer(&ol))) //nolint:gosec // Audited: syscall argument kept alive for the call.
	closeErr := syscall.CloseHandle(h)
	if r1 == 0 {
		return fmt.Errorf("tsdb: unlock store directory: %w", unlockErr)
	}
	if closeErr != nil {
		return fmt.Errorf("tsdb: close lock file: %w", closeErr)
	}
	return nil
}
