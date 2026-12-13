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
	"os"
	"syscall"
	"unsafe"
)

const (
	fileDispositionInfo   = 4  // FILE_INFO_BY_HANDLE_CLASS FileDispositionInfo
	fileDispositionInfoEx = 21 // FILE_INFO_BY_HANDLE_CLASS FileDispositionInfoEx

	fileDispositionFlagDelete         = 0x00000001
	fileDispositionFlagPosixSemantics = 0x00000002
	posixDeleteFlags                  = fileDispositionFlagDelete | fileDispositionFlagPosixSemantics

	deleteAccess        = 0x00010000        // DELETE
	errInvalidFunction  = syscall.Errno(1)  // ERROR_INVALID_FUNCTION
	errNotSupported     = syscall.Errno(50) // ERROR_NOT_SUPPORTED
	errInvalidParameter = syscall.Errno(87) // ERROR_INVALID_PARAMETER
)

var procSetFileInformationByHandle = modKernel32.NewProc("SetFileInformationByHandle")

// openSegmentFile opens a segment file like os.OpenFile, but shares it with
// FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE so a writer can delete
// closed segments while concurrent readers still hold them open. Only the
// O_RDONLY, O_RDWR, O_CREATE, and O_EXCL flags are supported.
func openSegmentFile(path string, flag int, perm os.FileMode) (*os.File, error) {
	p, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	access := uint32(syscall.GENERIC_READ)
	if flag&(os.O_RDWR|os.O_WRONLY) != 0 {
		access |= syscall.GENERIC_WRITE
	}
	var disposition uint32
	switch {
	case flag&os.O_CREATE != 0 && flag&os.O_EXCL != 0:
		disposition = syscall.CREATE_NEW
	case flag&os.O_CREATE != 0:
		disposition = syscall.OPEN_ALWAYS
	default:
		disposition = syscall.OPEN_EXISTING
	}
	attrs := uint32(syscall.FILE_ATTRIBUTE_NORMAL)
	if flag&os.O_CREATE != 0 && perm&0o200 == 0 {
		attrs = syscall.FILE_ATTRIBUTE_READONLY
	}
	h, err := syscall.CreateFile(p, access,
		syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
		nil, disposition, attrs, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(h), path), nil
}

// removeSegmentFile deletes a segment file with POSIX semantics: the name
// disappears from the directory immediately, even while readers still hold
// the file open, so directory listings never show a delete-pending segment.
// On file systems or Windows versions without POSIX deletion it falls back to
// removeSegmentFileExclusive.
func removeSegmentFile(path string) error {
	p, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return &os.PathError{Op: "remove", Path: path, Err: err}
	}
	h, err := syscall.CreateFile(p, deleteAccess,
		syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
		nil, syscall.OPEN_EXISTING, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return &os.PathError{Op: "remove", Path: path, Err: err}
	}
	err = setDisposition(h, fileDispositionInfoEx, posixDeleteFlags)
	closeErr := syscall.CloseHandle(h)
	if errors.Is(err, errInvalidParameter) || errors.Is(err, errNotSupported) || errors.Is(err, errInvalidFunction) {
		// The shared handle was closed without a delete disposition, so the
		// file is untouched before the exclusive fallback runs.
		return removeSegmentFileExclusive(path)
	}
	if err != nil {
		return &os.PathError{Op: "remove", Path: path, Err: err}
	}
	if closeErr != nil {
		return &os.PathError{Op: "remove", Path: path, Err: closeErr}
	}
	return nil
}

// removeSegmentFileExclusive deletes a segment with the classic
// delete-on-last-close disposition, but only through an exclusive handle
// (no sharing). If any reader still holds the segment open, the open fails
// with ERROR_SHARING_VIOLATION and the file is left untouched instead of
// lingering in the directory as a delete-pending entry that would look like
// a gap in the segment sequence.
func removeSegmentFileExclusive(path string) error {
	p, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return &os.PathError{Op: "remove", Path: path, Err: err}
	}
	h, err := syscall.CreateFile(p, deleteAccess, 0, nil, syscall.OPEN_EXISTING, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return &os.PathError{Op: "remove", Path: path, Err: err}
	}
	err = setDisposition(h, fileDispositionInfo, 1) // FILE_DISPOSITION_INFO{DeleteFile: TRUE}
	closeErr := syscall.CloseHandle(h)
	if err != nil {
		return &os.PathError{Op: "remove", Path: path, Err: err}
	}
	if closeErr != nil {
		return &os.PathError{Op: "remove", Path: path, Err: closeErr}
	}
	return nil
}

// setDisposition calls SetFileInformationByHandle with a 4-byte disposition
// structure (FILE_DISPOSITION_INFO or FILE_DISPOSITION_INFO_EX).
func setDisposition(h syscall.Handle, class uintptr, value uint32) error {
	r1, _, callErr := procSetFileInformationByHandle.Call(uintptr(h), class,
		uintptr(unsafe.Pointer(&value)), unsafe.Sizeof(value)) //nolint:gosec // Audited: syscall argument kept alive for the call.
	if r1 == 0 {
		return callErr
	}
	return nil
}
