//go:build windows

package executor

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"unicode/utf8"
	"unsafe"

	"golang.org/x/sys/windows"
)

// ioReparseTagLXSymlink is the reparse tag of a symbolic link WSL makes on
// NTFS (a Linux container's ln -s on a drive it mounts): Go reports it as an
// irregular file, not as a link, and os.Readlink cannot read it.
const ioReparseTagLXSymlink = 0xA000001D

// lxTarget is the target of a WSL symbolic link's reparse data (tag, data
// length, reserved, then the format version and the target in UTF-8); ok
// is false for another tag or a target that is empty or not UTF-8.
func lxTarget(data []byte) (string, bool) {
	if len(data) < 12 || binary.LittleEndian.Uint32(data) != ioReparseTagLXSymlink {
		return "", false
	}
	end := 8 + int(binary.LittleEndian.Uint16(data[4:]))
	if end < 12 || end > len(data) {
		return "", false
	}
	target := string(data[12:end])
	return target, target != "" && utf8.ValidString(target)
}

// readReparse is the reparse data of the reparse point open at h.
func readReparse(h windows.Handle) ([]byte, error) {
	buf := make([]byte, windows.MAXIMUM_REPARSE_DATA_BUFFER_SIZE)
	var n uint32
	if err := windows.DeviceIoControl(h, windows.FSCTL_GET_REPARSE_POINT, nil, 0, &buf[0], uint32(len(buf)), &n, nil); err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// lxSymlinkTarget is the target of rel under src when it is a WSL symbolic
// link: opened by name relative to its parent's handle, the reparse point
// itself (never followed).
func lxSymlinkTarget(src *os.Root, rel string) (string, bool) {
	parent, err := openTreeEntry(src, filepath.Dir(filepath.FromSlash(rel)), os.O_RDONLY)
	if err != nil {
		return "", false
	}
	defer parent.Close()
	name, err := windows.NewNTUnicodeString(filepath.Base(filepath.FromSlash(rel)))
	if err != nil {
		return "", false
	}
	attrs := windows.OBJECT_ATTRIBUTES{RootDirectory: windows.Handle(parent.Fd()), ObjectName: name}
	attrs.Length = uint32(unsafe.Sizeof(attrs))
	var h windows.Handle
	err = windows.NtCreateFile(&h, windows.FILE_READ_ATTRIBUTES|windows.SYNCHRONIZE, &attrs, &windows.IO_STATUS_BLOCK{}, nil, 0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, windows.FILE_OPEN,
		windows.FILE_SYNCHRONOUS_IO_NONALERT|windows.FILE_OPEN_REPARSE_POINT, 0, 0)
	runtime.KeepAlive(parent)
	if err != nil {
		return "", false
	}
	defer windows.CloseHandle(h)
	data, err := readReparse(h)
	if err != nil {
		return "", false
	}
	return lxTarget(data)
}

// copyLXLink makes dst the same WSL symbolic link as src, when src is one
// (copied false otherwise): its reparse data set on a new, empty file.
func copyLXLink(src, dst string) (copied bool, err error) {
	from, err := windows.UTF16PtrFromString(src)
	if err != nil {
		return false, err
	}
	h, err := windows.CreateFile(from, windows.FILE_READ_ATTRIBUTES, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return false, err
	}
	data, err := readReparse(h)
	windows.CloseHandle(h)
	if errors.Is(err, windows.ERROR_NOT_A_REPARSE_POINT) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, ok := lxTarget(data); !ok {
		return false, nil
	}
	return true, setReparse(dst, data)
}

// setReparse creates path, a new file, as the reparse point data describes
// (removed again if the data cannot be set on it).
func setReparse(path string, data []byte) error {
	to, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	h, err := windows.CreateFile(to, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil,
		windows.CREATE_NEW, windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return err
	}
	var n uint32
	err = windows.DeviceIoControl(h, windows.FSCTL_SET_REPARSE_POINT, &data[0], uint32(len(data)), nil, 0, &n, nil)
	windows.CloseHandle(h)
	if err != nil {
		return errors.Join(err, os.Remove(path))
	}
	return nil
}
