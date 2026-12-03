//go:build windows

package executor

import (
	"fmt"
	"io/fs"

	"golang.org/x/sys/windows"
)

func keepOwner(string, fs.FileInfo) error { return nil }

func dirIdentity(path string) (string, bool) {
	name, err := windows.UTF16PtrFromString(longPath(path))
	if err != nil {
		return "", false
	}
	h, err := windows.CreateFile(name, 0, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return "", false
	}
	defer windows.CloseHandle(h)
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return "", false
	}
	return fmt.Sprintf("%x:%x:%x", info.VolumeSerialNumber, info.FileIndexHigh, info.FileIndexLow), true
}

// fileIdentity names the file at path by its volume and file index, when it
// has more than one name (a hard link): the copy of a moved store makes the
// others links to the first again.
func fileIdentity(path string, _ fs.FileInfo) (string, bool) {
	name, err := windows.UTF16PtrFromString(longPath(path))
	if err != nil {
		return "", false
	}
	h, err := windows.CreateFile(name, 0, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return "", false
	}
	defer windows.CloseHandle(h)
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil || info.NumberOfLinks < 2 {
		return "", false
	}
	return fmt.Sprintf("%x:%x:%x", info.VolumeSerialNumber, info.FileIndexHigh, info.FileIndexLow), true
}
