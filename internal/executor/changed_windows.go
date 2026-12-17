package executor

import (
	"io/fs"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

type fileBasicInfo struct {
	CreationTime, LastAccessTime, LastWriteTime, ChangeTime int64
	FileAttributes                                          uint32
	_                                                       uint32
}

func changedAt(full string, info fs.FileInfo) time.Time {
	at := info.ModTime()
	name, err := windows.UTF16PtrFromString(full)
	if err != nil {
		return at
	}
	h, err := windows.CreateFile(name, windows.FILE_READ_ATTRIBUTES, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return at
	}
	defer windows.CloseHandle(h)
	var basic fileBasicInfo
	if err := windows.GetFileInformationByHandleEx(h, windows.FileBasicInfo, (*byte)(unsafe.Pointer(&basic)), uint32(unsafe.Sizeof(basic))); err != nil {
		return at
	}
	ft := windows.Filetime{LowDateTime: uint32(basic.ChangeTime), HighDateTime: uint32(basic.ChangeTime >> 32)}
	if c := time.Unix(0, ft.Nanoseconds()); c.After(at) {
		at = c
	}
	return at
}
