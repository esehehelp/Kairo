package executor

import (
	"encoding/binary"
	"io/fs"
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	lxModEA       = "$LXMOD"
	lxRegularFile = 0o100000
	lxFileType    = 0o170000
)

func alignedBytes(n int) []byte {
	words := make([]uint64, (n+7)/8)
	return unsafe.Slice((*byte)(unsafe.Pointer(&words[0])), n)
}

func lxMode(f *os.File) (uint32, bool) {
	list := alignedBytes(5 + len(lxModEA) + 1)
	list[4] = byte(len(lxModEA))
	copy(list[5:], lxModEA)
	out := alignedBytes(64)
	var iosb windows.IO_STATUS_BLOCK
	if err := windows.NtQueryEaFile(windows.Handle(f.Fd()), &iosb, &out[0], uint32(len(out)), true, &list[0], uint32(len(list)), nil, true); err != nil {
		return 0, false
	}
	nameLen, valueLen := int(out[5]), int(binary.LittleEndian.Uint16(out[6:8]))
	at := 8 + nameLen + 1
	if valueLen != 4 || at+4 > len(out) {
		return 0, false
	}
	return binary.LittleEndian.Uint32(out[at : at+4]), true
}

func packedMode(f *os.File, info fs.FileInfo) int64 {
	if m, ok := lxMode(f); ok && m&lxFileType == lxRegularFile {
		return int64(m & 0o7777)
	}
	if executableHead(fileHead(f)) {
		return 0o755
	}
	return int64(info.Mode().Perm())
}
