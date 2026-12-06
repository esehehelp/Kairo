package executor

import (
	"bytes"
	"io"
)

const windowsPackedMode = 0o666

func executableHead(b []byte) bool {
	return bytes.HasPrefix(b, []byte("#!")) || bytes.HasPrefix(b, []byte("\x7fELF"))
}

func fileHead(f io.ReaderAt) []byte {
	b := make([]byte, 4)
	n, _ := f.ReadAt(b, 0)
	return b[:n]
}
