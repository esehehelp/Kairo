//go:build !windows

package executor

import (
	"io/fs"
	"os"
)

func packedMode(_ *os.File, info fs.FileInfo) int64 {
	return int64(info.Mode().Perm())
}
