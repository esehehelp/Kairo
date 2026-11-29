//go:build linux

package executor

import (
	"io/fs"
	"strconv"
	"syscall"
)

// fileIdentity names the file info is of by its device and inode, when it
// has more than one name (a hard link): the copy of a moved store makes the
// others links to the first again.
func fileIdentity(_ string, info fs.FileInfo) (string, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Nlink < 2 {
		return "", false
	}
	return strconv.FormatUint(uint64(st.Dev), 10) + ":" + strconv.FormatUint(st.Ino, 10), true
}
