package executor

import (
	"io/fs"
	"syscall"
	"time"
)

func changedAt(_ string, info fs.FileInfo) time.Time {
	at := info.ModTime()
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		if c := time.Unix(int64(st.Ctim.Sec), int64(st.Ctim.Nsec)); c.After(at) {
			at = c
		}
	}
	return at
}
