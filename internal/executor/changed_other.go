//go:build !linux && !windows

package executor

import (
	"io/fs"
	"time"
)

func changedAt(_ string, info fs.FileInfo) time.Time { return info.ModTime() }
