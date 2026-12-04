//go:build !windows

package executor

import (
	"errors"
	"syscall"
)

func longPath(p string) string { return p }

var errCrossDevice error = syscall.EXDEV

func crossDevice(err error) bool { return errors.Is(err, errCrossDevice) }
