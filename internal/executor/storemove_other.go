//go:build !windows

package executor

import (
	"errors"
	"syscall"
)

// longPath is p (only Windows needs another spelling).
func longPath(p string) string { return p }

// errCrossDevice is the error of a rename that would cross devices.
var errCrossDevice error = syscall.EXDEV

// crossDevice reports whether err is a rename refused for crossing devices.
func crossDevice(err error) bool { return errors.Is(err, errCrossDevice) }
