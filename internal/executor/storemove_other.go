//go:build !windows

package executor

import (
	"errors"
	"os"
	"syscall"
)

func longPath(p string) string { return p }

var errCrossDevice error = syscall.EXDEV

func crossDevice(err error) bool { return errors.Is(err, errCrossDevice) }

func syncDir(p string) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
