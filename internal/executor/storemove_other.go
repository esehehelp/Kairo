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
	if err := f.Sync(); err != nil && !dirSyncUnsupported(err) {
		return err
	}
	return nil
}

func dirSyncUnsupported(err error) bool {
	return errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EOPNOTSUPP)
}
