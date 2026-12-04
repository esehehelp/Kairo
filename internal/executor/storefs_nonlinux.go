//go:build !linux

package executor

import (
	"errors"
	"io/fs"
	"os"
)

func chmodDir(*os.Root, string, fs.FileMode) error { return errors.ErrUnsupported }
