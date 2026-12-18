package executor

import (
	"errors"
	"path/filepath"
	"strings"

	"golang.org/x/sys/windows"
)

func longPath(p string) string {
	if strings.HasPrefix(p, `\\`) || !filepath.IsAbs(p) {
		return p
	}
	return `\\?\` + filepath.Clean(p)
}

var errCrossDevice error = windows.ERROR_NOT_SAME_DEVICE

func crossDevice(err error) bool { return errors.Is(err, errCrossDevice) }

func syncDir(string) error { return nil }
