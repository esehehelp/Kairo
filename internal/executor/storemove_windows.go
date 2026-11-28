//go:build windows

package executor

import (
	"errors"
	"path/filepath"
	"strings"

	"golang.org/x/sys/windows"
)

// longPath is p as \\?\ path, so that a name Windows reserves (aux, nul,
// ...) or a long path is taken as it is.
func longPath(p string) string {
	if strings.HasPrefix(p, `\\`) || !filepath.IsAbs(p) {
		return p
	}
	return `\\?\` + filepath.Clean(p)
}

// errCrossDevice is the error of a rename that would cross volumes.
var errCrossDevice error = windows.ERROR_NOT_SAME_DEVICE

// crossDevice reports whether err is a rename refused for crossing volumes.
func crossDevice(err error) bool { return errors.Is(err, errCrossDevice) }
