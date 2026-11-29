//go:build !linux && !windows

package executor

import "io/fs"

// fileIdentity: hard links are kept on Linux and Windows only; elsewhere
// each name is copied as its own file.
func fileIdentity(string, fs.FileInfo) (string, bool) { return "", false }
