//go:build !linux && !windows

package executor

import "io/fs"

func keepOwner(string, fs.FileInfo) error { return nil }

func dirIdentity(string) (string, bool) { return "", false }

// fileIdentity: hard links are kept on Linux and Windows only; elsewhere
// each name is copied as its own file.
func fileIdentity(string, fs.FileInfo) (string, bool) { return "", false }
