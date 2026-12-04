//go:build !linux && !windows

package executor

import "io/fs"

func keepOwner(string, fs.FileInfo) error { return nil }

func dirIdentity(string) (string, bool) { return "", false }

func fileIdentity(string, fs.FileInfo) (string, bool) { return "", false }
