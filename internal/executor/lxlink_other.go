//go:build !windows

package executor

import "os"

func lxSymlinkTarget(*os.Root, string) (string, bool) { return "", false }

func copyLXLink(string, string) (bool, error) { return false, nil }
