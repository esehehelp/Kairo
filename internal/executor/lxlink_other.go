//go:build !windows

package executor

import "os"

// lxSymlinkTarget: WSL's symbolic links on NTFS are a Windows matter; on
// Linux a link is a link (os.ModeSymlink).
func lxSymlinkTarget(*os.Root, string) (string, bool) { return "", false }

// copyLXLink: see lxSymlinkTarget.
func copyLXLink(string, string) (bool, error) { return false, nil }
