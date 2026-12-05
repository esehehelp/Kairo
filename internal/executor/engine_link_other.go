//go:build !windows

package executor

import "os"

func makeDirLink(link, target string) error {
	return os.Symlink(target, link)
}

func wslcSessionProcs() ([]sessionProc, error) { return nil, nil }

func killSessionProc(sessionProc) error { return nil }
