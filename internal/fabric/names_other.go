//go:build !linux

package fabric

import "syscall"

func reuseAddress(_, _ string, _ syscall.RawConn) error { return nil }
