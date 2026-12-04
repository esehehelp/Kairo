//go:build !windows

package executor

func renameTransient(error) bool { return false }
