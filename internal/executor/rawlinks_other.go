//go:build !linux

package executor

func linkCount(string) (uint64, error) { return 1, nil }
