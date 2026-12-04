//go:build !windows

package executor

func openTree(string) (*treeHandle, error) { return nil, nil }
