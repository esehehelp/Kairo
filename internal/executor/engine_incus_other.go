//go:build !linux

package executor

func newIncusEngine() *incusEngine { return nil }
