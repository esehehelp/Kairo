//go:build !linux

package thinpool

import (
	"context"
	"errors"
)

func Read(pool string) (Usage, error) {
	return Usage{}, errors.New("thin pool " + pool + ": LVM is Linux's")
}

func Health(_ context.Context, pool string) (string, error) {
	return "", errors.New("thin pool " + pool + ": LVM is Linux's")
}

func Behind(string) string { return "" }

func Cap(_ string, free int64) int64 { return free }
