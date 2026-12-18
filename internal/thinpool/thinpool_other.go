//go:build !linux

package thinpool

import (
	"context"
	"errors"
	"time"
)

func Read(_ context.Context, pool string) (Usage, error) {
	return Usage{}, errors.New("thin pool " + pool + ": LVM is Linux's")
}

func Health(_ context.Context, pool string) (string, error) {
	return "", errors.New("thin pool " + pool + ": LVM is Linux's")
}

func Volumes(_ context.Context, pool string) (string, error) {
	return "", errors.New("thin pool " + pool + ": LVM is Linux's")
}

func Behind(context.Context, string) string { return "" }

func Cap(_ context.Context, _ string, free int64) int64 { return free }

func HostHealthAge() (time.Duration, bool) { return 0, false }
