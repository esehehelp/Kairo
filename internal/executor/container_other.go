//go:build !linux

package executor

import (
	"context"
	"time"
)

func runContainerHelpers([]string) {}

const (
	containerSweepInterval = time.Hour
	containerSweepTimeout  = time.Minute
)

func SetImageCacheDays(context.Context, int) error { return nil }

func SetPoolVolumeSize(context.Context, int) error { return nil }
