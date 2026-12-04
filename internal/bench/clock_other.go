//go:build !windows

package bench

import "time"

var clockBase = time.Now()

func monoNow() int64 { return int64(time.Since(clockBase)) }
