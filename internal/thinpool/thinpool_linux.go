package thinpool

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func Read(pool string) (Usage, error) {
	out, err := exec.Command("lvs", "--noheadings", "--nosuffix", "--units", "b", "-o", "lv_size,data_percent,metadata_percent", pool).Output()
	if err != nil {
		return Usage{}, fmt.Errorf("thin pool %s: %w", pool, err)
	}
	return Parse(pool, string(out))
}

func Health(ctx context.Context, pool string) (string, error) {
	out, err := exec.CommandContext(ctx, "lvs", "--noheadings", "-o", "lv_health_status", pool).Output()
	if err != nil {
		return "", fmt.Errorf("thin pool %s: %w", pool, err)
	}
	return strings.TrimSpace(string(out)), nil
}

type backing struct {
	pool string
	at   time.Time
}

var backings sync.Map

func Behind(path string) string {
	if cached, ok := backings.Load(path); ok && time.Since(cached.(backing).at) < 10*time.Minute {
		return cached.(backing).pool
	}
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		return ""
	}
	dev := uint64(st.Dev)
	pool := ""
	if out, err := exec.Command("lvs", "--noheadings", "--separator", " ", "-o", "vg_name,pool_lv,lv_kernel_major,lv_kernel_minor").Output(); err == nil {
		pool = ParseBacking(string(out), int64(unix.Major(dev)), int64(unix.Minor(dev)))
	}
	backings.Store(path, backing{pool: pool, at: time.Now()})
	return pool
}

func Cap(path string, free int64) int64 {
	pool := Behind(path)
	if pool == "" {
		return free
	}
	u, err := Read(pool)
	if err != nil {
		return free
	}
	if _, room := u.Room(); room < free {
		return room
	}
	return free
}
