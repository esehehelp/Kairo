package thinpool

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"kairo/internal/extcmd"
	"kairo/internal/hosthealth"
)

const (
	lvsTimeout = 30 * time.Second
	lvsFresh   = 45 * time.Second
)

var lastReadingAt atomic.Int64

func reported() ([]Volume, error) {
	c := hosthealth.Shared()
	rep, err := c.Report()
	kind := "unreadable"
	switch {
	case errors.Is(err, fs.ErrNotExist):
		kind = "missing"
	case errors.Is(err, hosthealth.ErrFormat):
		kind = "format"
	case err != nil:
	case rep.LVS == nil:
		kind, err = "no-reading", errors.New("host-health holds no reading of lvs")
	case rep.LVS.Error != "":
		kind, err = "failed", fmt.Errorf("host-health could not read lvs: %s", rep.LVS.Error)
	default:
		if _, err = rep.LVS.Fresh(time.Now(), lvsFresh); err != nil {
			kind, err = "stale", fmt.Errorf("host-health's lvs: %w", err)
		}
	}
	var vols []Volume
	if err == nil {
		if vols, err = ParseReport(rep.LVS.Output); err != nil {
			kind = "unparsable"
		}
	}
	if err != nil {
		c.SayOnce("lvs "+kind, "thin pools are not known: an agent that is not root reads them from host-health", "error", err)
		return nil, err
	}
	if at, err := time.Parse(time.RFC3339Nano, rep.LVS.At); err == nil {
		lastReadingAt.Store(at.UnixNano())
	}
	c.Forget("lvs ")
	return vols, nil
}

func lvs(ctx context.Context, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, lvsTimeout)
	defer cancel()
	return extcmd.Output(ctx, "lvs", args...)
}

func HostHealthAge() (time.Duration, bool) {
	at := lastReadingAt.Load()
	if !fromHostHealth.Load() || at == 0 {
		return 0, false
	}
	return time.Since(time.Unix(0, at)), true
}

func Read(ctx context.Context, pool string) (Usage, error) {
	if fromHostHealth.Load() {
		vols, err := reported()
		if err != nil {
			return Usage{}, fmt.Errorf("thin pool %s: %w", pool, err)
		}
		return ReadFrom(vols, pool)
	}
	out, err := lvs(ctx, "--noheadings", "--nosuffix", "--units", "b", "-o", "lv_size,data_percent,metadata_percent", pool)
	if err != nil {
		return Usage{}, fmt.Errorf("thin pool %s: %w", pool, err)
	}
	return Parse(pool, string(out))
}

func Volumes(ctx context.Context, pool string) (string, error) {
	if fromHostHealth.Load() {
		vols, err := reported()
		if err != nil {
			return "", fmt.Errorf("thin pool %s's volumes: %w", pool, err)
		}
		return VolumesFrom(vols, pool)
	}
	vg, lv, ok := strings.Cut(pool, "/")
	if !ok {
		return "", fmt.Errorf("thin pool %s: not VG/LV", pool)
	}
	out, err := lvs(ctx, "--noheadings", "--units", "b", "--nosuffix", "-o", "lv_name,lv_size,data_percent", "-S", "pool_lv="+lv, vg)
	if err != nil {
		return "", fmt.Errorf("thin pool %s's volumes: %w", pool, err)
	}
	return string(out), nil
}

func Health(ctx context.Context, pool string) (string, error) {
	if fromHostHealth.Load() {
		vols, err := reported()
		if err != nil {
			return "", fmt.Errorf("thin pool %s: %w", pool, err)
		}
		return HealthFrom(vols, pool)
	}
	out, err := lvs(ctx, "--noheadings", "-o", "lv_health_status", pool)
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

type read struct {
	usage Usage
	at    time.Time
}

var usages sync.Map

const usageKept = 10 * time.Minute

func Behind(ctx context.Context, path string) string {
	cached, known := backings.Load(path)
	if known && time.Since(cached.(backing).at) < 10*time.Minute {
		return cached.(backing).pool
	}
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		return ""
	}
	dev := uint64(st.Dev)
	var pool string
	if fromHostHealth.Load() {
		vols, err := reported()
		if err != nil {
			if known {
				return cached.(backing).pool
			}
			return ""
		}
		pool = BackingFrom(vols, int64(unix.Major(dev)), int64(unix.Minor(dev)))
	} else {
		out, err := lvs(ctx, "--noheadings", "--separator", " ", "-o", "vg_name,pool_lv,lv_kernel_major,lv_kernel_minor")
		if err != nil {
			if known {
				return cached.(backing).pool
			}
			return ""
		}
		pool = ParseBacking(string(out), int64(unix.Major(dev)), int64(unix.Minor(dev)))
	}
	backings.Store(path, backing{pool: pool, at: time.Now()})
	return pool
}

func Cap(ctx context.Context, path string, free int64) int64 {
	pool := Behind(ctx, path)
	if pool == "" {
		return free
	}
	u, err := Read(ctx, pool)
	if err == nil {
		usages.Store(pool, read{usage: u, at: time.Now()})
	} else if last, ok := usages.Load(pool); ok && time.Since(last.(read).at) < usageKept {
		u = last.(read).usage
	} else {
		return free
	}
	if _, room := u.Room(); room < free {
		return room
	}
	return free
}
