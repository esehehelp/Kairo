package provider

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type smartEntry struct {
	at time.Time
	d  DiskHealth
	ok bool
}

var smartCache sync.Map

func smartDisk(ctx context.Context, d *DiskHealth, name string) {
	var entry smartEntry
	if cached, found := smartCache.Load(name); found {
		entry = cached.(smartEntry)
	}
	if time.Since(entry.at) >= smartEvery {
		out, _ := commandOutput(ctx, "smartctl", "-j", "-n", "standby", "-H", "-A", "-i", "/dev/"+name)
		var fresh DiskHealth
		if parseSmart(out, &fresh) {
			entry.d, entry.ok = fresh, true
		}
		entry.at = time.Now()
		smartCache.Store(name, entry)
	}
	if !entry.ok {
		return
	}
	s := entry.d
	if d.Model == "" {
		d.Model = s.Model
	}
	d.SmartFailed = s.SmartFailed
	d.CriticalWarning, d.AvailableSpare, d.SpareThreshold, d.PercentageUsed = s.CriticalWarning, s.AvailableSpare, s.SpareThreshold, s.PercentageUsed
	d.MediaErrors, d.UnsafeShutdowns, d.WarningTempMinutes, d.CriticalTempMinutes = s.MediaErrors, s.UnsafeShutdowns, s.WarningTempMinutes, s.CriticalTempMinutes
	d.Reallocated, d.Pending, d.Uncorrectable = s.Reallocated, s.Pending, s.Uncorrectable
}

var kernelEvents diskEventLog

func kernelDiskEvents(ctx context.Context, d *DiskHealth, disk string) {
	kernelEvents.mu.Lock()
	defer kernelEvents.mu.Unlock()
	now := time.Now()
	if now.Sub(kernelEvents.scanned) >= diskEventScan {
		scanKernelLog(ctx, &kernelEvents, now)
	}
	keys := []string{disk}
	if strings.HasPrefix(disk, "nvme") {
		if i := strings.LastIndex(disk, "n"); i > len("nvme") {
			keys = append(keys, disk[:i])
		}
	}
	kernelEvents.apply(d, keys...)
}

func scanKernelLog(ctx context.Context, l *diskEventLog, now time.Time) {
	since := l.since
	if since.IsZero() {
		since = now.Add(-diskEventWindow)
	}
	l.scanned = now
	out, err := commandOutput(ctx, "journalctl", "-k", "-q", "--no-pager", "-o", "short-unix", "--since", "@"+strconv.FormatInt(since.Unix(), 10))
	if err != nil {
		l.unreadable = "kernel log: " + err.Error()
		return
	}
	l.unreadable = ""
	for _, line := range strings.Split(string(out), "\n") {
		at, msg, ok := parseJournalShortUnix(line)
		if !ok || !at.After(since) {
			continue
		}
		isError, devices := kernelLineDevices(msg)
		if !isError {
			continue
		}
		for _, disk := range kernelWholeDisks(devices) {
			l.add(disk, diskEvent{at: at, text: msg})
		}
	}
	l.since = now
	l.prune(now)
}

func kernelWholeDisks(devices []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, dev := range devices {
		var link string
		switch {
		case strings.Contains(dev, ":"):
			link = "/sys/dev/block/" + dev
		case strings.HasPrefix(dev, "nvme") && !strings.Contains(dev[len("nvme"):], "n"):
			if !seen[dev] {
				seen[dev] = true
				out = append(out, dev)
			}
			continue
		default:
			link = "/sys/class/block/" + dev
		}
		dir, err := filepath.EvalSymlinks(link)
		if err != nil {
			continue
		}
		for _, whole := range wholeDisks(dir, 0) {
			name := filepath.Base(whole)
			if !seen[name] {
				seen[name] = true
				out = append(out, name)
			}
		}
	}
	return out
}
