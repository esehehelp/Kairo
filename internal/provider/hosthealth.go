package provider

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"kairo/internal/hosthealth"
)

var disksFromHostHealth atomic.Bool

type smartEntry struct {
	at time.Time
	d  DiskHealth
	ok bool
}

var smartCache sync.Map

var smartMu sync.Mutex

func ReadDisksFromHostHealth(on bool) { disksFromHostHealth.Store(on) }

const (
	smartFresh  = 3 * smartEvery
	eventsFresh = 3 * diskEventScan
)

type KernelEvent struct {
	At    string `json:"at"`
	Stall bool   `json:"stall,omitempty"`
	Text  string `json:"text"`
}

var bootArea = regexp.MustCompile(`^mmcblk\d+(boot\d+|rpmb)$`)

func healthDisk(name string, removable bool) bool {
	if removable || bootArea.MatchString(name) {
		return false
	}
	for _, prefix := range []string{"loop", "ram", "zram", "dm-", "sr", "md", "fd", "nbd", "zd"} {
		if strings.HasPrefix(name, prefix) {
			return false
		}
	}
	return true
}

func encodeEvents(byDisk map[string][]diskEvent) map[string][]KernelEvent {
	out := map[string][]KernelEvent{}
	for disk, events := range byDisk {
		for _, e := range events {
			out[disk] = append(out[disk], KernelEvent{At: e.at.UTC().Format(time.RFC3339Nano), Stall: e.stall, Text: e.text})
		}
	}
	return out
}

func decodeEvents(in map[string][]KernelEvent) map[string][]diskEvent {
	out := map[string][]diskEvent{}
	for disk, events := range in {
		for _, e := range events {
			at, err := time.Parse(time.RFC3339Nano, e.At)
			if err != nil {
				continue
			}
			out[disk] = append(out[disk], diskEvent{at: at, stall: e.Stall, text: e.Text})
		}
	}
	return out
}

func applySmart(d *DiskHealth, s DiskHealth) {
	if d.Model == "" {
		d.Model = s.Model
	}
	d.SmartFailed = s.SmartFailed
	d.CriticalWarning, d.AvailableSpare, d.SpareThreshold, d.PercentageUsed = s.CriticalWarning, s.AvailableSpare, s.SpareThreshold, s.PercentageUsed
	d.MediaErrors, d.UnsafeShutdowns, d.WarningTempMinutes, d.CriticalTempMinutes = s.MediaErrors, s.UnsafeShutdowns, s.WarningTempMinutes, s.CriticalTempMinutes
	d.Reallocated, d.Pending, d.Uncorrectable = s.Reallocated, s.Pending, s.Uncorrectable
}

func smartFromHostHealth(d *DiskHealth, name string, now time.Time) {
	smartMu.Lock()
	defer smartMu.Unlock()
	var entry smartEntry
	if cached, found := smartCache.Load(name); found {
		entry = cached.(smartEntry)
	}
	if entry.at.After(now.Add(time.Minute)) {
		entry = smartEntry{}
		smartCache.Delete(name)
	}
	reason := ""
	future := false
	rep, err := hosthealth.Shared().Report()
	switch r := rep.Disks[name]; {
	case err != nil:
		reason = err.Error()
	case r == nil:
		reason = "host-health holds no smartctl reading of " + name
	default:
		at, err := time.Parse(time.RFC3339Nano, r.At)
		if err != nil {
			reason = fmt.Sprintf("host-health's smartctl reading of %s is of no time %q", name, r.At)
			break
		}
		if at.After(now.Add(time.Minute)) {
			reason, future = fmt.Sprintf("host-health read %s's smartctl at %s, after now: the clock went back", name, r.At), true
			break
		}
		if at.After(entry.at) {
			var fresh DiskHealth
			if parseSmart(r.Output, &fresh) {
				entry.d, entry.ok, entry.at = fresh, true, at
				smartCache.Store(name, entry)
			} else if r.Error != "" {
				reason = "smartctl: " + r.Error
			} else {
				reason = "smartctl said nothing readable of " + name
			}
		}
	}
	if !future && entry.ok && now.Sub(entry.at) <= smartFresh {
		applySmart(d, entry.d)
		ago := math.Round(now.Sub(entry.at).Seconds())
		d.SmartReadSecondsAgo = &ago
		return
	}
	if reason == "" {
		reason = fmt.Sprintf("host-health has read %s's smartctl last %s ago", name, now.Sub(entry.at).Round(time.Second))
	}
	d.SmartUnreadable = reason
}

func eventsFromHostHealth(l *diskEventLog, now time.Time) {
	rep, err := hosthealth.Shared().Report()
	switch r := rep.Kernel; {
	case err != nil:
		l.unreadable = "kernel log: " + err.Error()
	case r == nil:
		l.unreadable = "kernel log: host-health holds no reading of it"
	case r.Error != "":
		l.unreadable = "kernel log: " + r.Error
	default:
		if _, err := r.Fresh(now, eventsFresh); err != nil {
			l.unreadable = "kernel log: host-health's reading: " + err.Error()
			return
		}
		var events map[string][]KernelEvent
		if err := json.Unmarshal(r.Output, &events); err != nil {
			l.unreadable = "kernel log: host-health's reading: " + err.Error()
			return
		}
		l.byDisk, l.unreadable, l.scanned = decodeEvents(events), "", now
	}
}
