package provider

import (
	"context"
	"strconv"
	"strings"
	"time"
)

var windowsEvents diskEventLog

const systemDiskQuery = `*[System[Provider[@Name='disk' or @Name='Ntfs' or @Name='Microsoft-Windows-Ntfs' or @Name='stornvme' or @Name='storahci' or @Name='volmgr' or @Name='uaspstor' or @Name='UASPStor'] and (Level=1 or Level=2 or Level=3) and TimeCreated[timediff(@SystemTime) <= %d]]]`

const storportQuery = `*[System[(EventID=557 or EventID=550 or EventID=500) and TimeCreated[timediff(@SystemTime) <= %d]]]`

func windowsDiskEvents(ctx context.Context, d *DiskHealth, number uint32) {
	windowsEvents.mu.Lock()
	defer windowsEvents.mu.Unlock()
	now := time.Now()
	if now.Sub(windowsEvents.scanned) >= diskEventScan {
		scanWindowsEvents(ctx, &windowsEvents, now)
	}
	keys := []string{"PhysicalDrive" + strconv.Itoa(int(number))}
	if d.Model != "" {
		keys = append(keys, "model:"+strings.ToUpper(strings.TrimSpace(d.Model)))
	}
	windowsEvents.apply(d, keys...)
}

func queryEvents(ctx context.Context, channel, query string, window time.Duration) (string, error) {
	q := strings.Replace(query, "%d", strconv.FormatInt(window.Milliseconds()+60000, 10), 1)
	out, err := commandOutput(ctx, "wevtutil", "qe", channel, "/q:"+q, "/f:xml", "/c:2000", "/rd:true")
	return string(out), err
}

func scanWindowsEvents(ctx context.Context, l *diskEventLog, now time.Time) {
	since := l.since
	if since.IsZero() {
		since = now.Add(-diskEventWindow)
	}
	l.scanned = now
	var problems []string
	add := func(events []windowsDiskEvent) {
		for _, e := range events {
			if !e.at.After(since) {
				continue
			}
			var keys []string
			if e.disk >= 0 {
				keys = append(keys, "PhysicalDrive"+strconv.Itoa(e.disk))
			}
			if e.drive != "" {
				if disks, err := volumeDisks(e.drive); err == nil {
					for _, n := range disks {
						keys = append(keys, "PhysicalDrive"+strconv.Itoa(int(n)))
					}
				}
			}
			if e.product != "" {
				keys = append(keys, "model:"+strings.ToUpper(e.product))
			}
			for _, key := range keys[:min(len(keys), 1)] {
				l.add(key, diskEvent{at: e.at, stall: e.stall, text: e.description})
			}
		}
	}
	if body, err := queryEvents(ctx, "System", systemDiskQuery, now.Sub(since)); err != nil {
		problems = append(problems, "System log: "+err.Error())
	} else {
		add(parseWindowsEvents(body, false))
	}
	if body, err := queryEvents(ctx, "Microsoft-Windows-Storage-Storport/Operational", storportQuery, now.Sub(since)); err != nil {
		problems = append(problems, "Storport log: "+err.Error())
	} else {
		add(parseWindowsEvents(body, true))
	}
	l.unreadable = strings.Join(problems, "; ")
	l.since = now
	l.prune(now)
}
