package provider

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/hosthealth"
)

func useReport(t *testing.T) func(r hosthealth.Report) {
	t.Helper()
	path := hosthealth.Shared().Path
	t.Cleanup(func() { hosthealth.Shared().Path = path })
	file := filepath.Join(t.TempDir(), "host-health.json")
	hosthealth.Shared().Path = file
	stamp := time.Now()
	return func(r hosthealth.Report) {
		t.Helper()
		r.Format = hosthealth.Format
		body, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, body, 0o644); err != nil {
			t.Fatal(err)
		}
		stamp = stamp.Add(time.Second)
		if err := os.Chtimes(file, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAnAgentThatIsNotRootTakesItsDisksSmartctlFromHostHealthAndSaysWhenItCannot(t *testing.T) {
	write := useReport(t)
	t.Cleanup(func() { smartCache.Delete("hh-sda") })
	now := time.Now()
	at := func(d time.Duration) string { return now.Add(d).UTC().Format(time.RFC3339Nano) }
	nvme := json.RawMessage(`{"smart_status":{"passed":true},"nvme_smart_health_information_log":{"critical_warning":0,"available_spare":100,"available_spare_threshold":10,"percentage_used":3,"media_errors":0,"unsafe_shutdowns":7}}`)
	write(hosthealth.Report{Disks: map[string]*hosthealth.Reading{"hh-sda": {At: at(-time.Minute), Output: nvme}}})
	var d DiskHealth
	smartFromHostHealth(&d, "hh-sda", now)
	if d.SmartUnreadable != "" || d.PercentageUsed == nil || *d.PercentageUsed != 3 || d.UnsafeShutdowns == nil || *d.UnsafeShutdowns != 7 ||
		d.SmartReadSecondsAgo == nil || *d.SmartReadSecondsAgo != 60 {
		t.Fatalf("a fresh reading: %+v", d)
	}
	write(hosthealth.Report{Disks: map[string]*hosthealth.Reading{"hh-sda": {At: at(0), Output: json.RawMessage(`{"smartctl":{"exit_status":2}}`), Error: "exit status 2"}}})
	d = DiskHealth{}
	smartFromHostHealth(&d, "hh-sda", now)
	if d.SmartUnreadable != "" || d.PercentageUsed == nil {
		t.Fatalf("a disk asleep within half an hour of its last reading: %+v", d)
	}
	d = DiskHealth{}
	smartFromHostHealth(&d, "hh-sda", now.Add(time.Hour))
	if !strings.Contains(d.SmartUnreadable, "exit status 2") || d.PercentageUsed != nil {
		t.Fatalf("an hour on, with no reading since: %+v", d)
	}
	d = DiskHealth{}
	smartFromHostHealth(&d, "hh-missing", now)
	if !strings.Contains(d.SmartUnreadable, "no smartctl reading of hh-missing") {
		t.Fatalf("a disk host-health does not read: %+v", d)
	}
}

func TestAnAgentThatIsNotRootTakesTheKernelsDiskEventsFromHostHealthWhileFresh(t *testing.T) {
	write := useReport(t)
	now := time.Now()
	events := map[string][]KernelEvent{"sda": {{At: now.Add(-time.Hour).UTC().Format(time.RFC3339Nano), Text: "I/O error, dev sda"}, {At: now.Add(-time.Minute).UTC().Format(time.RFC3339Nano), Stall: true, Text: "task blocked"}}}
	body, _ := json.Marshal(events)
	write(hosthealth.Report{Kernel: &hosthealth.Reading{At: now.Add(-time.Minute).UTC().Format(time.RFC3339Nano), Output: body}})
	var l diskEventLog
	eventsFromHostHealth(&l, now)
	var d DiskHealth
	l.apply(&d, "sda")
	if l.unreadable != "" || d.IOErrorsDay != 1 || d.StallsDay != 1 || !strings.Contains(d.LastProblem, "task blocked") {
		t.Fatalf("fresh events: %q %+v", l.unreadable, d)
	}
	eventsFromHostHealth(&l, now.Add(time.Hour))
	if !strings.Contains(l.unreadable, "ago, more than") {
		t.Fatalf("stale events: %q", l.unreadable)
	}
	write(hosthealth.Report{Kernel: &hosthealth.Reading{At: now.UTC().Format(time.RFC3339Nano), Error: "journalctl: exit status 1"}})
	eventsFromHostHealth(&l, now)
	if l.unreadable != "kernel log: journalctl: exit status 1" {
		t.Fatalf("a failed scan: %q", l.unreadable)
	}
	if got := decodeEvents(encodeEvents(map[string][]diskEvent{"sdb": {{at: now.Truncate(time.Second), stall: true, text: "x"}}})); len(got["sdb"]) != 1 || !got["sdb"][0].at.Equal(now.Truncate(time.Second)) || !got["sdb"][0].stall {
		t.Fatalf("events round trip: %+v", got)
	}
}

func TestHostHealthReadsTheHostsOwnDisksNotRemovableOrVirtualOnes(t *testing.T) {
	for name, want := range map[string]bool{"sda": true, "nvme0n1": true, "vda": true, "mmcblk0": true,
		"loop0": false, "zram0": false, "dm-3": false, "sr0": false, "md127": false, "nbd0": false, "mmcblk0boot0": false, "mmcblk0rpmb": false} {
		if got := healthDisk(name, false); got != want {
			t.Fatalf("%s read: %v, want %v", name, got, want)
		}
	}
	if healthDisk("sdb", true) {
		t.Fatal("a removable disk read")
	}
}

func TestASmartctlReadingFromAfterNowIsNotTaken(t *testing.T) {
	write := useReport(t)
	t.Cleanup(func() { smartCache.Delete("hh-future") })
	now := time.Now()
	nvme := json.RawMessage(`{"smart_status":{"passed":true},"nvme_smart_health_information_log":{"percentage_used":3}}`)
	write(hosthealth.Report{Disks: map[string]*hosthealth.Reading{"hh-future": {At: now.Add(time.Hour).UTC().Format(time.RFC3339Nano), Output: nvme}}})
	var d DiskHealth
	smartFromHostHealth(&d, "hh-future", now)
	if !strings.Contains(d.SmartUnreadable, "the clock went back") || d.PercentageUsed != nil {
		t.Fatalf("a reading from after now: %+v", d)
	}
	smartCache.Store("hh-future", smartEntry{at: now.Add(time.Hour), ok: true})
	write(hosthealth.Report{Disks: map[string]*hosthealth.Reading{"hh-future": {At: now.UTC().Format(time.RFC3339Nano), Output: nvme}}})
	d = DiskHealth{}
	smartFromHostHealth(&d, "hh-future", now)
	if d.SmartUnreadable != "" || d.PercentageUsed == nil {
		t.Fatalf("a remembered reading from after now kept a new one out: %+v", d)
	}

	var good DiskHealth
	if !parseSmart(nvme, &good) {
		t.Fatal("the reading does not parse")
	}
	smartCache.Store("hh-future", smartEntry{at: now.Add(-5 * time.Minute), d: good, ok: true})
	write(hosthealth.Report{Disks: map[string]*hosthealth.Reading{"hh-future": {At: now.Add(10 * time.Minute).UTC().Format(time.RFC3339Nano), Output: nvme}}})
	d = DiskHealth{}
	smartFromHostHealth(&d, "hh-future", now)
	if d.SmartUnreadable != "" || d.PercentageUsed == nil || d.SmartReadSecondsAgo == nil || *d.SmartReadSecondsAgo != 300 {
		t.Fatalf("a reading from after now hid one remembered from five minutes ago: %+v", d)
	}

	smartCache.Store("hh-future", smartEntry{at: now, d: good, ok: true})
	write(hosthealth.Report{Disks: map[string]*hosthealth.Reading{"hh-future": {At: now.UTC().Format(time.RFC3339Nano), Output: nvme}}})
	smartFromHostHealth(&DiskHealth{}, "hh-future", now.Add(-2*time.Minute))
	if e, _ := smartCache.Load("hh-future"); !e.(smartEntry).ok || !e.(smartEntry).at.Equal(now) {
		t.Fatalf("a caller two minutes late put aside what was read: %+v", e)
	}
}
