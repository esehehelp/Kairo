package provider

import (
	"strings"
	"testing"
	"time"
)

func TestSmartReportsOfAnNVMeAndASATADisk(t *testing.T) {
	var nvme DiskHealth
	if !parseSmart([]byte(`{"model_name":"Samsung SSD 960 EVO 500GB","smart_status":{"passed":true},"nvme_smart_health_information_log":{"critical_warning":0,"available_spare":100,"available_spare_threshold":10,"percentage_used":51,"media_errors":1,"unsafe_shutdowns":458,"warning_temp_time":0,"critical_comp_time":0}}`), &nvme) {
		t.Fatal("an NVMe report not read")
	}
	if nvme.Model != "Samsung SSD 960 EVO 500GB" || *nvme.PercentageUsed != 51 || *nvme.MediaErrors != 1 || *nvme.AvailableSpare != 100 || *nvme.SpareThreshold != 10 || nvme.SmartFailed {
		t.Fatalf("%+v", nvme)
	}
	var sata DiskHealth
	if !parseSmart([]byte(`{"smart_status":{"passed":false},"ata_smart_attributes":{"table":[{"id":5,"raw":{"value":8}},{"id":197,"raw":{"value":2}},{"id":198,"raw":{"value":1}},{"id":9,"raw":{"value":23225}}]}}`), &sata) {
		t.Fatal("a SATA report not read")
	}
	if !sata.SmartFailed || *sata.Reallocated != 8 || *sata.Pending != 2 || *sata.Uncorrectable != 1 || sata.PercentageUsed != nil {
		t.Fatalf("%+v", sata)
	}
	var asleep DiskHealth
	if parseSmart([]byte(`{"power_mode":"STANDBY"}`), &asleep) || parseSmart([]byte("smartctl: not found"), &asleep) {
		t.Fatal("a disk in standby or no smartctl read as a report")
	}
}

func TestKernelStorageErrorsNameTheirDevices(t *testing.T) {
	at, msg, ok := parseJournalShortUnix("1795501498.123456 pve1 kernel: Buffer I/O error on device dm-9, logical block 2238448")
	if !ok || at.Unix() != 1795501498 || !strings.HasPrefix(msg, "Buffer I/O error") {
		t.Fatalf("%v %q %v", at, msg, ok)
	}
	for line, want := range map[string]string{
		"Buffer I/O error on device dm-9, logical block 2238448":                                                                    "dm-9",
		"EXT4-fs (dm-6): failed to convert unwritten extents to written extents -- potential data loss!  (inode 1220966, error -5)": "dm-6",
		"device-mapper: thin: 252:4: switching pool to out-of-data-space (error IO) mode":                                           "252:4",
		"nvme nvme0: I/O 123 QID 4 timeout, aborting":                                                                               "nvme0",
		"blk_update_request: I/O error, dev sda, sector 123 op 0x0:(READ)":                                                          "sda",
	} {
		isError, devices := kernelLineDevices(line)
		if !isError || len(devices) == 0 || devices[0] != want {
			t.Fatalf("%q: %v %v", line, isError, devices)
		}
	}
	if isError, _ := kernelLineDevices("EXT4-fs (dm-6): mounted filesystem 428fec86 r/w with ordered data mode"); isError {
		t.Fatal("a mount taken for an error")
	}
}

func TestWindowsDiskEventsNameTheirDisk(t *testing.T) {
	system := `<Event xmlns="http://schemas.microsoft.com/win/2004/08/events/event"><System><Provider Name="disk"/><EventID Qualifiers="32772">51</EventID><Level>3</Level><TimeCreated SystemTime="2026-11-28T17:39:13.5000000Z"/></System><EventData><Data>\Device\Harddisk2\DR2</Data><Data></Data></EventData></Event>` +
		`<Event xmlns="http://schemas.microsoft.com/win/2004/08/events/event"><System><Provider Name="Ntfs"/><EventID>50</EventID><Level>3</Level><TimeCreated SystemTime="2026-11-28T17:39:14Z"/></System><EventData><Data>F:\_kairo-volatile\outputs\x\step.pt</Data></EventData></Event>`
	got := parseWindowsEvents(system, false)
	if len(got) != 2 || got[0].disk != 2 || got[0].stall || got[1].drive != "F:" || got[1].disk != -1 || !strings.Contains(got[1].description, "Ntfs 50") {
		t.Fatalf("%+v", got)
	}
	storport := `<Event xmlns="http://schemas.microsoft.com/win/2004/08/events/event"><System><Provider Name="Microsoft-Windows-StorPort" Guid="{c4636a1e-7986-4646-bf10-7bc3b4a76e8e}"/><EventID>557</EventID><Level>3</Level><TimeCreated SystemTime="2026-11-24T01:17:00Z"/></System><EventData><Data Name="MiniportName">stornvme</Data><Data Name="ProductId">XF-2TB 2280                             </Data><Data Name="Threshold_ms">30000</Data></EventData></Event>` +
		`<Event xmlns="http://schemas.microsoft.com/win/2004/08/events/event"><System><Provider Name="Microsoft-Windows-StorPort"/><EventID>524</EventID><Level>2</Level><TimeCreated SystemTime="2026-11-24T01:18:00Z"/></System><EventData><Data Name="MiniportName">stornvme</Data></EventData></Event>`
	got = parseWindowsEvents(storport, true)
	if len(got) != 1 || !got[0].stall || got[0].product != "XF-2TB 2280" || got[0].at != time.Date(2026, 11, 24, 1, 17, 0, 0, time.UTC) {
		t.Fatalf("%+v", got)
	}
}

func TestDiskEventsAreCountedForADayUnderEveryKeyOnce(t *testing.T) {
	now := time.Now()
	var l diskEventLog
	l.add("PhysicalDrive2", diskEvent{at: now.Add(-2 * time.Hour), text: "disk 51"})
	l.add("model:XF-2TB 2280", diskEvent{at: now.Add(-time.Hour), stall: true, text: "an I/O took more than 30 s"})
	l.add("PhysicalDrive2", diskEvent{at: now.Add(-30 * time.Hour), text: "old"})
	l.prune(now)
	d := DiskHealth{Disk: "PhysicalDrive2", Model: "XF-2TB 2280"}
	l.apply(&d, "PhysicalDrive2", "model:XF-2TB 2280")
	if d.IOErrorsDay != 1 || d.StallsDay != 1 || !strings.HasSuffix(d.LastProblem, "an I/O took more than 30 s") || !d.Watched {
		t.Fatalf("%+v", d)
	}
}
