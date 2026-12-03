package provider

import (
	"encoding/json"
	"encoding/xml"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	diskEventWindow = 24 * time.Hour
	diskEventScan   = 5 * time.Minute
	smartEvery      = 10 * time.Minute
)

type diskEvent struct {
	at    time.Time
	stall bool
	text  string
}

type diskEventLog struct {
	mu         sync.Mutex
	scanned    time.Time
	since      time.Time
	byDisk     map[string][]diskEvent
	unreadable string
}

func (l *diskEventLog) add(disk string, e diskEvent) {
	if l.byDisk == nil {
		l.byDisk = map[string][]diskEvent{}
	}
	l.byDisk[disk] = append(l.byDisk[disk], e)
}

func (l *diskEventLog) prune(now time.Time) {
	for disk, events := range l.byDisk {
		kept := events[:0]
		for _, e := range events {
			if now.Sub(e.at) <= diskEventWindow {
				kept = append(kept, e)
			}
		}
		if len(kept) == 0 {
			delete(l.byDisk, disk)
		} else {
			l.byDisk[disk] = kept
		}
	}
}

func (l *diskEventLog) apply(d *DiskHealth, keys ...string) {
	var last diskEvent
	for _, key := range keys {
		for _, e := range l.byDisk[key] {
			if e.stall {
				d.StallsDay++
			} else {
				d.IOErrorsDay++
			}
			if e.at.After(last.at) {
				last = e
			}
		}
	}
	if last.text != "" {
		d.LastProblem = last.at.UTC().Format(time.RFC3339) + " " + last.text
	}
	d.EventsUnreadable = l.unreadable
	d.Watched = true
}

var kernelStorageError = regexp.MustCompile(`I/O error|EXT4-fs error|XFS .*[Ee]rror|failed to convert unwritten extents|critical medium error|Medium Error|Unrecovered read error|out-of-data-space|error IO mode|blk_update_request|failed command|hard resetting link|controller is down|I/O \d+ QID \d+ timeout|resetting controller|Abort status`)

var kernelDevice = regexp.MustCompile(`\b(dm-\d+|sd[a-z]+|nvme\d+n\d+|nvme\d+|vd[a-z]+|mmcblk\d+)\b|\b(\d+):(\d+):`)

func kernelLineDevices(line string) (bool, []string) {
	if !kernelStorageError.MatchString(line) {
		return false, nil
	}
	var devices []string
	for _, m := range kernelDevice.FindAllStringSubmatch(line, -1) {
		if m[1] != "" {
			devices = append(devices, m[1])
		} else {
			devices = append(devices, m[2]+":"+m[3])
		}
	}
	return true, devices
}

func parseJournalShortUnix(line string) (time.Time, string, bool) {
	stamp, rest, ok := strings.Cut(strings.TrimSpace(line), " ")
	if !ok {
		return time.Time{}, "", false
	}
	secs, err := strconv.ParseFloat(stamp, 64)
	if err != nil {
		return time.Time{}, "", false
	}
	if _, msg, found := strings.Cut(rest, "kernel: "); found {
		rest = msg
	}
	if len(rest) > 200 {
		rest = rest[:200]
	}
	return time.Unix(0, int64(secs*1e9)), rest, true
}

type smartReport struct {
	SmartStatus *struct {
		Passed bool `json:"passed"`
	} `json:"smart_status"`
	NVMe *struct {
		CriticalWarning         int64 `json:"critical_warning"`
		AvailableSpare          int64 `json:"available_spare"`
		AvailableSpareThreshold int64 `json:"available_spare_threshold"`
		PercentageUsed          int64 `json:"percentage_used"`
		MediaErrors             int64 `json:"media_errors"`
		UnsafeShutdowns         int64 `json:"unsafe_shutdowns"`
		WarningTempTime         int64 `json:"warning_temp_time"`
		CriticalCompTime        int64 `json:"critical_comp_time"`
	} `json:"nvme_smart_health_information_log"`
	ATA *struct {
		Table []struct {
			ID  int `json:"id"`
			Raw struct {
				Value int64 `json:"value"`
			} `json:"raw"`
		} `json:"table"`
	} `json:"ata_smart_attributes"`
	Model string `json:"model_name"`
}

func parseSmart(out []byte, d *DiskHealth) bool {
	var r smartReport
	if json.Unmarshal(out, &r) != nil || r.SmartStatus == nil && r.NVMe == nil && r.ATA == nil {
		return false
	}
	v := func(x int64) *int64 { return &x }
	if r.Model != "" && d.Model == "" {
		d.Model = strings.TrimSpace(r.Model)
	}
	if r.SmartStatus != nil && !r.SmartStatus.Passed {
		d.SmartFailed = true
	}
	if n := r.NVMe; n != nil {
		d.CriticalWarning, d.AvailableSpare, d.SpareThreshold = v(n.CriticalWarning), v(n.AvailableSpare), v(n.AvailableSpareThreshold)
		d.PercentageUsed, d.MediaErrors, d.UnsafeShutdowns = v(n.PercentageUsed), v(n.MediaErrors), v(n.UnsafeShutdowns)
		d.WarningTempMinutes, d.CriticalTempMinutes = v(n.WarningTempTime), v(n.CriticalCompTime)
	}
	if r.ATA != nil {
		for _, a := range r.ATA.Table {
			switch a.ID {
			case 5:
				d.Reallocated = v(a.Raw.Value & 0xffffffff)
			case 197:
				d.Pending = v(a.Raw.Value & 0xffffffff)
			case 198:
				d.Uncorrectable = v(a.Raw.Value & 0xffffffff)
			}
		}
	}
	return true
}

type winEvent struct {
	System struct {
		Provider struct {
			Name string `xml:"Name,attr"`
		} `xml:"Provider"`
		EventID     int `xml:"EventID"`
		TimeCreated struct {
			SystemTime string `xml:"SystemTime,attr"`
		} `xml:"TimeCreated"`
	} `xml:"System"`
	Data []struct {
		Name  string `xml:"Name,attr"`
		Value string `xml:",chardata"`
	} `xml:"EventData>Data"`
}

var harddiskNumber = regexp.MustCompile(`(?i)\\Device\\Harddisk(\d+)\\`)

var driveLetter = regexp.MustCompile(`(?i)(?:^|[^A-Za-z])([A-Z]):(?:\\|$)`)

type windowsDiskEvent struct {
	at          time.Time
	stall       bool
	disk        int
	drive       string
	product     string
	description string
}

func parseWindowsEvents(body string, storport bool) []windowsDiskEvent {
	var out []windowsDiskEvent
	dec := xml.NewDecoder(strings.NewReader("<Events>" + body + "</Events>"))
	for {
		tok, err := dec.Token()
		if err != nil {
			break
		}
		start, ok := tok.(xml.StartElement)
		if !ok || start.Name.Local != "Event" {
			continue
		}
		var e winEvent
		if dec.DecodeElement(&e, &start) != nil {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, e.System.TimeCreated.SystemTime)
		if err != nil {
			continue
		}
		w := windowsDiskEvent{at: at, disk: -1}
		var texts []string
		for _, d := range e.Data {
			v := strings.TrimSpace(d.Value)
			if d.Name == "ProductId" {
				w.product = v
			}
			if v != "" && len(texts) < 3 && !strings.HasPrefix(v, "0x") {
				texts = append(texts, v)
			}
			if m := harddiskNumber.FindStringSubmatch(v); m != nil && w.disk < 0 {
				w.disk, _ = strconv.Atoi(m[1])
			}
			if m := driveLetter.FindStringSubmatch(v); m != nil && w.drive == "" {
				w.drive = strings.ToUpper(m[1]) + ":"
			}
		}
		provider, id := e.System.Provider.Name, e.System.EventID
		switch {
		case storport && id == 557:
			w.stall, w.description = true, "an I/O took more than 30 s"
		case storport && id == 550:
			w.description = "the device was reset"
		case storport && id == 500:
			w.description = "a request timed out"
		case storport:
			continue
		default:
			w.description = provider + " " + strconv.Itoa(id) + ": " + strings.Join(texts, "; ")
		}
		if len(w.description) > 200 {
			w.description = w.description[:200]
		}
		out = append(out, w)
	}
	return out
}
