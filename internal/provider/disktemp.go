package provider

import (
	"encoding/binary"
	"math"
	"strings"
)

type DiskHealth struct {
	Disk                string   `json:"disk"`
	Model               string   `json:"model,omitempty"`
	TemperatureC        *float64 `json:"temperature_c,omitempty"`
	WarningC            *float64 `json:"warning_c,omitempty"`
	CriticalC           *float64 `json:"critical_c,omitempty"`
	CriticalWarning     *int64   `json:"critical_warning,omitempty"`
	WarningTempMinutes  *int64   `json:"warning_temp_minutes,omitempty"`
	CriticalTempMinutes *int64   `json:"critical_temp_minutes,omitempty"`
	ThrottleCount       *int64   `json:"throttle_count,omitempty"`
	MediaErrors         *int64   `json:"media_errors,omitempty"`
	UnsafeShutdowns     *int64   `json:"unsafe_shutdowns,omitempty"`
	PercentageUsed      *int64   `json:"percentage_used,omitempty"`
	AvailableSpare      *int64   `json:"available_spare,omitempty"`
	SpareThreshold      *int64   `json:"spare_threshold,omitempty"`
	SmartFailed         bool     `json:"smart_failed,omitempty"`
	Reallocated         *int64   `json:"reallocated_sectors,omitempty"`
	Pending             *int64   `json:"pending_sectors,omitempty"`
	Uncorrectable       *int64   `json:"uncorrectable_sectors,omitempty"`
	IOErrorsDay         int64    `json:"io_errors_day,omitempty"`
	StallsDay           int64    `json:"stalls_day,omitempty"`
	LastProblem         string   `json:"last_problem,omitempty"`
	EventsUnreadable    string   `json:"events_unreadable,omitempty"`
	SmartUnreadable     string   `json:"smart_unreadable,omitempty"`
	SmartReadSecondsAgo *float64 `json:"smart_read_seconds_ago,omitempty"`
	Watched             bool     `json:"watched,omitempty"`
}

func nvmeHealth(disk string, log []byte) DiskHealth {
	d := DiskHealth{Disk: disk}
	if len(log) < 232 {
		return d
	}
	if k := binary.LittleEndian.Uint16(log[1:]); k != 0 {
		c := celsius(k)
		d.TemperatureC = &c
	}
	i64 := func(v uint64) *int64 { x := int64(v); return &x }
	d.CriticalWarning = i64(uint64(log[0]))
	d.AvailableSpare = i64(uint64(log[3]))
	d.SpareThreshold = i64(uint64(log[4]))
	d.PercentageUsed = i64(uint64(log[5]))
	d.UnsafeShutdowns = i64(binary.LittleEndian.Uint64(log[144:]))
	d.MediaErrors = i64(binary.LittleEndian.Uint64(log[160:]))
	d.WarningTempMinutes = i64(uint64(binary.LittleEndian.Uint32(log[192:])))
	d.CriticalTempMinutes = i64(uint64(binary.LittleEndian.Uint32(log[196:])))
	d.ThrottleCount = i64(uint64(binary.LittleEndian.Uint32(log[216:])) + uint64(binary.LittleEndian.Uint32(log[220:])))
	return d
}

func (d *DiskHealth) identify(id []byte) {
	if len(id) < 270 {
		return
	}
	d.Model = strings.TrimSpace(string(id[24:64]))
	kelvin := func(i int) *float64 {
		k := binary.LittleEndian.Uint16(id[i:])
		if k == 0 {
			return nil
		}
		c := celsius(k)
		return &c
	}
	d.WarningC, d.CriticalC = kelvin(266), kelvin(268)
}

func celsius(k uint16) float64 { return math.Round((float64(k)-273.15)*10) / 10 }

func hottest(disks []DiskHealth) *float64 {
	var t *float64
	for _, d := range disks {
		if d.TemperatureC != nil && (t == nil || *d.TemperatureC > *t) {
			v := *d.TemperatureC
			t = &v
		}
	}
	return t
}
