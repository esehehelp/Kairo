package thinpool

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
)

var fromHostHealth atomic.Bool

func ReadFromHostHealth(on bool) { fromHostHealth.Store(on) }

type Volume struct {
	VG, LV, Pool, Size, Data, Metadata, Health, Major, Minor string
}

func ReportArgs() []string {
	return []string{"--reportformat", "json", "--units", "b", "--nosuffix", "-o", "vg_name,lv_name,pool_lv,lv_size,data_percent,metadata_percent,lv_health_status,lv_kernel_major,lv_kernel_minor"}
}

func ParseReport(raw []byte) ([]Volume, error) {
	var r struct {
		Report []struct {
			LV []map[string]string `json:"lv"`
		} `json:"report"`
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, fmt.Errorf("lvs's report: %w", err)
	}
	var out []Volume
	for _, part := range r.Report {
		for _, lv := range part.LV {
			out = append(out, Volume{VG: lv["vg_name"], LV: lv["lv_name"], Pool: lv["pool_lv"], Size: lv["lv_size"], Data: lv["data_percent"],
				Metadata: lv["metadata_percent"], Health: lv["lv_health_status"], Major: lv["lv_kernel_major"], Minor: lv["lv_kernel_minor"]})
		}
	}
	return out, nil
}

func find(vols []Volume, pool string) (Volume, error) {
	vg, lv, ok := strings.Cut(pool, "/")
	if !ok {
		return Volume{}, fmt.Errorf("thin pool %s: not VG/LV", pool)
	}
	for _, v := range vols {
		if v.VG == vg && v.LV == lv {
			return v, nil
		}
	}
	return Volume{}, fmt.Errorf("thin pool %s: not among the volumes lvs read", pool)
}

func ReadFrom(vols []Volume, pool string) (Usage, error) {
	v, err := find(vols, pool)
	if err != nil {
		return Usage{}, err
	}
	return Parse(pool, v.Size+" "+v.Data+" "+v.Metadata)
}

func VolumesFrom(vols []Volume, pool string) (string, error) {
	vg, lv, ok := strings.Cut(pool, "/")
	if !ok {
		return "", fmt.Errorf("thin pool %s: not VG/LV", pool)
	}
	var b strings.Builder
	for _, v := range vols {
		if v.VG == vg && v.Pool == lv {
			fmt.Fprintf(&b, "  %s %s %s\n", v.LV, v.Size, v.Data)
		}
	}
	return b.String(), nil
}

func HealthFrom(vols []Volume, pool string) (string, error) {
	v, err := find(vols, pool)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(v.Health), nil
}

func BackingFrom(vols []Volume, major, minor int64) string {
	var b strings.Builder
	for _, v := range vols {
		if v.Pool != "" {
			fmt.Fprintf(&b, "  %s %s %s %s\n", v.VG, v.Pool, v.Major, v.Minor)
		}
	}
	return ParseBacking(b.String(), major, minor)
}
