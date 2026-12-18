package thinpool

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

type Usage struct {
	Size           int64
	Data, Metadata float64
	At             time.Time
}

const (
	keptFree      = 10
	metadataLimit = 80
)

func (u Usage) Room() (int64, int64) {
	kept := u.Size * keptFree / 100
	total := u.Size - kept
	free := int64(float64(u.Size)*(100-u.Data)/100) - kept
	if u.Metadata >= metadataLimit || free < 0 {
		free = 0
	}
	return total, free
}

func Parse(pool, out string) (Usage, error) {
	fields := strings.Fields(out)
	if len(fields) != 3 {
		return Usage{}, fmt.Errorf("thin pool %s: lvs said %q", pool, strings.TrimSpace(out))
	}
	var u Usage
	var err error
	if u.Size, err = strconv.ParseInt(fields[0], 10, 64); err != nil || u.Size <= 0 {
		return Usage{}, fmt.Errorf("thin pool %s: size %q", pool, fields[0])
	}
	if u.Data, err = strconv.ParseFloat(fields[1], 64); err != nil {
		return Usage{}, fmt.Errorf("thin pool %s: data percent %q", pool, fields[1])
	}
	if u.Metadata, err = strconv.ParseFloat(fields[2], 64); err != nil {
		return Usage{}, fmt.Errorf("thin pool %s: metadata percent %q", pool, fields[2])
	}
	return u, nil
}

var incusVolume = []string{"containers_", "images_", "custom_", "virtual-machines_"}

func EngineBytes(u Usage, volumes string) int64 {
	others := 0.0
	for _, line := range strings.Split(volumes, "\n") {
		f := strings.Fields(line)
		if len(f) != 3 {
			continue
		}
		engine := false
		for _, prefix := range incusVolume {
			engine = engine || strings.HasPrefix(f[0], prefix)
		}
		size, err1 := strconv.ParseFloat(f[1], 64)
		data, err2 := strconv.ParseFloat(f[2], 64)
		if engine || err1 != nil || err2 != nil {
			continue
		}
		others += size * data / 100
	}
	return max(int64(float64(u.Size)*u.Data/100-others), 0)
}

func ParseBacking(out string, major, minor int64) string {
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		if len(f) != 4 {
			continue
		}
		ma, err1 := strconv.ParseInt(f[2], 10, 64)
		mi, err2 := strconv.ParseInt(f[3], 10, 64)
		if err1 == nil && err2 == nil && ma == major && mi == minor {
			return f[0] + "/" + f[1]
		}
	}
	return ""
}
