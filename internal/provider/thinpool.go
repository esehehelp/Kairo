package provider

import (
	"fmt"
	"strconv"
	"strings"
)

type thinUsage struct {
	size           int64
	data, metadata float64
}

const (
	thinKeptFree      = 10
	thinMetadataLimit = 80
)

func (u thinUsage) room() (int64, int64) {
	kept := u.size * thinKeptFree / 100
	total := u.size - kept
	free := int64(float64(u.size)*(100-u.data)/100) - kept
	if u.metadata >= thinMetadataLimit || free < 0 {
		free = 0
	}
	return total, free
}

func parseThinUsage(pool, out string) (thinUsage, error) {
	fields := strings.Fields(out)
	if len(fields) != 3 {
		return thinUsage{}, fmt.Errorf("thin pool %s: lvs said %q", pool, strings.TrimSpace(out))
	}
	var u thinUsage
	var err error
	if u.size, err = strconv.ParseInt(fields[0], 10, 64); err != nil || u.size <= 0 {
		return thinUsage{}, fmt.Errorf("thin pool %s: size %q", pool, fields[0])
	}
	if u.data, err = strconv.ParseFloat(fields[1], 64); err != nil {
		return thinUsage{}, fmt.Errorf("thin pool %s: data percent %q", pool, fields[1])
	}
	if u.metadata, err = strconv.ParseFloat(fields[2], 64); err != nil {
		return thinUsage{}, fmt.Errorf("thin pool %s: metadata percent %q", pool, fields[2])
	}
	return u, nil
}

func parseThinBacking(out string, major, minor int64) string {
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
