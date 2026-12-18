package provider

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"
)

func HealthDisks() []string {
	entries, err := os.ReadDir("/sys/block")
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		name := e.Name()
		virtual := false
		for _, prefix := range []string{"loop", "ram", "zram", "dm-", "sr", "md", "fd", "nbd", "zd"} {
			virtual = virtual || strings.HasPrefix(name, prefix)
		}
		if !virtual {
			out = append(out, name)
		}
	}
	return out
}

func SmartOutput(ctx context.Context, disk string) ([]byte, error) {
	return commandOutput(ctx, "smartctl", "-j", "-n", "standby", "-H", "-A", "-i", "/dev/"+disk)
}

type KernelScanner struct{ log diskEventLog }

func (k *KernelScanner) Scan(ctx context.Context, now time.Time) (json.RawMessage, error) {
	k.log.mu.Lock()
	defer k.log.mu.Unlock()
	scanKernelLog(ctx, &k.log, now)
	if k.log.unreadable != "" {
		return nil, errors.New(k.log.unreadable)
	}
	return json.Marshal(encodeEvents(k.log.byDisk))
}
