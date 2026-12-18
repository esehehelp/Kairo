package provider

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

func HealthDisks() []string { return nil }

func SmartOutput(context.Context, string) ([]byte, error) {
	return nil, errors.New("host-health reads disks on Linux hosts")
}

type KernelScanner struct{}

func (k *KernelScanner) Scan(context.Context, time.Time) (json.RawMessage, error) {
	return nil, errors.New("host-health reads the kernel's log on Linux hosts")
}
