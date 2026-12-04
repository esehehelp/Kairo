//go:build linux || windows

package provider

import (
	"context"
	"testing"
	"time"

	"kairo/internal/cpupower"
)

type fakeMeter struct {
	readings []cpupower.Reading
}

func (m *fakeMeter) Read() (cpupower.Reading, bool) {
	r := m.readings[0]
	m.readings = m.readings[1:]
	return r, r.Packages > 0
}

func TestHostReportsCPUPackagePowerWithTheCPU(t *testing.T) {
	p := &Host{ProviderID: "host", NodeID: "n", Meter: &fakeMeter{readings: []cpupower.Reading{{}, {At: time.Now(), Watts: 42.311, Packages: 1}}}}
	for _, want := range []*float64{nil, f(42.311)} {
		snap, err := p.Observe(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		cpu, ram := snap.Observations[0], snap.Observations[1]
		if snap.Resources[0].Kind != "cpu" || ram.Device != nil {
			t.Fatalf("snapshot %+v", snap)
		}
		switch {
		case want == nil && cpu.Device != nil:
			t.Fatalf("no reading, yet a sample %+v", *cpu.Device)
		case want != nil && (cpu.Device == nil || cpu.Device.PowerW == nil || *cpu.Device.PowerW != *want):
			t.Fatalf("cpu sample %+v, want %v W", cpu.Device, *want)
		}
	}
}

func TestHostReportsCPUBusySinceItsLastReading(t *testing.T) {
	readings := []cpuTimes{{total: 100, idle: 80}, {total: 120, idle: 85}, {total: 140, idle: 104}}
	p := &Host{ProviderID: "host", NodeID: "n", Meter: &fakeMeter{readings: []cpupower.Reading{{}, {}, {}, {}}},
		CPUTimes: func() (cpuTimes, error) { r := readings[0]; readings = readings[1:]; return r, nil }}
	busy := func() *float64 {
		snap, err := p.Observe(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return snap.Observations[0].Utilization
	}
	if got := busy(); got != nil {
		t.Fatalf("busy %v from a single reading", *got)
	}
	p.busyAt = p.busyAt.Add(-cpuBusyInterval)
	if got := busy(); got == nil || *got != 75 {
		t.Fatalf("busy %v, want 75", got)
	}
	if got := busy(); got == nil || *got != 75 || len(readings) != 1 {
		t.Fatalf("read again within the interval: busy %v, %d readings left", got, len(readings))
	}
	p.busyAt = p.busyAt.Add(-cpuBusyInterval)
	if got := busy(); got == nil || *got != 5 {
		t.Fatalf("busy %v, want 5", got)
	}
}
