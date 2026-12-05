package hwpolicy

import (
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

func hotGPU(since *string, fan bool) store.PolicyDevice {
	low, high, def := 100.0, 170.0, 170.0
	caps := &store.DeviceCapabilities{Settings: []string{store.SettingPowerLimit}, PowerLimitMinW: &low, PowerLimitMaxW: &high, PowerLimitDefaultW: &def}
	if fan {
		minFan, maxFan := 30, 100
		caps.Settings = append(caps.Settings, store.SettingFanSpeed)
		caps.FanSpeedMinPct, caps.FanSpeedMaxPct = &minFan, &maxFan
	}
	temp := 86.0
	d := store.PolicyDevice{ThermalSince: since, TemperatureC: &temp}
	d.Kind, d.MaxSlowdown, d.Capabilities = "gpu", 0.05, caps
	return d
}

func TestAGPUThrottledByHeatGetsItsFanFirstThenLessPowerDownToAFloor(t *testing.T) {
	since := "2026-12-05T17:30:00Z"
	st := &deviceState{}
	now := time.Date(2026, 12, 5, 17, 40, 0, 0, time.UTC)
	step := func(d store.PolicyDevice) store.PolicyDecision {
		t.Helper()
		got, ok := thermalDecision(d, st, store.PolicyDecision{Basis: store.BasisDefault}, now)
		if !ok {
			t.Fatalf("no thermal decision at %s", now)
		}
		return got
	}
	got := step(hotGPU(&since, true))
	if got.Basis != store.BasisThermal || got.Settings.FanSpeedPct == nil || *got.Settings.FanSpeedPct != 100 || got.Settings.PowerLimitW != nil || !strings.Contains(got.Reason, "86 °C") {
		t.Fatalf("first: %+v", got)
	}
	var powers []int
	for range 6 {
		now = now.Add(ThermalStep)
		got = step(hotGPU(&since, true))
		powers = append(powers, *got.Settings.PowerLimitW)
	}
	if want := []int{162, 154, 146, 145, 145, 145}; !slicesEqual(powers, want) {
		t.Fatalf("power limits %v, want %v (floor 170*(1-3*0.05))", powers, want)
	}
	now = now.Add(time.Minute)
	if got = step(hotGPU(nil, true)); *got.Settings.PowerLimitW != 145 || !strings.Contains(got.Reason, "throttling ended") {
		t.Fatalf("held after the heat: %+v", got)
	}
	now = now.Add(ThermalHold)
	if _, ok := thermalDecision(hotGPU(nil, true), st, store.PolicyDecision{}, now); ok || st.thermal != nil {
		t.Fatal("still held past ThermalHold")
	}
	st = &deviceState{}
	got = step(hotGPU(&since, false))
	if got.Settings.FanSpeedPct != nil || got.Settings.PowerLimitW == nil || *got.Settings.PowerLimitW != 162 {
		t.Fatalf("without a fan to raise, power at once: %+v", got)
	}
}

func slicesEqual(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
