package hwpolicy

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"kairo/internal/store"
)

const (
	ThermalStep       = 5 * time.Minute
	ThermalHold       = 15 * time.Minute
	thermalPowerStep  = 0.05
	thermalFloorTimes = 3
)

func thermalDecision(d store.PolicyDevice, st *deviceState, base store.PolicyDecision, now time.Time) (store.PolicyDecision, bool) {
	caps := d.Capabilities
	hot := d.ThermalSince != nil
	switch {
	case hot && st.thermal == nil:
		st.thermal = &thermalState{since: *d.ThermalSince}
	case !hot && (st.thermal == nil || !now.Before(st.thermal.until)):
		st.thermal = nil
		return base, false
	}
	t := st.thermal
	if hot {
		t.until = now.Add(ThermalHold)
	}
	decision := base
	decision.Basis = store.BasisThermal
	want := base.Settings
	var notes []string
	if caps != nil && slices.Contains(caps.Settings, store.SettingFanSpeed) {
		full := 100
		if caps.FanSpeedMaxPct != nil {
			full = *caps.FanSpeedMaxPct
		}
		want.FanSpeedPct = &full
		if t.fanAt.IsZero() {
			t.fanAt = now
		}
		notes = append(notes, fmt.Sprintf("fan %d%%", full))
	}
	if caps != nil && slices.Contains(caps.Settings, store.SettingPowerLimit) && caps.PowerLimitDefaultW != nil {
		def := *caps.PowerLimitDefaultW
		floor := def * (1 - thermalFloorTimes*d.MaxSlowdown)
		if caps.PowerLimitMinW != nil {
			floor = max(floor, *caps.PowerLimitMinW)
		}
		current := def
		if t.powerW != nil {
			current = float64(*t.powerW)
		} else if want.PowerLimitW != nil {
			current = float64(*want.PowerLimitW)
		}
		waited := t.fanAt.IsZero() || now.Sub(t.fanAt) >= ThermalStep
		if hot && waited && (t.loweredAt.IsZero() || now.Sub(t.loweredAt) >= ThermalStep) {
			if next := math.Round(current - def*thermalPowerStep); next >= floor {
				w := int(next)
				t.powerW, t.loweredAt = &w, now
			} else if current > floor && (t.powerW == nil || float64(*t.powerW) > floor) {
				w := int(math.Ceil(floor))
				t.powerW, t.loweredAt = &w, now
			}
		}
		if t.powerW != nil {
			want.PowerLimitW = t.powerW
			notes = append(notes, fmt.Sprintf("power limit %dW (floor %.0fW)", *t.powerW, floor))
		}
	}
	if len(notes) == 0 {
		return base, false
	}
	decision.Settings = want
	what := "throttled by heat since " + t.since
	if !hot {
		what = "throttling ended; kept until " + t.until.UTC().Format(time.RFC3339)
	}
	if d.TemperatureC != nil {
		what += fmt.Sprintf(" at %.0f °C", *d.TemperatureC)
	}
	decision.Reason = "thermal: " + what + "; " + strings.Join(notes, ", ")
	return decision, true
}
