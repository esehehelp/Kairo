//go:build linux || windows

package provider

import (
	"context"
	"encoding/json"
	"runtime"
	"sync"
	"time"

	"kairo/internal/cpupower"
	"kairo/internal/store"
)

type Host struct {
	ProviderID string
	NodeID     string
	TTL        time.Duration
	Meter      cpupower.Meter
	Owner      *OwnerUse
	CPUTimes   func() (cpuTimes, error)

	meterOnce   sync.Once
	cpuReadings cpuOwnerReadings
	ramMu       sync.Mutex
	ramUnder    time.Time
}

func (p *Host) ID() string { return p.ProviderID }

func (p *Host) snapshot(ramTotal, ramFree int64) Snapshot {
	t := time.Now().UTC()
	ttl := p.TTL
	if ttl == 0 {
		ttl = 15 * time.Second
	}
	stamp, valid := t.Format(time.RFC3339Nano), t.Add(ttl).Format(time.RFC3339Nano)
	cpuTotal := int64(runtime.NumCPU() * 1000)
	empty := json.RawMessage(`{}`)
	resources := []store.ResourceInstance{{ID: p.NodeID + "-cpu", NodeID: p.NodeID, ProviderID: p.ProviderID, Kind: "cpu", StableIdentity: "logical-cpu", Binding: empty, Attributes: empty, AdminState: "enabled"}, {ID: p.NodeID + "-ram", NodeID: p.NodeID, ProviderID: p.ProviderID, Kind: "ram", StableIdentity: "physical-memory", Binding: empty, Attributes: empty, AdminState: "enabled"}}
	ramEvidence := empty
	if p.Owner.enabled() && ramTotal > 0 {
		present := false
		if !p.Owner.KairoFirst {
			present, _ = p.Owner.present()
		}
		floor := p.Owner.ramFloor(ramTotal, present)
		evidence := map[string]any{"floor_bytes": floor}
		p.ramMu.Lock()
		if ramFree >= floor {
			p.ramUnder = time.Time{}
		} else {
			if p.ramUnder.IsZero() {
				p.ramUnder = t
			}
			evidence["under_floor_since"] = p.ramUnder.Format(time.RFC3339Nano)
		}
		p.ramMu.Unlock()
		ramEvidence, _ = json.Marshal(evidence)
	}
	observations := []store.Observation{{ResourceID: resources[0].ID, ObservedAt: stamp, ValidUntil: valid, TotalBytes: &cpuTotal, FreeBytes: &cpuTotal, Evidence: empty}, {ResourceID: resources[1].ID, ObservedAt: stamp, ValidUntil: valid, TotalBytes: &ramTotal, FreeBytes: &ramFree, Evidence: ramEvidence}}
	p.meterOnce.Do(func() {
		if p.Meter == nil {
			p.Meter = cpupower.New()
		}
	})
	if reading, ok := p.Meter.Read(); ok {
		watts := reading.Watts
		observations[0].Device = &store.DeviceSample{PowerW: &watts}
	}
	return Snapshot{Resources: resources, Observations: observations, Claims: p.ownerClaims(resources[0].ID)}
}

func (p *Host) ownerClaims(cpuID string) []store.ExternalClaim {
	if !p.Owner.observed() {
		return nil
	}
	present, _ := p.Owner.present()
	var claims []store.ExternalClaim
	read := p.CPUTimes
	if read == nil {
		read = readCPUTimes
	}
	if cur, err := read(); err == nil {
		base, have := p.cpuReadings.add(p.Owner.now(), cur)
		if busy, kairo, owner, ok := cpuOwnerUse(base, cur); have && ok {
			threshold := p.Owner.cpuThreshold(present)
			if busy >= ownerCPUBusy && owner*100 >= threshold {
				claims = append(claims, ownerClaim(cpuID, map[string]any{"source": "observed", "busy_percent": busy * 100, "kairo_percent": kairo * 100,
					"owner_percent": owner * 100, "threshold_percent": threshold, "owner_present": present, "window_seconds": ownerWindow.Seconds()}))
			}
		}
	}
	return claims
}

func (p *Host) Prepare(ctx context.Context, r store.ResourceInstance) error {
	_, err := p.Observe(ctx)
	return err
}

func (p *Host) Release(context.Context, store.ResourceInstance) error { return nil }
