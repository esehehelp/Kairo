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

	guestMu     sync.Mutex
	guestHeld   func() (string, int64, bool)
	guestMemory func() (int64, bool)

	busyMu   sync.Mutex
	busyLast cpuTimes
	busyHave bool
	busyAt   time.Time
	busy     float64
	busyOK   bool
}

const cpuBusyInterval = 10 * time.Second

func (p *Host) readTimes() (cpuTimes, error) {
	if p.CPUTimes != nil {
		return p.CPUTimes()
	}
	return readCPUTimes()
}

func (p *Host) busyDue(now time.Time) bool {
	p.busyMu.Lock()
	defer p.busyMu.Unlock()
	return !p.busyHave || now.Sub(p.busyAt) >= cpuBusyInterval || now.Before(p.busyAt)
}

func (p *Host) cpuBusy(now time.Time, cur cpuTimes, err error, read bool) (float64, bool) {
	p.busyMu.Lock()
	defer p.busyMu.Unlock()
	if !read {
		return p.busy, p.busyOK
	}
	if err != nil {
		p.busyOK = false
		return 0, false
	}
	prev, had := p.busyLast, p.busyHave
	p.busyLast, p.busyHave, p.busyAt = cur, true, now
	dt := cur.total - prev.total
	if !had || dt <= 0 || cur.idle < prev.idle {
		p.busyOK = false
		return 0, false
	}
	p.busy, p.busyOK = min(1, max(0, (dt-(cur.idle-prev.idle))/dt)), true
	return p.busy, true
}

func (p *Host) ID() string { return p.ProviderID }

const guestOverhead = 1 << 30

func (p *Host) SetGuestHeld(f func() (string, int64, bool)) {
	p.guestMu.Lock()
	p.guestHeld = f
	p.guestMu.Unlock()
}

func (p *Host) SetGuestMemory(f func() (int64, bool)) {
	p.guestMu.Lock()
	p.guestMemory = f
	p.guestMu.Unlock()
}

func (p *Host) guestTotal() int64 {
	p.guestMu.Lock()
	f := p.guestMemory
	p.guestMu.Unlock()
	if f == nil {
		return 0
	}
	total, ok := f()
	if !ok {
		return 0
	}
	return total
}

func boundByGuest(snap Snapshot, guestTotal, held int64) Snapshot {
	if guestTotal <= 0 || len(snap.Observations) < 2 {
		return snap
	}
	o := &snap.Observations[1]
	if o.TotalBytes == nil || o.FreeBytes == nil {
		return snap
	}
	total := min(*o.TotalBytes, guestTotal)
	free := min(*o.FreeBytes, total)
	if held >= 0 {
		free = min(free, max(guestTotal-held-guestOverhead, 0))
	}
	o.TotalBytes, o.FreeBytes = &total, &free
	evidence := map[string]any{}
	_ = json.Unmarshal(o.Evidence, &evidence)
	evidence["vm_total_bytes"] = guestTotal
	o.Evidence, _ = json.Marshal(evidence)
	return snap
}

func (p *Host) guest() func() (string, int64, bool) {
	p.guestMu.Lock()
	defer p.guestMu.Unlock()
	return p.guestHeld
}

func guestSlack(resident, held int64) int64 {
	return max(resident-held-guestOverhead, 0)
}

func (p *Host) snapshotWithGuest(ramTotal, ramFree, resident, held int64) Snapshot {
	snap := p.snapshot(ramTotal, ramFree)
	slack := guestSlack(resident, held)
	if slack <= 0 || len(snap.Observations) < 2 {
		return snap
	}
	free := min(ramFree+slack, ramTotal)
	snap.Observations[1].FreeBytes = &free
	evidence := map[string]any{}
	_ = json.Unmarshal(snap.Observations[1].Evidence, &evidence)
	evidence["host_free_bytes"], evidence["vm_resident_bytes"], evidence["vm_held_bytes"], evidence["vm_slack_bytes"] = ramFree, resident, held, slack
	snap.Observations[1].Evidence, _ = json.Marshal(evidence)
	return snap
}

func (p *Host) snapshot(ramTotal, ramFree int64) Snapshot {
	t := time.Now().UTC()
	ttl := ObservationTTL("host", p.TTL, 0)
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
	due := p.busyDue(t)
	var times cpuTimes
	var timesErr error
	if due || p.Owner.observed() {
		times, timesErr = p.readTimes()
	}
	if busy, ok := p.cpuBusy(t, times, timesErr, due); ok {
		percent := busy * 100
		observations[0].Utilization = &percent
	}
	p.meterOnce.Do(func() {
		if p.Meter == nil {
			p.Meter = cpupower.New()
		}
	})
	if reading, ok := p.Meter.Read(); ok {
		watts := reading.Watts
		observations[0].Device = &store.DeviceSample{PowerW: &watts}
	}
	return Snapshot{Resources: resources, Observations: observations, Claims: p.ownerClaims(resources[0].ID, times, timesErr)}
}

func (p *Host) ownerClaims(cpuID string, cur cpuTimes, err error) []store.ExternalClaim {
	if !p.Owner.observed() {
		return nil
	}
	present, _ := p.Owner.present()
	var claims []store.ExternalClaim
	if err == nil {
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
