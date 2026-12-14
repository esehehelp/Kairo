package hwpolicy

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"kairo/internal/hwbench"
	"kairo/internal/machine"
	"kairo/internal/store"
)

type Store interface {
	PolicyDevices(ctx context.Context, window time.Duration) ([]store.PolicyDevice, error)
	ListBenchRuns(ctx context.Context, hostID, deviceID string, points bool) ([]store.BenchRun, error)
	SetDeviceSetting(ctx context.Context, hostID, deviceID string, owner store.DeviceOwner, settings store.DeviceSettings, actor string) (store.DeviceSettingResult, error)
	ClearDeviceSetting(ctx context.Context, hostID, deviceID string, owner store.DeviceOwner, actor string) (store.DeviceSettingResult, error)
	RecordPolicyDecision(ctx context.Context, d store.PolicyDecision) error
	AccruePolicySavings(ctx context.Context, attemptID string, seconds float64, savedJoules *float64) error
	ReconcileBenchRuns(ctx context.Context) error
}

const (
	DefaultInterval   = time.Minute
	UsageWindow       = 5 * time.Minute
	StableEvaluations = 3
	MinChangeInterval = 5 * time.Minute
	actor             = "policy"
)

type Policy struct {
	Store    Store
	Interval time.Duration
	Now      func() time.Time
	Logger   *slog.Logger

	devices  map[[2]string]*deviceState
	lastStep time.Time
}

type deviceState struct {
	owner        string
	pending      string
	pendingCount int
	lastChange   time.Time
	lastError    string
	thermal      *thermalState
	kept         []string
	keptSettings string
}

type thermalState struct {
	since     string
	fanAt     time.Time
	loweredAt time.Time
	powerW    *int
	until     time.Time
}

func (p *Policy) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func (p *Policy) logger() *slog.Logger {
	if p.Logger != nil {
		return p.Logger
	}
	return slog.Default()
}

func (p *Policy) Run(ctx context.Context) {
	interval := p.Interval
	if interval == 0 {
		interval = DefaultInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		p.Step(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Policy) Step(ctx context.Context) {
	if p.devices == nil {
		p.devices = map[[2]string]*deviceState{}
	}
	if err := p.Store.ReconcileBenchRuns(ctx); err != nil && ctx.Err() == nil {
		p.logger().Error("bench run reconciliation failed", "error", err)
	}
	now := p.now()
	interval := p.Interval
	if interval == 0 {
		interval = DefaultInterval
	}
	elapsed := 0.0
	if !p.lastStep.IsZero() {
		elapsed = min(now.Sub(p.lastStep), 2*interval).Seconds()
	}
	p.lastStep = now
	devices, err := p.Store.PolicyDevices(ctx, UsageWindow)
	if err != nil {
		if ctx.Err() == nil {
			p.logger().Error("policy cannot read the devices", "error", err)
		}
		return
	}
	for _, d := range devices {
		p.evaluate(ctx, d, now, elapsed)
	}
}

func (p *Policy) evaluate(ctx context.Context, d store.PolicyDevice, now time.Time, elapsed float64) {
	key := [2]string{d.HostID, d.DeviceID}
	st := p.devices[key]
	if st == nil {
		st = &deviceState{}
		p.devices[key] = st
	}
	current := d.PolicySetting()
	owner := store.DeviceOwner{Kind: store.OwnerPolicy, Ref: store.HostPolicyRef}
	switch {
	case !d.Controllable() || d.MaxSlowdown == 0:
		if current != nil {
			p.clear(ctx, d, current.Owner, "the device's policy is off")
		}
		return
	case d.Kind == machine.CPU && d.Bench:
		if current != nil {
			p.clear(ctx, d, current.Owner, "a bench of the host's cpu is running")
		}
		*st = deviceState{lastChange: st.lastChange}
		return
	case d.Kind != machine.CPU:
		if d.Lease == nil || d.Lease.Bench || d.Lease.AttemptID == "" || d.Lease.ActivatedAt == "" {
			return
		}
		owner.Ref = d.Lease.LeaseID
		if current != nil && current.Owner.Ref == owner.Ref {
			p.accrue(ctx, d, elapsed)
		}
	}
	if st.owner != owner.Ref {
		st.owner, st.pending, st.pendingCount, st.kept = owner.Ref, "", 0, nil
	}
	runs, err := p.Store.ListBenchRuns(ctx, d.HostID, d.DeviceID, true)
	if err != nil {
		p.logger().Warn("policy cannot read the bench profile", "device", d.HostID+"/"+d.DeviceID, "error", err)
		return
	}
	decision, unclear := decide(d, runs, st.kept)
	if d.Kind != machine.CPU {
		if hot, ok := thermalDecision(d, st, decision, now); ok {
			decision, unclear = hot, false
		}
	}
	have := store.DeviceSettings{}
	if current != nil {
		have = current.Settings
	}
	want := decision.Settings.String()
	if want == have.String() || unclear && len(st.kept) != 0 && current != nil && current.Owner.Ref == owner.Ref && have.String() == st.keptSettings {
		st.pending, st.pendingCount = "", 0
		if want == have.String() {
			st.keep(decision)
		}
		return
	}
	if want == st.pending {
		st.pendingCount++
	} else {
		st.pending, st.pendingCount = want, 1
	}
	if st.pendingCount < StableEvaluations || !st.lastChange.IsZero() && now.Sub(st.lastChange) < MinChangeInterval {
		return
	}
	if decision.Settings.IsDefault() {
		_, err = p.Store.ClearDeviceSetting(ctx, d.HostID, d.DeviceID, owner, actor)
	} else {
		_, err = p.Store.SetDeviceSetting(ctx, d.HostID, d.DeviceID, owner, decision.Settings, actor)
	}
	if err != nil {
		st.pendingCount = 0
		if err.Error() != st.lastError {
			st.lastError = err.Error()
			p.logger().Warn("policy setting refused", "device", d.HostID+"/"+d.DeviceID, "settings", decision.Settings.String(), "error", err)
		}
		return
	}
	st.pending, st.pendingCount, st.lastChange, st.lastError = "", 0, now, ""
	st.keep(decision)
	decision.DecidedAt = now.UTC().Format(time.RFC3339Nano)
	if err = p.Store.RecordPolicyDecision(ctx, decision); err != nil {
		p.logger().Warn("cannot record a policy decision", "device", d.HostID+"/"+d.DeviceID, "error", err)
	}
	p.logger().Info("policy setting changed", "device", d.HostID+"/"+d.DeviceID, "settings", decision.Settings.String(), "basis", decision.Basis, "candidates", decision.Candidates)
}

func (p *Policy) clear(ctx context.Context, d store.PolicyDevice, owner store.DeviceOwner, reason string) {
	if _, err := p.Store.ClearDeviceSetting(ctx, d.HostID, d.DeviceID, owner, actor); err != nil {
		p.logger().Warn("cannot clear a policy setting", "device", d.HostID+"/"+d.DeviceID, "error", err)
		return
	}
	if err := p.Store.RecordPolicyDecision(ctx, store.PolicyDecision{HostID: d.HostID, DeviceID: d.DeviceID, MaxSlowdown: d.MaxSlowdown, Basis: store.BasisDefault, Reason: reason,
		DecidedAt: p.now().UTC().Format(time.RFC3339Nano)}); err != nil {
		p.logger().Warn("cannot record a policy decision", "device", d.HostID+"/"+d.DeviceID, "error", err)
	}
}

func (p *Policy) accrue(ctx context.Context, d store.PolicyDevice, elapsed float64) {
	effective := d.Effective
	inPlace := effective != nil && effective.Owner.Kind == store.OwnerPolicy && d.AppliedGeneration != nil && *d.AppliedGeneration == d.Generation &&
		d.Applied != nil && d.Applied.Equal(effective.Settings)
	if !inPlace || elapsed <= 0 {
		return
	}
	var saved *float64
	if decision := d.Policy; decision != nil && decision.LeaseID == d.Lease.LeaseID && decision.Settings.Equal(effective.Settings) {
		if w := decision.SavingW(); w != nil {
			joules := *w * elapsed
			saved = &joules
		}
	}
	if err := p.Store.AccruePolicySavings(ctx, d.Lease.AttemptID, elapsed, saved); err != nil {
		p.logger().Warn("cannot record the policy's savings", "attempt_id", d.Lease.AttemptID, "error", err)
	}
}

func (st *deviceState) keep(decision store.PolicyDecision) {
	switch decision.Basis {
	case store.BasisProfile, store.BasisDefault:
		st.kept, st.keptSettings = slices.Clone(decision.Candidates), decision.Settings.String()
	case store.BasisFallback:
		st.kept, st.keptSettings = nil, ""
	}
}

func Decide(d store.PolicyDevice, runs []store.BenchRun) store.PolicyDecision {
	decision, _ := decide(d, runs, nil)
	return decision
}

func decide(d store.PolicyDevice, runs []store.BenchRun, kept []string) (store.PolicyDecision, bool) {
	unclear := false
	s := d.MaxSlowdown
	decision := store.PolicyDecision{HostID: d.HostID, DeviceID: d.DeviceID, MaxSlowdown: s}
	if d.Lease != nil {
		decision.LeaseID, decision.AttemptID = d.Lease.LeaseID, d.Lease.AttemptID
	}
	curves := hwbench.Curves(runs)
	swept := map[string]bool{}
	var sweptCurves []hwbench.Curve
	for _, kind := range store.BenchKinds(d.Kind) {
		if kind.Sweep == "" {
			continue
		}
		swept[kind.Name] = true
		if c, ok := curves[kind.Name]; ok {
			sweptCurves = append(sweptCurves, c)
		}
	}
	var chosen []hwbench.Curve
	switch {
	case len(sweptCurves) == 0:
		decision.Reason = "no valid bench profile"
	case d.Kind == machine.CPU:
		if len(sweptCurves) < len(swept) {
			decision.Reason = "the bench profile lacks a valid curve of every cpu kind"
			break
		}
		chosen = sweptCurves
	default:
		keptKinds := map[string]bool{}
		for _, kind := range kept {
			keptKinds[kind] = true
		}
		fp, candidates, confident := hwbench.ClassifyKeeping(d.Usage, curves, swept, keptKinds)
		unclear = !confident
		if confident {
			decision.Fingerprint = &fp
		}
		switch {
		case !confident:
			decision.Reason = "the workload's usage is not clear yet"
		case len(candidates) == 0:
			decision.Reason = "no benched kind matches the workload's usage"
		}
		for _, kind := range candidates {
			chosen = append(chosen, curves[kind])
		}
	}
	if len(chosen) != 0 {
		for _, c := range chosen {
			decision.Candidates = append(decision.Candidates, c.Kind)
		}
		if choice, ok := hwbench.SelectCommon(chosen, s); ok {
			decision.Settings, decision.Expected, decision.RunIDs = choice.Settings, choice.Expected, choice.RunIDs
			decision.Basis = store.BasisProfile
			if choice.Settings.IsDefault() {
				decision.Basis = store.BasisDefault
				decision.Reason = "the defaults use the least energy within max_slowdown"
			}
			return decision, unclear
		}
		decision.Reason = "the bench profile has no energy for these kinds"
	}
	var fallback store.DeviceSettings
	var ok bool
	if d.Kind == machine.CPU {
		fallback, ok = hwbench.FallbackCPU(d.Capabilities, s)
	} else {
		fallback, ok = hwbench.FallbackGPU(d.Capabilities, s)
	}
	if !ok {
		decision.Basis = store.BasisDefault
		decision.Reason += "; no maximum clock to cap from"
		return decision, unclear
	}
	decision.Settings, decision.Basis = fallback, store.BasisFallback
	return decision, unclear
}
