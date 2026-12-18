package devicecontrol

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

func TestADeviceLeavingControlAfterFailuresIsStillReset(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, power(250))}}
	gpus := &fakeActuator{fail: errors.New("nvidia-smi -lmc: exit status 3")}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, &fakeActuator{}, nil, clk)
	ctx := context.Background()
	for range abandonAfter + 1 {
		c.Step(ctx)
		clk.advance(retryMax)
	}
	gpus.take()
	gpus.fail = nil
	daemon.devices = nil
	c.Step(ctx)
	if got := gpus.take(); !slices.Equal(got, []string{"GPU-1 defaults"}) {
		t.Fatalf("left control: %v", got)
	}
}

func TestTheDaemonLossResetDoesNotWaitForARetry(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, power(250))}}
	gpus := &fakeActuator{fail: errors.New("partly applied")}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, &fakeActuator{}, nil, clk)
	ctx := context.Background()
	for range 6 {
		c.Step(ctx)
		clk.advance(5 * time.Second)
	}
	gpus.take()
	gpus.fail = nil
	daemon.down = true
	c.Step(ctx)
	clk.advance(2 * time.Minute)
	c.Step(ctx)
	if got := gpus.take(); !slices.Equal(got, []string{"GPU-1 defaults"}) {
		t.Fatalf("loss reset: %v", got)
	}
}

func TestASettingInPlaceIsCarriedOutAgain(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, power(250)), cpu()}}
	gpus, cpus := &fakeActuator{}, &fakeActuator{}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, cpus, nil, clk)
	ctx := context.Background()
	c.Step(ctx)
	gpus.take()
	cpus.take()
	reports := len(daemon.reports)
	clk.advance(reapplyEvery)
	c.Step(ctx)
	if got := gpus.take(); !slices.Equal(got, []string{"GPU-1 power_limit_w=250W"}) {
		t.Fatalf("re-apply: %v", got)
	}
	if len(cpus.calls) != 0 {
		t.Fatalf("defaults are not reset again: %v", cpus.calls)
	}
	for _, r := range daemon.reports[reports:] {
		if r.Applied != nil {
			t.Fatalf("a re-apply is not a new fact: %+v", r)
		}
	}
}

func TestNVIDIAResetsClocksWithoutCapabilities(t *testing.T) {
	var calls []string
	n := &NVIDIA{Command: func(_ context.Context, args ...string) ([]byte, error) {
		if slices.Contains(args, "SUPPORTED_CLOCKS") {
			return nil, exitError(15)
		}
		calls = append(calls, strings.Join(args, " "))
		return nil, nil
	}}
	err := n.Apply(context.Background(), "GPU-1", store.DeviceSettings{})
	if err == nil || !strings.Contains(err.Error(), "power limit not reset") || !slices.Equal(calls, []string{"-i GPU-1 -rgc", "-i GPU-1 -rmc"}) {
		t.Fatalf("reset: %v %v", calls, err)
	}
	limit := 250
	if err = n.Apply(context.Background(), "GPU-1", store.DeviceSettings{PowerLimitW: &limit}); err == nil || len(calls) != 2 {
		t.Fatalf("a change without capabilities: %v %v", calls, err)
	}
}

func TestAFanTheControllerNoLongerReachesIsNotReportedAsAppliedAndIsSetOnceReachedAgain(t *testing.T) {
	full := 100
	settings := power(250)
	settings.FanSpeedPct = &full
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, settings)}}
	reached := store.DeviceCapabilities{Settings: []string{store.SettingPowerLimit, store.SettingFanSpeed}}
	lost := store.DeviceCapabilities{Settings: []string{store.SettingPowerLimit}, FanNotControllable: "nvmlDeviceGetMinMaxFanSpeed: Unknown Error"}
	gpus := &fakeActuator{capabilities: &reached}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, &fakeActuator{}, nil, clk)
	ctx := context.Background()
	applied := func() *store.DeviceSettings {
		for i := len(daemon.reports) - 1; i >= 0; i-- {
			if r := daemon.reports[i]; r.DeviceID == "GPU-1" && r.Applied != nil {
				return r.Applied
			}
		}
		return nil
	}
	c.Step(ctx)
	if a := applied(); a == nil || a.FanSpeedPct == nil || *a.FanSpeedPct != 100 {
		t.Fatalf("applied %+v", a)
	}
	gpus.capabilities = &lost
	clk.advance(capabilitiesRefresh)
	c.Step(ctx)
	if a := applied(); a == nil || a.FanSpeedPct != nil {
		t.Fatalf("a fan the controller no longer reaches is reported as applied: %+v", a)
	}
	gpus.take()
	gpus.capabilities = &reached
	clk.advance(capabilitiesRefresh)
	c.Step(ctx)
	if got := gpus.take(); !slices.ContainsFunc(got, func(call string) bool { return strings.Contains(call, "fan_speed_pct=100%") }) {
		t.Fatalf("the fan is not set once reached again: %v", got)
	}
	if a := applied(); a == nil || a.FanSpeedPct == nil || *a.FanSpeedPct != 100 {
		t.Fatalf("applied once the fan is reached again: %+v", a)
	}
}

type guardedActuator struct {
	*fakeActuator
	lost error
}

func (g *guardedActuator) Guard(context.Context, string, store.DeviceSettings) (string, error) {
	return "", g.lost
}

func TestADeviceThatLostItsSettingsHasThemAppliedAgain(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, power(250))}}
	gpus := &guardedActuator{fakeActuator: &fakeActuator{}}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus.fakeActuator, &fakeActuator{}, nil, clk)
	c.Actuators["gpu"] = gpus
	ctx := context.Background()
	c.Step(ctx)
	gpus.take()
	gpus.lost = fmt.Errorf("%w: its fan is aimed at 0%%, not 100%%", errSettingsLost)
	c.Step(ctx)
	gpus.lost = nil
	clk.advance(time.Second)
	c.Step(ctx)
	if got := gpus.take(); !slices.Equal(got, []string{"GPU-1 power_limit_w=250W"}) {
		t.Fatalf("settings a device lost are applied again at once, not at the next periodic re-apply: %v", got)
	}
}

func TestAFanReachedAgainIsNotReportedAppliedWhenSettingItFails(t *testing.T) {
	full := 100
	settings := power(250)
	settings.FanSpeedPct = &full
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, settings)}}
	reached := store.DeviceCapabilities{Settings: []string{store.SettingPowerLimit, store.SettingFanSpeed}}
	lost := store.DeviceCapabilities{Settings: []string{store.SettingPowerLimit}, FanNotControllable: "nvmlDeviceGetMinMaxFanSpeed: Unknown Error"}
	gpus := &fakeActuator{capabilities: &lost}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, &fakeActuator{}, nil, clk)
	ctx := context.Background()
	c.Step(ctx)
	gpus.capabilities, gpus.fail = &reached, errors.New("nvmlDeviceSetFanSpeed_v2 fan 0: Unknown Error")
	clk.advance(capabilitiesRefresh)
	c.Step(ctx)
	var last *store.DeviceSettings
	failed := false
	for _, r := range daemon.reports {
		if r.DeviceID != "GPU-1" {
			continue
		}
		if r.Applied != nil {
			last = r.Applied
		}
		failed = failed || r.Error != ""
	}
	if last == nil || last.FanSpeedPct != nil || !failed {
		t.Fatalf("a fan reached again but not set is reported as applied %+v (a failure reported: %v)", last, failed)
	}
}

func TestDefaultsAskedWhileTheFanWasUnreachableAreAppliedOnceItIsReached(t *testing.T) {
	full := 100
	settings := power(250)
	settings.FanSpeedPct = &full
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, settings)}}
	reached := store.DeviceCapabilities{Settings: []string{store.SettingPowerLimit, store.SettingFanSpeed}}
	lost := store.DeviceCapabilities{Settings: []string{store.SettingPowerLimit}, FanNotControllable: "nvmlDeviceGetMinMaxFanSpeed: Unknown Error"}
	gpus := &fakeActuator{capabilities: &reached}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, &fakeActuator{}, nil, clk)
	ctx := context.Background()
	c.Step(ctx)
	gpus.capabilities = &lost
	clk.advance(capabilitiesRefresh)
	c.Step(ctx)
	daemon.devices = []store.ControlledDevice{gpu(2, store.DeviceSettings{})}
	clk.advance(time.Second)
	c.Step(ctx)
	gpus.take()
	gpus.capabilities = &reached
	clk.advance(capabilitiesRefresh)
	c.Step(ctx)
	if got := gpus.take(); !slices.Contains(got, "GPU-1 defaults") {
		t.Fatalf("defaults asked while the fan was out of reach are not applied once it is reached: %v", got)
	}
}

func fanAndPower() store.DeviceSettings {
	full := 100
	settings := power(250)
	settings.FanSpeedPct = &full
	return settings
}

var (
	fanReached = store.DeviceCapabilities{Settings: []string{store.SettingPowerLimit, store.SettingFanSpeed}}
	fanLost    = store.DeviceCapabilities{Settings: []string{store.SettingPowerLimit}, FanNotControllable: "nvmlDeviceGetMinMaxFanSpeed: Unknown Error"}
)

func lastApplied(daemon *fakeDaemon, device string) *store.DeviceSettings {
	var last *store.DeviceSettings
	for _, r := range daemon.reports {
		if r.DeviceID == device && r.Applied != nil {
			last = r.Applied
		}
	}
	return last
}

func TestSettingsLostAtEveryPassAreAppliedAgainOnceAMinuteAndThenLessOften(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, power(250))}}
	gpus := &guardedActuator{fakeActuator: &fakeActuator{}}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus.fakeActuator, &fakeActuator{}, nil, clk)
	c.Actuators["gpu"] = gpus
	ctx := context.Background()
	c.Step(ctx)
	gpus.take()
	gpus.lost = fmt.Errorf("%w: fan 0 is aimed at 30%%, not 100%%", errSettingsLost)
	applies := func(span time.Duration) int {
		n := 0
		for end := clk.t.Add(span); clk.t.Before(end); clk.advance(10 * time.Second) {
			c.Step(ctx)
			n += len(gpus.take())
		}
		return n
	}
	for _, span := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute} {
		if got := applies(span); got != 1 {
			t.Fatalf("settings a driver keeps taking back applied again %d times in %v, not once", got, span)
		}
	}
	gpus.lost = nil
	clk.advance(lostQuiet)
	c.Step(ctx)
	gpus.take()
	gpus.lost = fmt.Errorf("%w: fan 0 is aimed at 30%%, not 100%%", errSettingsLost)
	for _, step := range []time.Duration{0, 10 * time.Second, time.Minute, 10 * time.Second} {
		clk.advance(step)
		c.Step(ctx)
	}
	if got := gpus.take(); len(got) != 2 {
		t.Fatalf("settings lost after an hour without a loss are not applied again as soon as before: %v", got)
	}
}

func TestSettingsFoundLostAreNotReportedAppliedForTheirNextGenerationUnlessApplied(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, fanAndPower())}}
	gpus := &guardedActuator{fakeActuator: &fakeActuator{capabilities: &fanReached}}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus.fakeActuator, &fakeActuator{}, nil, clk)
	c.Actuators["gpu"] = gpus
	ctx := context.Background()
	c.Step(ctx)
	daemon.reports = nil
	daemon.devices = []store.ControlledDevice{gpu(2, fanAndPower())}
	gpus.lost = fmt.Errorf("%w: fan 0 is aimed at 30%%, not 100%%", errSettingsLost)
	gpus.fail = errors.New("nvmlDeviceSetFanSpeed_v2 fan 0: Unknown Error")
	clk.advance(time.Second)
	c.Step(ctx)
	if last := lastApplied(daemon, "GPU-1"); last != nil {
		t.Fatalf("settings found lost and not applied again are reported applied: %+v", last)
	}
}

func TestAFanLostAtACapabilityRefreshIsLookedForAgainAMinuteLater(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, fanAndPower())}}
	gpus := &fakeActuator{capabilities: &fanReached}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, &fakeActuator{}, nil, clk)
	ctx := context.Background()
	c.Step(ctx)
	gpus.capabilities = &fanLost
	clk.advance(capabilitiesRefresh)
	c.Step(ctx)
	gpus.take()
	gpus.capabilities = &fanReached
	clk.advance(fanRecheck)
	c.Step(ctx)
	if got := gpus.take(); !slices.Equal(got, []string{"GPU-1 power_limit_w=250W fan_speed_pct=100%"}) {
		t.Fatalf("a fan back within a minute of a refresh that lost it is set only at the next refresh: %v", got)
	}
}

func TestAFanReportedAppliedBeforeTheCapabilitiesWereReadIsTakenBackWhenThePowerOnlyCanBeSet(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, fanAndPower())}}
	gpus := &fakeActuator{capabilities: &fanLost, capsErr: errors.New("nvidia-smi supported clocks of GPU-1: exit status 15")}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, &fakeActuator{}, nil, clk)
	ctx := context.Background()
	c.Step(ctx)
	gpus.capsErr = nil
	clk.advance(retryMax)
	c.Step(ctx)
	if last := lastApplied(daemon, "GPU-1"); last == nil || last.FanSpeedPct != nil || last.PowerLimitW == nil {
		t.Fatalf("a fan the capabilities read later show out of reach stays reported applied: %+v", last)
	}
}

type recordingGuard struct {
	*fakeActuator
	order *[]string
}

func (g *recordingGuard) Apply(ctx context.Context, device string, s store.DeviceSettings) error {
	*g.order = append(*g.order, "apply "+s.String())
	return g.fakeActuator.Apply(ctx, device, s)
}

func (g *recordingGuard) Guard(_ context.Context, _ string, want store.DeviceSettings) (string, error) {
	*g.order = append(*g.order, "guard "+want.String())
	return "", nil
}

func TestSettingsJustAppliedAreGuardedInTheSamePoll(t *testing.T) {
	var order []string
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, power(250))}}
	g := &recordingGuard{fakeActuator: &fakeActuator{}, order: &order}
	clk := &clock{time.Now()}
	c := newTestController(daemon, g.fakeActuator, &fakeActuator{}, nil, clk)
	c.Actuators["gpu"] = g
	ctx := context.Background()
	c.Step(ctx)
	order = nil
	daemon.devices = []store.ControlledDevice{gpu(2, power(200))}
	clk.advance(time.Second)
	c.Step(ctx)
	if !slices.Equal(order, []string{"apply power_limit_w=200W", "guard power_limit_w=200W"}) {
		t.Fatalf("settings just applied are not guarded in the same poll: %v", order)
	}
}

func TestSettingsLostWhileApplyingThemAgainWaitsAreNotReportedApplied(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, power(250))}}
	gpus := &guardedActuator{fakeActuator: &fakeActuator{}}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus.fakeActuator, &fakeActuator{}, nil, clk)
	c.Actuators["gpu"] = gpus
	ctx := context.Background()
	c.Step(ctx)
	lost := fmt.Errorf("%w: fan 0 is aimed at 30%%, not 100%%", errSettingsLost)
	gpus.lost = lost
	c.Step(ctx)
	gpus.lost = nil
	clk.advance(10 * time.Second)
	c.Step(ctx)
	daemon.reports = nil
	gpus.lost = lost
	daemon.devices = []store.ControlledDevice{gpu(2, power(250))}
	clk.advance(10 * time.Second)
	c.Step(ctx)
	if last := lastApplied(daemon, "GPU-1"); last != nil {
		t.Fatalf("settings lost while applying them again waits are reported applied: %+v", last)
	}
}

func TestAFanStillLostAtItsFirstRecheckIsLookedForAgainSoon(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, fanAndPower())}}
	gpus := &fakeActuator{capabilities: &fanReached}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, &fakeActuator{}, nil, clk)
	ctx := context.Background()
	c.Step(ctx)
	gpus.capabilities = &fanLost
	clk.advance(capabilitiesRefresh)
	c.Step(ctx)
	clk.advance(fanRecheck)
	c.Step(ctx)
	gpus.take()
	gpus.capabilities = &fanReached
	clk.advance(2 * fanRecheck)
	c.Step(ctx)
	if got := gpus.take(); !slices.Equal(got, []string{"GPU-1 power_limit_w=250W fan_speed_pct=100%"}) {
		t.Fatalf("a fan back two minutes after its first recheck is set only at the next refresh: %v", got)
	}
}

func TestAFanIsReportedAppliedOnlyOnceTheCapabilitiesSayItCanBeSetAndIsThenSetAgain(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, fanAndPower())}}
	gpus := &fakeActuator{capabilities: &fanReached, capsErr: errors.New("nvidia-smi supported clocks of GPU-1: exit status 15")}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, &fakeActuator{}, nil, clk)
	ctx := context.Background()
	c.Step(ctx)
	if last := lastApplied(daemon, "GPU-1"); last == nil || last.FanSpeedPct != nil {
		t.Fatalf("a fan reported applied before the capabilities were read: %+v", last)
	}
	gpus.capsErr = nil
	gpus.take()
	clk.advance(retryMax)
	c.Step(ctx)
	if got := gpus.take(); len(got) != 1 {
		t.Fatalf("a fan the capabilities read later show can be set is not set again: %v", got)
	}
	if last := lastApplied(daemon, "GPU-1"); last == nil || last.FanSpeedPct == nil {
		t.Fatalf("a fan set once the capabilities were read is not reported applied: %+v", last)
	}
}

func TestAGPUWhoseSettingsFailToApplyIsStillGuardedForHeat(t *testing.T) {
	forty, limit := 40, 250
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, store.DeviceSettings{FanSpeedPct: &forty, PowerLimitW: &limit})}}
	fans := &fakeFans{temp: 88, slowdown: 90}
	n := &NVIDIA{Command: (&fakeSMI{fail: map[string]int{"-pl": 15}}).run, Fans: fans}
	clk := &clock{time.Now()}
	c := newTestController(daemon, &fakeActuator{}, &fakeActuator{}, nil, clk)
	c.Actuators["gpu"] = n
	c.Step(context.Background())
	if got := fans.aimed["GPU-1"]; !slices.Equal(got, []int{100, 100}) {
		t.Fatalf("a hot GPU whose power limit cannot be set is left unguarded with its fans at %v", got)
	}
}

func TestSettingsFoundLostStayUnreportedUntilTheyAreAppliedAgain(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, power(250))}}
	gpus := &guardedActuator{fakeActuator: &fakeActuator{}}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus.fakeActuator, &fakeActuator{}, nil, clk)
	c.Actuators["gpu"] = gpus
	ctx := context.Background()
	lost := fmt.Errorf("%w: fan 0 is aimed at 30%%, not 100%%", errSettingsLost)
	c.Step(ctx)
	gpus.lost = lost
	c.Step(ctx)
	gpus.lost = nil
	clk.advance(10 * time.Second)
	c.Step(ctx)
	gpus.lost = lost
	clk.advance(10 * time.Second)
	c.Step(ctx)
	daemon.reports = nil
	gpus.lost = nil
	for range 3 {
		clk.advance(10 * time.Second)
		c.Step(ctx)
	}
	if last := lastApplied(daemon, "GPU-1"); last != nil {
		t.Fatalf("settings found lost are reported applied again without being applied: %+v", last)
	}
	gpus.take()
	clk.advance(reapplyEvery)
	c.Step(ctx)
	if got := gpus.take(); len(got) != 1 {
		t.Fatalf("settings found lost are not applied again at the periodic re-apply: %v", got)
	}
	if last := daemon.last(t, "GPU-1"); last.Applied == nil || last.Error != "" {
		t.Fatalf("settings applied again after a loss are not reported applied: %+v", last)
	}
}

func TestAnApplyThatFailsDropsAnAppliedReportNotYetSent(t *testing.T) {
	daemon := &fakeDaemon{devices: []store.ControlledDevice{gpu(1, power(250))}, deaf: true}
	gpus := &fakeActuator{}
	clk := &clock{time.Now()}
	c := newTestController(daemon, gpus, &fakeActuator{}, nil, clk)
	ctx := context.Background()
	c.Step(ctx)
	gpus.fail = errors.New("nvidia-smi -pl 250: exit status 15")
	clk.advance(reapplyEvery)
	c.Step(ctx)
	daemon.deaf = false
	clk.advance(time.Second)
	c.Step(ctx)
	if last := lastApplied(daemon, "GPU-1"); last != nil {
		t.Fatalf("an applied report held while the daemon did not take reports is sent after the settings failed to apply again: %+v", last)
	}
}
