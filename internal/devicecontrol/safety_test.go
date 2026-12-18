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
