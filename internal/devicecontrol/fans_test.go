package devicecontrol

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"kairo/internal/store"
)

type fakeFans struct {
	calls    []string
	temp     int
	slowdown int
	none     error
	aimed    map[string]int
}

func (f *fakeFans) Fans(string) (int, int, int, error) {
	if f.none != nil {
		return 0, 0, 0, f.none
	}
	return 2, 30, 100, nil
}

func (f *fakeFans) Set(uuid string, pct int) error {
	f.calls = append(f.calls, "set "+uuid+" "+itoa(pct))
	if f.aimed == nil {
		f.aimed = map[string]int{}
	}
	f.aimed[uuid] = pct
	return nil
}

func (f *fakeFans) Reset(uuid string) error {
	f.calls = append(f.calls, "reset "+uuid)
	delete(f.aimed, uuid)
	return nil
}

func (f *fakeFans) Target(uuid string) (int, error) {
	if pct, ok := f.aimed[uuid]; ok {
		return pct, nil
	}
	return 0, nil
}

func (f *fakeFans) Heat(string) (int, int, error) { return f.temp, f.slowdown, nil }

func itoa(v int) string { return fmt.Sprintf("%03d", v) }

func TestAGPUsFansAreSetResetAndRaisedWhenItRunsHot(t *testing.T) {
	ctx := context.Background()
	fans := &fakeFans{temp: 60, slowdown: 90}
	n := &NVIDIA{Command: (&fakeSMI{}).run, Fans: fans}
	caps, err := n.Capabilities(ctx, "GPU-1")
	if err != nil || !slices.Contains(caps.Settings, store.SettingFanSpeed) || *caps.Fans != 2 || *caps.FanSpeedMinPct != 30 || *caps.FanSpeedMaxPct != 100 {
		t.Fatalf("caps %+v %v", caps, err)
	}
	sixty := 60
	want := store.DeviceSettings{FanSpeedPct: &sixty}
	if err := n.Apply(ctx, "GPU-1", want); err != nil || !slices.Equal(fans.calls, []string{"set GPU-1 060"}) {
		t.Fatalf("apply %v %v", fans.calls, err)
	}
	fans.calls = nil
	if note, err := n.Guard(ctx, "GPU-1", want); note != "" || err != nil || len(fans.calls) != 0 {
		t.Fatalf("a cool GPU guarded: %q %v %v", note, err, fans.calls)
	}
	fans.temp = 86
	if note, err := n.Guard(ctx, "GPU-1", want); err != nil || !strings.Contains(note, "raised to 100%") || !slices.Equal(fans.calls, []string{"set GPU-1 100"}) {
		t.Fatalf("a hot GPU: %q %v %v", note, err, fans.calls)
	}
	fans.calls = nil
	if err := n.Apply(ctx, "GPU-1", want); err != nil || !slices.Equal(fans.calls, []string{"set GPU-1 100"}) {
		t.Fatalf("set again below 100%% while hot: %v %v", fans.calls, err)
	}
	fans.calls, fans.temp = nil, 80
	if note, _ := n.Guard(ctx, "GPU-1", want); note != "" || len(fans.calls) != 0 {
		t.Fatalf("let down within the margin: %q %v", note, fans.calls)
	}
	fans.temp = 74
	if note, err := n.Guard(ctx, "GPU-1", want); err != nil || !strings.Contains(note, "back to 60%") || !slices.Equal(fans.calls, []string{"set GPU-1 060"}) {
		t.Fatalf("cooled: %q %v %v", note, err, fans.calls)
	}
	fans.calls = nil
	if err := n.Apply(ctx, "GPU-1", store.DeviceSettings{}); err != nil || !slices.Equal(fans.calls, []string{"reset GPU-1"}) {
		t.Fatalf("reset: %v %v", fans.calls, err)
	}
	full := 100
	fans.calls, fans.temp = nil, 95
	if note, _ := n.Guard(ctx, "GPU-1", store.DeviceSettings{FanSpeedPct: &full}); note != "" || len(fans.calls) != 0 {
		t.Fatalf("a fan already at 100%% guarded: %q %v", note, fans.calls)
	}
}

func TestAGPUWhoseFansCannotBeSetSaysWhyAndIgnoresAFanSetting(t *testing.T) {
	ctx := context.Background()
	fans := &fakeFans{none: errors.New("nvmlDeviceSetFanSpeed_v2: not supported by the driver")}
	smi := &fakeSMI{}
	n := &NVIDIA{Command: smi.run, Fans: fans}
	caps, err := n.Capabilities(ctx, "GPU-1")
	if err != nil || slices.Contains(caps.Settings, store.SettingFanSpeed) || !strings.Contains(caps.FanNotControllable, "not supported") {
		t.Fatalf("caps %+v %v", caps, err)
	}
	full, limit := 100, 250
	if err := n.Apply(ctx, "GPU-1", store.DeviceSettings{FanSpeedPct: &full, PowerLimitW: &limit}); err != nil || len(fans.calls) != 0 || !slices.Contains(smi.calls, "-i GPU-1 -pl 250") {
		t.Fatalf("a fan the GPU cannot take stopped its power limit: %v %v %v", err, fans.calls, smi.calls)
	}
	if caps, _ := (&NVIDIA{Command: smi.run}).Capabilities(ctx, "GPU-1"); caps.FanNotControllable == "" {
		t.Fatal("a controller given only nvidia-smi said it reaches the fans")
	}
}

func TestAResetReturnsTheDevicesTheControllerLastHeldToTheirDefaults(t *testing.T) {
	state, err := OpenState(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := state.SetDevices([]StateDevice{{HostID: "h", DeviceID: "GPU-1", Kind: "gpu"}, {HostID: "h", DeviceID: "cpu", Kind: "cpu"}, {HostID: "h", DeviceID: "odd", Kind: "tape"}}); err != nil {
		t.Fatal(err)
	}
	gpu, cpu := &fakeActuator{}, &fakeActuator{}
	err = ResetFromState(context.Background(), state, map[string]Actuator{"gpu": gpu, "cpu": cpu}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil || !strings.Contains(err.Error(), `"tape"`) {
		t.Fatalf("an unknown kind not said: %v", err)
	}
	if !slices.Equal(gpu.calls, []string{"GPU-1 defaults"}) || !slices.Equal(cpu.calls, []string{"cpu defaults"}) {
		t.Fatalf("reset %v %v", gpu.calls, cpu.calls)
	}
}

func TestAGPUsFansAreReachedAgainAfterTheGPUWasReset(t *testing.T) {
	saved := nvmlReinitEvery
	nvmlReinitEvery = 0
	defer func() { nvmlReinitEvery = saved }()
	inits, shutdowns, lost := 0, 0, true
	lib := &nvmlLib{
		init:         func() int32 { inits++; lost = false; return nvmlSuccess },
		shutdown:     func() int32 { shutdowns++; return nvmlSuccess },
		handleByUUID: func(string, *uintptr) int32 { return nvmlSuccess },
		numFans: func(_ uintptr, n *uint32) int32 {
			if lost {
				return nvmlUnknownError
			}
			*n = 2
			return nvmlSuccess
		},
		minMaxFan: func(_ uintptr, low, high *uint32) int32 { *low, *high = 30, 100; return nvmlSuccess },
		setFan: func(uintptr, uint32, uint32) int32 {
			if lost {
				return nvmlUnknownError
			}
			return nvmlSuccess
		},
		setDefault:  func(uintptr, uint32) int32 { return nvmlSuccess },
		errorString: func(r int32) string { return fmt.Sprintf("code %d", r) },
	}
	fans := nvmlFans{nvml: lib}
	if count, low, high, err := fans.Fans("GPU-1"); err != nil || count != 2 || low != 30 || high != 100 || inits != 1 || shutdowns != 1 {
		t.Fatalf("fans after a reset: %d %d %d %v (inits %d, shutdowns %d)", count, low, high, err, inits, shutdowns)
	}
	lost = true
	if err := fans.Set("GPU-1", 100); err != nil || inits != 2 {
		t.Fatalf("a fan set after a reset: %v (inits %d)", err, inits)
	}
	lib.numFans = func(uintptr, *uint32) int32 { return 4 }
	if _, _, _, err := fans.Fans("GPU-1"); err == nil || inits != 2 {
		t.Fatalf("a refusal that is no lost GPU made NVML start again: %v (inits %d)", err, inits)
	}
}

func TestAGPUWhoseFanWasResetUnderItSaysItsSettingsWereLost(t *testing.T) {
	ctx := context.Background()
	fans := &fakeFans{}
	n := &NVIDIA{Command: (&fakeSMI{}).run, Fans: fans}
	if _, err := n.Capabilities(ctx, "GPU-1"); err != nil {
		t.Fatal(err)
	}
	full := 100
	want := store.DeviceSettings{FanSpeedPct: &full}
	if err := n.Apply(ctx, "GPU-1", want); err != nil {
		t.Fatal(err)
	}
	if note, err := n.Guard(ctx, "GPU-1", want); err != nil || note != "" {
		t.Fatalf("a fan aimed where it was set: %q %v", note, err)
	}
	fans.aimed = nil
	if _, err := n.Guard(ctx, "GPU-1", want); !errors.Is(err, errSettingsLost) {
		t.Fatalf("a fan the driver took back after a reset: %v", err)
	}
}
