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
	"time"

	"kairo/internal/store"
)

type fakeFans struct {
	calls    []string
	temp     int
	slowdown int
	none     error
	aimed    map[string][]int
	stuck    map[int]bool
	unread   map[int]bool
	blind    bool
	resets   uint64
	bump     int
}

func (f *fakeFans) Fans(string) (int, int, int, error) {
	if f.none != nil {
		return 0, 0, 0, f.none
	}
	return 2, 30, 100, nil
}

func (f *fakeFans) Set(uuid string, pct int) error {
	f.calls = append(f.calls, "set "+uuid+" "+itoa(pct))
	if f.bump > 0 {
		f.bump--
		f.resets++
	}
	if f.aimed == nil {
		f.aimed = map[string][]int{}
	}
	aimed := f.aimed[uuid]
	if len(aimed) == 0 {
		aimed = make([]int, 2)
	}
	var errs []error
	for fan := range aimed {
		if f.stuck[fan] {
			errs = append(errs, fmt.Errorf("nvmlDeviceSetFanSpeed_v2 fan %d: Unknown Error", fan))
			continue
		}
		aimed[fan] = pct
	}
	f.aimed[uuid] = aimed
	return errors.Join(errs...)
}

func (f *fakeFans) Reset(uuid string) error {
	f.calls = append(f.calls, "reset "+uuid)
	delete(f.aimed, uuid)
	return nil
}

func (f *fakeFans) Targets(uuid string) ([]int, error) {
	if f.blind {
		return nil, errors.New("NVML cannot read where the GPU's fans are aimed")
	}
	got := []int{0, 0}
	if aimed, ok := f.aimed[uuid]; ok {
		got = slices.Clone(aimed)
	}
	var errs []error
	for fan := range got {
		if f.unread[fan] {
			got[fan] = -1
			errs = append(errs, fmt.Errorf("nvmlDeviceGetTargetFanSpeed fan %d: Unknown Error", fan))
		}
	}
	return got, errors.Join(errs...)
}

func (f *fakeFans) Resets() uint64 { return f.resets }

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
	if err := n.Apply(ctx, "GPU-1", store.DeviceSettings{FanSpeedPct: &full}); err != nil {
		t.Fatal(err)
	}
	fans.calls, fans.temp = nil, 95
	if note, err := n.Guard(ctx, "GPU-1", store.DeviceSettings{FanSpeedPct: &full}); note != "" || err != nil || len(fans.calls) != 0 {
		t.Fatalf("a fan already at 100%% guarded: %q %v %v", note, err, fans.calls)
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
	if lib.restarts() != 2 {
		t.Fatalf("NVML started again %d times, counted %d", inits, lib.restarts())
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

func hotGPU(t *testing.T, fans *fakeFans, pct int) (*NVIDIA, store.DeviceSettings) {
	t.Helper()
	n := &NVIDIA{Command: (&fakeSMI{}).run, Fans: fans}
	if _, err := n.Capabilities(context.Background(), "GPU-1"); err != nil {
		t.Fatal(err)
	}
	want := store.DeviceSettings{FanSpeedPct: &pct}
	if err := n.Apply(context.Background(), "GPU-1", want); err != nil {
		t.Fatal(err)
	}
	return n, want
}

func TestAFanRaisedOnlyInPartOnAHotGPUIsRaisedAgainNotTakenForLostSettings(t *testing.T) {
	fans := &fakeFans{temp: 60, slowdown: 90}
	n, want := hotGPU(t, fans, 50)
	fans.temp, fans.stuck = 88, map[int]bool{1: true}
	for i := range 3 {
		fans.calls = nil
		note, err := n.Guard(context.Background(), "GPU-1", want)
		if errors.Is(err, errSettingsLost) {
			t.Fatalf("pass %d: a fan raised in part on a hot GPU was taken for lost settings, so the controller would set it back to 50%%: %v", i, err)
		}
		if !slices.Equal(fans.calls, []string{"set GPU-1 100"}) {
			t.Fatalf("pass %d: the raise is not tried again: %v (%q %v)", i, fans.calls, note, err)
		}
	}
	fans.stuck = nil
	if note, err := n.Guard(context.Background(), "GPU-1", want); err != nil || !strings.Contains(note, "raised to 100%") {
		t.Fatalf("a raise that takes at last: %q %v", note, err)
	}
	if note, err := n.Guard(context.Background(), "GPU-1", want); err != nil || note != "" {
		t.Fatalf("a raised fan aimed at 100%%: %q %v", note, err)
	}
}

func TestASecondFanTheDriverTookBackIsSeen(t *testing.T) {
	fans := &fakeFans{temp: 60, slowdown: 90}
	n, want := hotGPU(t, fans, 100)
	fans.aimed["GPU-1"][1] = 30
	if _, err := n.Guard(context.Background(), "GPU-1", want); !errors.Is(err, errSettingsLost) || !strings.Contains(err.Error(), "fan 1") {
		t.Fatalf("a second fan back under the driver: %v", err)
	}
}

func TestAGPUWhoseFansCannotBeReadIsAppliedAgainAfterNVMLStartedAgain(t *testing.T) {
	fans := &fakeFans{temp: 60, slowdown: 90, blind: true}
	n, want := hotGPU(t, fans, 100)
	if note, err := n.Guard(context.Background(), "GPU-1", want); err != nil || note != "" {
		t.Fatalf("settings applied after the last start of NVML: %q %v", note, err)
	}
	fans.resets++
	if _, err := n.Guard(context.Background(), "GPU-1", want); !errors.Is(err, errSettingsLost) {
		t.Fatalf("settings applied before NVML started again after a lost GPU: %v", err)
	}
	if err := n.Apply(context.Background(), "GPU-1", want); err != nil {
		t.Fatal(err)
	}
	if note, err := n.Guard(context.Background(), "GPU-1", want); err != nil || note != "" {
		t.Fatalf("settings applied again: %q %v", note, err)
	}
}

func TestARaisedFanGoesBackToTheDriverWhenNoFanSpeedIsAsked(t *testing.T) {
	fans := &fakeFans{temp: 88, slowdown: 90}
	n, want := hotGPU(t, fans, 50)
	if note, err := n.Guard(context.Background(), "GPU-1", want); err != nil || !strings.Contains(note, "raised to 100%") {
		t.Fatalf("a hot GPU: %q %v", note, err)
	}
	fans.calls = nil
	limit := 250
	if err := n.Apply(context.Background(), "GPU-1", store.DeviceSettings{PowerLimitW: &limit}); err != nil || !slices.Equal(fans.calls, []string{"reset GPU-1"}) {
		t.Fatalf("a raised fan with no fan speed asked any more stays under the controller: %v %v", fans.calls, err)
	}
	fans.calls = nil
	if err := n.Apply(context.Background(), "GPU-1", want); err != nil || !slices.Equal(fans.calls, []string{"set GPU-1 050"}) {
		t.Fatalf("a fan speed asked again after the raise was let go: %v %v", fans.calls, err)
	}
}

func TestALostGPUIsSeenInAnyOfSeveralFansErrors(t *testing.T) {
	refused, lost := &nvmlError{what: "fan 0", code: 4, text: "No permission"}, &nvmlError{what: "fan 1", code: nvmlGPUIsLost, text: "GPU is lost"}
	if !nvmlLost(errors.Join(refused, lost)) || !nvmlLost(fmt.Errorf("set: %w", errors.Join(nil, refused, lost))) {
		t.Fatal("a lost GPU behind another fan's refusal is not seen")
	}
	if nvmlLost(errors.Join(refused, errors.New("other"))) || nvmlLost(nil) {
		t.Fatal("a refusal taken for a lost GPU")
	}
}

func TestNVMLThatCouldNotStartIsTriedAgainLater(t *testing.T) {
	saved := nvmlReinitEvery
	defer func() { nvmlReinitEvery = saved }()
	up, opens, inits := false, 0, 0
	l := &nvmlLoader{open: func() (*nvmlLib, error) {
		opens++
		return &nvmlLib{
			init: func() int32 {
				inits++
				if up {
					return nvmlSuccess
				}
				return nvmlDriverNotLoaded
			},
			handleByUUID: func(string, *uintptr) int32 { return nvmlSuccess },
			errorString:  func(r int32) string { return fmt.Sprintf("code %d", r) },
		}, nil
	}}
	nvmlReinitEvery = time.Hour
	if _, err := l.load(); err == nil {
		t.Fatal("NVML started without its driver")
	}
	up = true
	if _, err := l.load(); err == nil || inits != 1 {
		t.Fatalf("NVML tried again at once after it could not start: %v (inits %d)", err, inits)
	}
	nvmlReinitEvery = 0
	if lib, err := l.load(); err != nil || lib == nil || opens != 1 || inits != 2 {
		t.Fatalf("NVML that could not start is not tried again: %v (opens %d, inits %d)", err, opens, inits)
	}
	lacking := &nvmlLoader{open: func() (*nvmlLib, error) { opens++; return nil, fmt.Errorf("%w: [nvmlInit_v2]", errNVMLLacks) }}
	opens = 0
	lacking.load()
	lacking.load()
	if opens != 1 {
		t.Fatalf("an NVML that lacks what is needed is opened again: %d", opens)
	}
}

func TestAGuardAimsAFanTheDriverTookBackAgainAtOnceEvenOnAHotGPU(t *testing.T) {
	ctx := context.Background()
	fans := &fakeFans{temp: 88, slowdown: 90}
	n, want := hotGPU(t, fans, 50)
	if note, err := n.Guard(ctx, "GPU-1", want); err != nil || !strings.Contains(note, "raised to 100%") {
		t.Fatalf("a hot GPU: %q %v", note, err)
	}
	fans.aimed["GPU-1"], fans.calls = []int{30, 30}, nil
	_, err := n.Guard(ctx, "GPU-1", want)
	if !errors.Is(err, errSettingsLost) || !slices.Equal(fans.calls, []string{"set GPU-1 100"}) || !slices.Equal(fans.aimed["GPU-1"], []int{100, 100}) {
		t.Fatalf("a raised fan the driver took back on a hot GPU is left for the controller, which may wait: %v %v %v", err, fans.calls, fans.aimed["GPU-1"])
	}
}

func TestAFanLetDownOnlyInPartIsRaisedAgainWhole(t *testing.T) {
	ctx := context.Background()
	fans := &fakeFans{temp: 88, slowdown: 90, blind: true}
	n, want := hotGPU(t, fans, 40)
	if note, err := n.Guard(ctx, "GPU-1", want); err != nil || !strings.Contains(note, "raised to 100%") {
		t.Fatalf("a hot GPU: %q %v", note, err)
	}
	fans.temp, fans.stuck, fans.calls = 70, map[int]bool{1: true}, nil
	if _, err := n.Guard(ctx, "GPU-1", want); err == nil || !slices.Equal(fans.calls, []string{"set GPU-1 040", "set GPU-1 100"}) {
		t.Fatalf("a release that failed in part: %v %v", err, fans.calls)
	}
	if got := fans.aimed["GPU-1"]; !slices.Equal(got, []int{100, 100}) {
		t.Fatalf("a release that failed in part left the fans of a GPU still taken for raised at %v", got)
	}
}

func TestSettingsAppliedWhileNVMLStartedAgainAreAppliedAgainAtOnce(t *testing.T) {
	ctx := context.Background()
	fans := &fakeFans{temp: 60, slowdown: 90}
	smi := &fakeSMI{}
	n := &NVIDIA{Command: smi.run, Fans: fans}
	if _, err := n.Capabilities(ctx, "GPU-1"); err != nil {
		t.Fatal(err)
	}
	full, limit := 100, 250
	fans.bump = 1
	if err := n.Apply(ctx, "GPU-1", store.DeviceSettings{FanSpeedPct: &full, PowerLimitW: &limit}); err != nil {
		t.Fatal(err)
	}
	set := 0
	for _, call := range smi.calls {
		if call == "-i GPU-1 -pl 250" {
			set++
		}
	}
	if set != 2 {
		t.Fatalf("a power limit set before NVML started again within the same apply is set %d time(s), not again", set)
	}
}

func TestAResetThatLeavesTheFansAimedWhereTheyWereIsStillFound(t *testing.T) {
	fans := &fakeFans{temp: 60, slowdown: 90}
	n, want := hotGPU(t, fans, 40)
	fans.resets++
	fans.calls = nil
	if _, err := n.Guard(context.Background(), "GPU-1", want); !errors.Is(err, errSettingsLost) || len(fans.calls) != 0 {
		t.Fatalf("clocks and power a reset may have taken, with the fans aimed where they were, are taken for in place: %v %v", err, fans.calls)
	}
}

func TestADriftedFanIsSeenWhenAnotherFanCannotBeRead(t *testing.T) {
	fans := &fakeFans{temp: 60, slowdown: 90}
	n, want := hotGPU(t, fans, 100)
	fans.aimed["GPU-1"][0], fans.unread = 30, map[int]bool{1: true}
	if _, err := n.Guard(context.Background(), "GPU-1", want); !errors.Is(err, errSettingsLost) || !strings.Contains(err.Error(), "fan 0") {
		t.Fatalf("a fan back under the driver beside a fan that cannot be read: %v", err)
	}
}

func TestALostGPUAskedForFullFansIsFoundWhenItsFansCannotBeRead(t *testing.T) {
	saved := nvmlReinitEvery
	nvmlReinitEvery = 0
	defer func() { nvmlReinitEvery = saved }()
	lost := false
	lib := &nvmlLib{
		init:         func() int32 { lost = false; return nvmlSuccess },
		shutdown:     func() int32 { return nvmlSuccess },
		handleByUUID: func(string, *uintptr) int32 { return nvmlSuccess },
		numFans:      func(_ uintptr, n *uint32) int32 { *n = 2; return nvmlSuccess },
		minMaxFan:    func(_ uintptr, low, high *uint32) int32 { *low, *high = 30, 100; return nvmlSuccess },
		setFan:       func(uintptr, uint32, uint32) int32 { return nvmlSuccess },
		setDefault:   func(uintptr, uint32) int32 { return nvmlSuccess },
		temperature: func(_ uintptr, _ uint32, temp *uint32) int32 {
			if lost {
				return nvmlUnknownError
			}
			*temp = 60
			return nvmlSuccess
		},
		errorString: func(r int32) string { return fmt.Sprintf("code %d", r) },
	}
	ctx := context.Background()
	n := &NVIDIA{Command: (&fakeSMI{}).run, Fans: nvmlFans{nvml: lib}}
	if _, err := n.Capabilities(ctx, "GPU-1"); err != nil {
		t.Fatal(err)
	}
	full := 100
	want := store.DeviceSettings{FanSpeedPct: &full}
	if err := n.Apply(ctx, "GPU-1", want); err != nil {
		t.Fatal(err)
	}
	if note, err := n.Guard(ctx, "GPU-1", want); err != nil || note != "" {
		t.Fatalf("a GPU in reach: %q %v", note, err)
	}
	lost = true
	if _, err := n.Guard(ctx, "GPU-1", want); !errors.Is(err, errSettingsLost) {
		t.Fatalf("a lost GPU asked for full fans whose aim cannot be read is not found: %v", err)
	}
}

func TestALostGPUWhoseFansCannotBeReadIsRaisedAgainAtOnce(t *testing.T) {
	ctx := context.Background()
	fans := &fakeFans{temp: 88, slowdown: 90, blind: true}
	n, want := hotGPU(t, fans, 40)
	if note, err := n.Guard(ctx, "GPU-1", want); err != nil || !strings.Contains(note, "raised to 100%") {
		t.Fatalf("a hot GPU: %q %v", note, err)
	}
	fans.aimed["GPU-1"], fans.resets, fans.calls = []int{30, 30}, fans.resets+1, nil
	_, err := n.Guard(ctx, "GPU-1", want)
	if !errors.Is(err, errSettingsLost) || !slices.Equal(fans.calls, []string{"set GPU-1 100"}) || !slices.Equal(fans.aimed["GPU-1"], []int{100, 100}) {
		t.Fatalf("a raised fan a reset took back on a GPU whose fans cannot be read waits for the controller: %v %v %v", err, fans.calls, fans.aimed["GPU-1"])
	}
}

func TestAFanAimedBelowFullThatDriftedIsLeftToTheControllerToSet(t *testing.T) {
	fans := &fakeFans{temp: 60, slowdown: 90}
	n, want := hotGPU(t, fans, 50)
	fans.aimed["GPU-1"], fans.calls = []int{30, 30}, nil
	if _, err := n.Guard(context.Background(), "GPU-1", want); !errors.Is(err, errSettingsLost) || len(fans.calls) != 0 {
		t.Fatalf("a fan below full that drifted is set by the guard at every pass, past the controller's wait: %v %v", err, fans.calls)
	}
}

func TestAFanThatCannotBeLetDownIsTriedAgainLaterNotAtEveryPass(t *testing.T) {
	ctx := context.Background()
	at := time.Now()
	fans := &fakeFans{temp: 88, slowdown: 90}
	n, want := hotGPU(t, fans, 40)
	n.Now = func() time.Time { return at }
	if note, err := n.Guard(ctx, "GPU-1", want); err != nil || !strings.Contains(note, "raised to 100%") {
		t.Fatalf("a hot GPU: %q %v", note, err)
	}
	fans.temp, fans.stuck, fans.calls = 70, map[int]bool{1: true}, nil
	if _, err := n.Guard(ctx, "GPU-1", want); err == nil || !slices.Equal(fans.calls, []string{"set GPU-1 040", "set GPU-1 100"}) {
		t.Fatalf("a release that failed: %v %v", err, fans.calls)
	}
	fans.calls, at = nil, at.Add(30*time.Second)
	if _, err := n.Guard(ctx, "GPU-1", want); err != nil || len(fans.calls) != 0 {
		t.Fatalf("a release that failed is tried again at the next pass: %v %v", err, fans.calls)
	}
	at = at.Add(31 * time.Second)
	if _, err := n.Guard(ctx, "GPU-1", want); err == nil || !slices.Equal(fans.calls, []string{"set GPU-1 040", "set GPU-1 100"}) {
		t.Fatalf("a release that failed is not tried again a minute later: %v %v", err, fans.calls)
	}
}

func TestFansAimedAtFullAgainAfterARestartAreNotSetAgainUntilTheNext(t *testing.T) {
	ctx := context.Background()
	fans := &fakeFans{temp: 60, slowdown: 90}
	n, want := hotGPU(t, fans, 100)
	fans.resets++
	fans.calls = nil
	if _, err := n.Guard(ctx, "GPU-1", want); !errors.Is(err, errSettingsLost) || !slices.Equal(fans.calls, []string{"set GPU-1 100"}) {
		t.Fatalf("fans after a restart: %v %v", err, fans.calls)
	}
	fans.calls = nil
	if _, err := n.Guard(ctx, "GPU-1", want); !errors.Is(err, errSettingsLost) || len(fans.calls) != 0 {
		t.Fatalf("fans aimed at 100%% again after a restart are set again at every pass: %v %v", err, fans.calls)
	}
	fans.resets++
	if _, err := n.Guard(ctx, "GPU-1", want); !errors.Is(err, errSettingsLost) || !slices.Equal(fans.calls, []string{"set GPU-1 100"}) {
		t.Fatalf("fans are not aimed at 100%% again after the next restart: %v %v", err, fans.calls)
	}
}
