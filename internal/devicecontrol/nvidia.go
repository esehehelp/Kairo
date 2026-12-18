package devicecontrol

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"kairo/internal/extcmd"
	"kairo/internal/store"
)

const nvidiaSMITimeout = 20 * time.Second

const nvidiaNotSupported = 3

type NVIDIA struct {
	Command func(ctx context.Context, args ...string) ([]byte, error)
	Timeout time.Duration
	Fans    gpuFans
	Now     func() time.Time

	mu       sync.Mutex
	caps     map[string]store.DeviceCapabilities
	raised   map[string]bool
	resetsAt map[string]uint64
	restored map[string]uint64
	release  map[string]releaseWait
}

type releaseWait struct {
	at    time.Time
	every time.Duration
}

const (
	releaseRetry    = time.Minute
	releaseRetryMax = 30 * time.Minute
)

func (n *NVIDIA) now() time.Time {
	if n.Now != nil {
		return n.Now()
	}
	return time.Now()
}

func (n *NVIDIA) fans() gpuFans {
	switch {
	case n.Fans != nil:
		return n.Fans
	case n.Command != nil:
		return noFans{}
	}
	return nvmlFans{}
}

func (n *NVIDIA) run(ctx context.Context, args ...string) ([]byte, error) {
	timeout := n.Timeout
	if timeout == 0 {
		timeout = nvidiaSMITimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if n.Command != nil {
		return n.Command(ctx, args...)
	}
	return extcmd.Output(ctx, "nvidia-smi", args...)
}

func (n *NVIDIA) Capabilities(ctx context.Context, uuid string) (store.DeviceCapabilities, error) {
	out, err := n.run(ctx, "-i", uuid, "-q", "-d", "SUPPORTED_CLOCKS")
	if err != nil {
		return store.DeviceCapabilities{}, fmt.Errorf("nvidia-smi supported clocks of %s: %w", uuid, err)
	}
	caps := parseSupportedClocks(out)
	out, err = n.run(ctx, "-i", uuid, "--query-gpu=power.min_limit,power.max_limit,power.default_limit", "--format=csv,noheader,nounits")
	if err != nil {
		return store.DeviceCapabilities{}, fmt.Errorf("nvidia-smi power limits of %s: %w", uuid, err)
	}
	limits := strings.Split(strings.TrimSpace(string(out)), ",")
	if len(limits) == 3 {
		caps.PowerLimitMinW, caps.PowerLimitMaxW, caps.PowerLimitDefaultW = watts(limits[0]), watts(limits[1]), watts(limits[2])
	}
	caps.Settings = []string{}
	if len(caps.GraphicsClocksMHz) != 0 {
		caps.Settings = append(caps.Settings, store.SettingGraphicsClockMax)
	}
	if len(caps.MemoryClocksMHz) != 0 {
		caps.Settings = append(caps.Settings, store.SettingMemoryClock)
	}
	if caps.PowerLimitMinW != nil && caps.PowerLimitMaxW != nil && caps.PowerLimitDefaultW != nil {
		caps.Settings = append(caps.Settings, store.SettingPowerLimit)
	}
	if count, low, high, err := n.fans().Fans(uuid); err != nil {
		caps.FanNotControllable = err.Error()
	} else {
		caps.Settings = append(caps.Settings, store.SettingFanSpeed)
		caps.Fans, caps.FanSpeedMinPct, caps.FanSpeedMaxPct = &count, &low, &high
	}
	n.mu.Lock()
	if n.caps == nil {
		n.caps = map[string]store.DeviceCapabilities{}
	}
	n.caps[uuid] = caps
	n.mu.Unlock()
	return caps, nil
}

func parseSupportedClocks(out []byte) store.DeviceCapabilities {
	var caps store.DeviceCapabilities
	scanner := bufio.NewScanner(bytes.NewReader(out))
	for scanner.Scan() {
		key, value, found := strings.Cut(scanner.Text(), ":")
		if !found {
			continue
		}
		mhz, err := strconv.Atoi(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(value), "MHz")))
		if err != nil {
			continue
		}
		switch strings.TrimSpace(key) {
		case "Memory":
			caps.MemoryClocksMHz = append(caps.MemoryClocksMHz, mhz)
		case "Graphics":
			caps.GraphicsClocksMHz = append(caps.GraphicsClocksMHz, mhz)
		}
	}
	for _, list := range []*[]int{&caps.MemoryClocksMHz, &caps.GraphicsClocksMHz} {
		slices.Sort(*list)
		*list = slices.Compact(*list)
	}
	return caps
}

func watts(field string) *float64 {
	v, err := strconv.ParseFloat(strings.TrimSpace(field), 64)
	if err != nil {
		return nil
	}
	return &v
}

func (n *NVIDIA) Apply(ctx context.Context, uuid string, s store.DeviceSettings) error {
	n.mu.Lock()
	caps, known := n.caps[uuid]
	n.mu.Unlock()
	var first []error
	if !known {
		var err error
		if caps, err = n.Capabilities(ctx, uuid); err != nil {
			if !s.IsDefault() {
				return err
			}
			first = append(first, fmt.Errorf("power limit not reset: %w", err))
		}
	}
	for try := 0; ; try++ {
		before := n.fans().Resets()
		errs := n.applyOnce(ctx, uuid, s, caps)
		if n.fans().Resets() != before && try == 0 {
			continue
		}
		n.mu.Lock()
		if n.resetsAt == nil {
			n.resetsAt = map[string]uint64{}
		}
		n.resetsAt[uuid] = before
		n.mu.Unlock()
		return errors.Join(append(first, errs...)...)
	}
}

func (n *NVIDIA) applyOnce(ctx context.Context, uuid string, s store.DeviceSettings, caps store.DeviceCapabilities) []error {
	var errs []error
	step := func(reset bool, args ...string) {
		_, err := n.run(ctx, append([]string{"-i", uuid}, args...)...)
		if err != nil && !(reset && exitCode(err) == nvidiaNotSupported) {
			errs = append(errs, fmt.Errorf("nvidia-smi %s: %w", strings.Join(args, " "), err))
		}
	}
	if v := s.GraphicsClockMaxMHz; v != nil {
		low := *v
		if len(caps.GraphicsClocksMHz) != 0 {
			low = min(caps.GraphicsClocksMHz[0], *v)
		}
		step(false, "-lgc", fmt.Sprintf("%d,%d", low, *v))
	} else {
		step(true, "-rgc")
	}
	if v := s.MemoryClockMHz; v != nil {
		step(false, "-lmc", fmt.Sprintf("%d,%d", *v, *v))
	} else {
		step(true, "-rmc")
	}
	switch {
	case s.PowerLimitW != nil:
		step(false, "-pl", strconv.Itoa(*s.PowerLimitW))
	case caps.PowerLimitDefaultW != nil:
		step(true, "-pl", strconv.FormatFloat(*caps.PowerLimitDefaultW, 'f', -1, 64))
	}
	if slices.Contains(caps.Settings, store.SettingFanSpeed) {
		n.mu.Lock()
		raised := n.raised[uuid]
		if s.FanSpeedPct == nil {
			delete(n.raised, uuid)
			delete(n.release, uuid)
			raised = false
		}
		n.mu.Unlock()
		switch {
		case s.FanSpeedPct != nil && raised:
			errs = append(errs, n.fans().Set(uuid, 100))
		case s.FanSpeedPct != nil:
			errs = append(errs, n.fans().Set(uuid, *s.FanSpeedPct))
		default:
			if err := n.fans().Reset(uuid); err != nil && !errors.Is(err, errNVMLNotSupported) {
				errs = append(errs, err)
			}
		}
	}
	return errs
}

func (n *NVIDIA) Guard(ctx context.Context, uuid string, want store.DeviceSettings) (string, error) {
	now := n.now()
	n.mu.Lock()
	caps, known := n.caps[uuid]
	raised := n.raised[uuid]
	resetsAt, applied := n.resetsAt[uuid]
	restored, restoredOnce := n.restored[uuid]
	release := n.release[uuid]
	n.mu.Unlock()
	if !known || !slices.Contains(caps.Settings, store.SettingFanSpeed) || want.FanSpeedPct == nil {
		return "", nil
	}
	fans := n.fans()
	temp, slowdown, heatErr := fans.Heat(uuid)
	if heatErr == nil && *want.FanSpeedPct < 100 {
		switch {
		case !raised && temp >= slowdown-fanGuardMargin:
			if err := fans.Set(uuid, 100); err != nil {
				return "", err
			}
			n.setRaised(uuid, true)
			return fmt.Sprintf("fan raised to 100%% from %d%%: %d °C, %d °C from its slowdown at %d °C", *want.FanSpeedPct, temp, slowdown-temp, slowdown), nil
		case raised && temp <= slowdown-fanGuardRelease && !now.Before(release.at):
			if err := fans.Set(uuid, *want.FanSpeedPct); err != nil {
				if back := fans.Set(uuid, 100); back != nil {
					err = errors.Join(err, fmt.Errorf("fan not raised again: %w", back))
				}
				release.every = min(max(2*release.every, releaseRetry), releaseRetryMax)
				release.at = now.Add(release.every)
				n.mu.Lock()
				if n.release == nil {
					n.release = map[string]releaseWait{}
				}
				n.release[uuid] = release
				n.mu.Unlock()
				return "", fmt.Errorf("fan not let down; tried again in %v: %w", release.every, err)
			}
			n.setRaised(uuid, false)
			return fmt.Sprintf("fan back to %d%%: %d °C", *want.FanSpeedPct, temp), nil
		}
	}
	expect := *want.FanSpeedPct
	if raised {
		expect = 100
	}
	got, _ := fans.Targets(uuid)
	var off []string
	for fan, pct := range got {
		if pct >= 0 && pct != expect {
			off = append(off, fmt.Sprintf("fan %d is aimed at %d%%", fan, pct))
		}
	}
	var lost error
	resets, restart := fans.Resets(), false
	switch {
	case len(off) != 0:
		lost = fmt.Errorf("%w: %s, not %d%%", errSettingsLost, strings.Join(off, ", "), expect)
	case applied && resets != resetsAt:
		lost, restart = fmt.Errorf("%w: NVML was started again since they were applied, after a GPU was lost", errSettingsLost), true
	default:
		return "", heatErr
	}
	if expect < 100 || restart && restoredOnce && restored == resets {
		return "", lost
	}
	if err := fans.Set(uuid, 100); err != nil {
		return "", errors.Join(lost, fmt.Errorf("fans not aimed at 100%% again: %w", err))
	}
	if restart {
		n.mu.Lock()
		if n.restored == nil {
			n.restored = map[string]uint64{}
		}
		n.restored[uuid] = resets
		n.mu.Unlock()
	}
	return "", fmt.Errorf("%w; aimed at 100%% again", lost)
}

func (n *NVIDIA) setRaised(uuid string, on bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.release, uuid)
	if n.raised == nil {
		n.raised = map[string]bool{}
	}
	if on {
		n.raised[uuid] = true
	} else {
		delete(n.raised, uuid)
	}
}

func exitCode(err error) int {
	var exit interface{ ExitCode() int }
	if errors.As(err, &exit) {
		return exit.ExitCode()
	}
	return -1
}

var errSettingsLost = errors.New("the device lost its settings")
