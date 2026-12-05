package executor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	wslcRunArg      = "__kairo-wslc-run"
	wslcUser        = "0:0"
	wslcShm         = "16g"
	wslcStopSeconds = 30
	wslcLinuxBinary = "kairo-linux"
)

func wslcExe() string {
	if p, err := exec.LookPath("wslc"); err == nil {
		return p
	}
	return filepath.Join(os.Getenv("ProgramFiles"), "WSL", "wslc.exe")
}

var wslcCommand = func(ctx context.Context, args ...string) ([]byte, error) {
	if err := guardWslc(ctx, args); err != nil {
		return nil, err
	}
	return wslcRaw(ctx, args...)
}

var wslcRaw = func(ctx context.Context, args ...string) ([]byte, error) {
	limit := wslcCallTimeout
	if args[0] == "pull" {
		limit = wslcPullTimeout
	}
	ctx, cancel := withDefaultTimeout(ctx, limit)
	defer cancel()
	cmd := boundCommand(ctx, wslcExe(), args...)
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			err = fmt.Errorf("%w (%w)", err, context.Cause(ctx))
		}
		return out.Bytes(), fmt.Errorf("wslc %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return out.Bytes(), nil
}

func wslcRunArgs(spec containerSpec) []string {
	args := []string{"run", "--name", spec.Instance, "--user", wslcUser,
		"--entrypoint", containerRoot + "/bin/kairo",
		"--label", "kairo.attempt=" + spec.AttemptID,
		"--stop-signal", "SIGTERM", "--stop-timeout", fmt.Sprint(wslcStopSeconds),
		"--shm-size", wslcShm, "--pull", "never"}
	if len(spec.GPUs) > 0 {
		args = append(args, "--gpus", "all")
	}
	if spec.RAMBytes > 0 {
		args = append(args, "--memory", fmt.Sprintf("%dM", ramMiB(ramCeiling(spec.RAMBytes))))
	}
	for _, m := range spec.Mounts {
		v := m.Source + ":" + m.Path
		if m.ReadOnly {
			v += ":ro"
		}
		args = append(args, "--volume", v)
	}
	for _, p := range spec.Ports {
		args = append(args, "--publish", fmt.Sprintf("127.0.0.1:%d:%d", p.Host, p.Container))
	}
	return append(args, spec.Image, containerInitArg, containerSpecIn)
}

type wslcRuntime struct{}

func (wslcRuntime) run(ctx context.Context, spec containerSpec, logf func(string, ...any), starting func(string) bool) (string, int, error) {
	logf("container %s of %s", spec.Instance, spec.Image)
	if err := wslcGPUsWhole(ctx, spec.GPUs); err != nil {
		return "", shimNotStarted, err
	}
	if err := wslcWatched(ctx, func(ctx context.Context) error {
		_, err := wslcCommand(ctx, "pull", "--quiet", spec.Image)
		return err
	}); err != nil {
		return "", shimNotStarted, err
	}
	if err := wslcWatched(ctx, func(ctx context.Context) error {
		_, err := wslcCommand(ctx, "remove", "--force", spec.Instance)
		return err
	}); errors.Is(err, errWSLCWedged) {
		return "", shimNotStarted, err
	}
	state := func() (string, bool, error) {
		ctx, cancel := context.WithTimeout(ctx, wslcWatchCall)
		defer cancel()
		return wslcState(ctx, spec.Instance)
	}
	if !starting(spec.Instance) {
		logf("asked to stop before %s started: not started", spec.Instance)
		return "", exitStoppedBeforeStart, nil
	}
	if spec.Gang != nil {
		go wslcJoinSegment(ctx, spec, logf)
	}
	if s := spec.Service; s != nil {
		go wslcConnect(ctx, spec.Instance, s.Device, s.Address, logf)
	}
	exitFile := filepath.Join(spec.RunDir, "exit")
	var runErr error
	for try := 1; ; try++ {
		if try > 1 && !starting(spec.Instance) {
			logf("asked to stop before %s started: not started", spec.Instance)
			return spec.Instance, exitStoppedBeforeStart, nil
		}
		said := &tailBuffer{limit: notStartedLimit}
		runErr = wslcWatched(ctx, func(ctx context.Context) error {
			return wslcStart(ctx, wslcRunArgs(spec), io.MultiWriter(os.Stderr, said))
		})
		if runErr == nil {
			break
		}
		if tail := strings.TrimSpace(said.String()); tail != "" {
			runErr = fmt.Errorf("%w: %s", runErr, tail)
		}
		logf("wslc run %s: %v", spec.Instance, runErr)
		if _, written := readExitFile(exitFile); written || try == wslcRunTries || initBegan(spec.RunDir) || errors.Is(runErr, errWSLCWedged) {
			break
		}
		if st, found, err := state(); err == nil && found && !wslcNeverRan(st) {
			break
		}
		time.Sleep(time.Duration(try) * wslcRunPause)
	}
	if _, written := readExitFile(exitFile); !written && runErr != nil {
		if !initBegan(spec.RunDir) {
			return spec.Instance, shimNotStarted, fmt.Errorf("wslc run %s: %w", spec.Instance, runErr)
		}
		if errors.Is(runErr, errWSLCWedged) {
			return spec.Instance, -1, fmt.Errorf("wslc run %s: %w", spec.Instance, runErr)
		}
	}
	unlisted := 0
	for deadline := time.Now().Add(wslcExitWait); time.Now().Before(deadline); time.Sleep(wslcListPause) {
		state, found, err := state()
		if err != nil {
			if unlisted++; unlisted >= wslcListTries {
				logf("containers not listed %d times running: %v", unlisted, err)
				break
			}
			continue
		}
		unlisted = 0
		if !found || !wslcAlive(state) {
			break
		}
	}
	exit, ok := readExitFile(exitFile)
	if !ok {
		logf("the container stopped without writing its exit")
		exit = -1
	}
	return spec.Instance, exit, nil
}

func wslcJoinSegment(ctx context.Context, spec containerSpec, logf func(string, ...any)) {
	wslcConnect(ctx, spec.Instance, spec.Gang.Device, spec.Gang.Address, logf)
}

func wslcConnect(ctx context.Context, instance, network, prefixed string, logf func(string, ...any)) {
	address, err := netip.ParsePrefix(prefixed)
	if err != nil {
		logf("segment address %q: %v", prefixed, err)
		return
	}
	for deadline := time.Now().Add(gangAddressWait); ; time.Sleep(500 * time.Millisecond) {
		if _, found, err := wslcState(ctx, instance); err == nil && found {
			break
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			logf("container %s not made in %s: not connected to segment network %s", instance, gangAddressWait, network)
			return
		}
	}
	if _, err := wslcCommand(ctx, "network", "connect", "--ip", address.Addr().String(), network, instance); err != nil {
		logf("connect %s to segment network %s: %v", instance, network, err)
		return
	}
	logf("%s connected to segment network %s as %s", instance, network, address.Addr())
}

func wslcState(ctx context.Context, name string) (string, bool, error) {
	list, err := wslcContainers(ctx)
	if err != nil {
		return "", false, err
	}
	for _, c := range list {
		if c.Names == name {
			return c.State, true, nil
		}
	}
	return "", false, nil
}

func wslcAlive(state string) bool {
	switch strings.ToLower(state) {
	case "exited", "created", "dead", "stopped":
		return false
	}
	return true
}

func wslcNeverRan(state string) bool {
	return strings.EqualFold(state, "created")
}

type tailBuffer struct {
	mu    sync.Mutex
	limit int
	b     []byte
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.b = append(t.b, p...)
	if over := len(t.b) - t.limit; over > 0 {
		t.b = append(t.b[:0], t.b[over:]...)
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.b)
}

var wslcStart = func(ctx context.Context, args []string, stderr io.Writer) error {
	run := boundCommand(ctx, wslcExe(), args...)
	run.Stdout, run.Stderr = io.Discard, stderr
	return run.Run()
}

var errWSLCWedged = errors.New("the wslc session did not answer")

func wslcWatched(ctx context.Context, call func(context.Context) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	done := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		answered := time.Now()
		tick := time.NewTicker(wslcWatchEvery)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			lctx, lcancel := context.WithTimeout(ctx, wslcWatchCall)
			_, err := wslcContainers(lctx)
			lcancel()
			if err == nil {
				answered = time.Now()
				continue
			}
			if since := time.Since(answered); since >= wslcWedgedAfter {
				cancel(fmt.Errorf("%w for %s: %v", errWSLCWedged, since.Round(time.Second), err))
				return
			}
		}
	}()
	err := call(ctx)
	close(done)
	<-watched
	if cause := context.Cause(ctx); errors.Is(cause, errWSLCWedged) {
		return fmt.Errorf("%w (%v)", cause, err)
	}
	return err
}

func initBegan(runDir string) bool {
	_, err := os.Lstat(filepath.Join(runDir, initBeganName))
	return err == nil
}

var wslcGPUs = func(ctx context.Context) (int, error) {
	out, err := exec.CommandContext(ctx, "nvidia-smi", "--query-gpu=uuid", "--format=csv,noheader").Output()
	if err != nil {
		return 0, fmt.Errorf("nvidia-smi: %w", err)
	}
	return len(strings.Fields(string(out))), nil
}

func wslcGPUsWhole(ctx context.Context, leased []string) error {
	if len(leased) == 0 {
		return nil
	}
	n, err := wslcGPUs(ctx)
	if err != nil {
		return fmt.Errorf("the host's GPUs not counted (a wslc container is given all of them): %w", err)
	}
	if n > len(leased) {
		return fmt.Errorf("a wslc container is given all %d of the host's GPUs, and this attempt leases %d: lease all of them (count = %d), or run it where containers get only theirs", n, len(leased), n)
	}
	return nil
}

func (wslcRuntime) probe(ctx context.Context) error {
	volume := ContainerPrefix + "probe"
	if _, err := wslcCommand(ctx, "volume", "create", volume); err != nil {
		return err
	}
	_, err := wslcCommand(ctx, "volume", "remove", volume)
	return err
}

func (wslcRuntime) stop(ctx context.Context, name string) error {
	_, err := wslcCommand(ctx, "stop", "--time", fmt.Sprint(wslcStopSeconds), name)
	return err
}

func (wslcRuntime) kill(ctx context.Context, name string) error {
	_, err := wslcCommand(ctx, "kill", name)
	return err
}

func (wslcRuntime) stats(ctx context.Context, name string) (usageSample, error) {
	out, err := wslcCommand(ctx, "stats", "--format", "json", name)
	if err != nil {
		return usageSample{}, err
	}
	return wslcUsage(out)
}

func wslcUsage(out []byte) (usageSample, error) {
	var s struct {
		MemUsage string `json:"MemUsage"`
		BlockIO  string `json:"BlockIO"`
		CPUPerc  string `json:"CPUPerc"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(bytes.SplitN(out, []byte("\n"), 2)[0]), &s); err != nil {
		return usageSample{}, fmt.Errorf("wslc stats: %w", err)
	}
	var u usageSample
	if mem, _, ok := strings.Cut(s.MemUsage, "/"); ok {
		if n, err := parseSize(mem); err == nil {
			u.ram = &n
		}
	}
	if _, w, ok := strings.Cut(s.BlockIO, "/"); ok {
		if n, err := parseSize(w); err == nil {
			u.written = &n
		}
	}
	if perc, ok := strings.CutSuffix(strings.TrimSpace(s.CPUPerc), "%"); ok {
		if v, err := strconv.ParseFloat(strings.TrimSpace(perc), 64); err == nil && v >= 0 {
			millis := int64(v * 10)
			u.cpuMillis = &millis
		}
	}
	return u, nil
}

func parseSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	units := []struct {
		suffix string
		bytes  float64
	}{{"KiB", 1 << 10}, {"MiB", 1 << 20}, {"GiB", 1 << 30}, {"TiB", 1 << 40}, {"kB", 1e3}, {"KB", 1e3}, {"MB", 1e6}, {"GB", 1e9}, {"TB", 1e12}, {"B", 1}}
	for _, u := range units {
		if num, ok := strings.CutSuffix(s, u.suffix); ok {
			v, err := strconv.ParseFloat(strings.TrimSpace(num), 64)
			if err != nil {
				return 0, fmt.Errorf("size %q: %w", s, err)
			}
			return int64(v * u.bytes), nil
		}
	}
	return 0, fmt.Errorf("size %q: no unit", s)
}

func (wslcRuntime) remove(ctx context.Context, name string) error {
	_, err := wslcCommand(ctx, "remove", "--force", name)
	return err
}

func (wslcRuntime) containers(ctx context.Context) ([]ociContainer, error) {
	list, err := wslcContainers(ctx)
	if err != nil {
		return nil, err
	}
	var out []ociContainer
	for _, c := range list {
		if id, ok := attemptOfInstance(c.Names); ok {
			out = append(out, ociContainer{attempt: id, running: wslcAlive(c.State), handle: c.Names})
		}
	}
	return out, nil
}

const (
	wslcRunTries  = 3
	wslcListTries = 5
)

var (
	wslcRunPause    = 3 * time.Second
	wslcListPause   = time.Second
	wslcExitWait    = (wslcStopSeconds + 60) * time.Second
	wslcWatchEvery  = time.Minute
	wslcWatchCall   = time.Minute
	wslcWedgedAfter = 5 * time.Minute
)

type wslcContainer struct {
	Names string `json:"Names"`
	State string `json:"State"`
}

func wslcContainers(ctx context.Context) ([]wslcContainer, error) {
	out, err := wslcCommand(ctx, "list", "--all", "--format", "json")
	if err != nil {
		return nil, err
	}
	var list []wslcContainer
	s := bufio.NewScanner(bytes.NewReader(out))
	s.Buffer(make([]byte, 1<<20), 16<<20)
	for s.Scan() {
		line := bytes.TrimSpace(s.Bytes())
		if len(line) == 0 {
			continue
		}
		var c wslcContainer
		if err := json.Unmarshal(line, &c); err != nil {
			return nil, fmt.Errorf("wslc list: %w", err)
		}
		list = append(list, c)
	}
	return list, s.Err()
}

func attemptOfInstance(name string) (string, bool) {
	rest, ok := strings.CutPrefix(name, ContainerPrefix+"att-")
	if !ok || rest == "" || strings.ContainsAny(rest, "-_") {
		return "", false
	}
	return "att_" + rest, true
}
