package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"time"

	"kairo/internal/config"
	"kairo/internal/incusproject"
	"kairo/internal/processidentity"
	"kairo/internal/store"
)

const ociRunArg = "__kairo-oci-run"

type ociRuntime interface {
	run(ctx context.Context, spec containerSpec, logf func(string, ...any), starting func(handle string) bool) (handle string, exit int, err error)
	stop(ctx context.Context, handle string) error
	kill(ctx context.Context, handle string) error
	remove(ctx context.Context, handle string) error
	containers(ctx context.Context) ([]ociContainer, error)
	stats(ctx context.Context, handle string) (usageSample, error)
	probe(ctx context.Context) error
}

type ociContainer struct {
	attempt string
	running bool
	handle  string
}

type ociCaps struct {
	dirsOnly bool
	vm       bool
}

func ociCapsOf(kind string) (ociCaps, bool) {
	switch kind {
	case config.KindIncus:
		return ociCaps{}, true
	case config.KindWSLC:
		return ociCaps{dirsOnly: true, vm: true}, true
	}
	return ociCaps{}, false
}

func specRuntime(spec containerSpec) string {
	if spec.Runtime != "" {
		return spec.Runtime
	}
	return config.KindIncus
}

type ociBackend struct {
	e    *Local
	kind string
	caps ociCaps
	rt   ociRuntime
}

func (b ociBackend) launcher(launch *store.Launch) (*exec.Cmd, error) {
	if b.rt == nil {
		return nil, fmt.Errorf("executor %s: kind %q runs no containers here (every executor runs containers: incus, pct, wslc)", b.e.ID, b.kind)
	}
	opts := containerOptions{runArg: ociRunArg, runtime: b.kind, dirsOnly: b.caps.dirsOnly, vm: b.caps.vm}
	return b.e.containerCommand(launch, opts)
}

func (b ociBackend) liveness(ctx context.Context, attemptID string, _ int, _ string) (processidentity.Liveness, error) {
	c, ok, err := b.container(ctx, attemptID)
	if err != nil {
		return processidentity.LivenessUnknown, err
	}
	if ok && c.running {
		return processidentity.LivenessAlive, nil
	}
	return processidentity.LivenessAbsent, nil
}

func (b ociBackend) container(ctx context.Context, attemptID string) (ociContainer, bool, error) {
	if b.rt == nil {
		return ociContainer{}, false, fmt.Errorf("executor %s: kind %s does not run here", b.e.ID, b.kind)
	}
	list, err := b.rt.containers(ctx)
	if err != nil {
		return ociContainer{}, false, err
	}
	for _, c := range list {
		if c.attempt == attemptID {
			return c, true, nil
		}
	}
	return ociContainer{}, false, nil
}

func (b ociBackend) stop(ctx context.Context, t processTree) error {
	if alive, _ := t.launcherAlive(); alive {
		if err := b.e.stopLauncherTree(ctx, t); err == nil {
			return nil
		}
	}
	c, ok, err := b.container(ctx, t.attemptID)
	if err != nil || !ok || !c.running {
		return err
	}
	go func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), (wslcStopSeconds+30)*time.Second)
		defer cancel()
		if err := b.rt.stop(stopCtx, c.handle); err != nil {
			b.e.Logger.Warn("container not stopped", "attempt_id", t.attemptID, "container", c.handle, "error", err)
		}
	}()
	return nil
}

func (b ociBackend) kill(ctx context.Context, t processTree) error {
	var errs []error
	c, ok, err := b.container(ctx, t.attemptID)
	switch {
	case err != nil:
		errs = append(errs, err)
	case ok && c.running:
		errs = append(errs, b.rt.kill(ctx, c.handle))
	}
	errs = append(errs, b.e.killLauncherTree(ctx, t))
	return errors.Join(errs...)
}

func (b ociBackend) alive(ctx context.Context, t processTree) (bool, error) {
	alive, err := b.e.launcherTreeAlive(ctx, t)
	if err != nil || alive {
		return alive, err
	}
	c, ok, err := b.container(ctx, t.attemptID)
	return ok && c.running, err
}

func (b ociBackend) sample(ctx context.Context, targets []usageTarget) map[string]usageSample {
	out := map[string]usageSample{}
	if b.rt == nil {
		return out
	}
	list, err := b.rt.containers(ctx)
	if err != nil {
		return out
	}
	for _, t := range targets {
		for _, c := range list {
			if c.attempt != t.attemptID || !c.running {
				continue
			}
			if s, err := b.rt.stats(ctx, c.handle); err == nil {
				out[t.attemptID] = s
			}
		}
	}
	return out
}

func (b ociBackend) ended(attemptID string) {
	_ = os.RemoveAll(b.e.containerDir(attemptID))
	removeAttemptSecrets(b.e.ID, attemptID)
	b.e.storeWork().sweepSoon()
}

func (b ociBackend) sweep(ctx context.Context) {
	if b.rt != nil {
		b.e.storeWork().sweepContainers(ctx, b.rt)
	}
}

func (e *storeWorker) sweepContainers(ctx context.Context, rt ociRuntime) {
	ctx, cancel := context.WithTimeout(ctx, containerSweepTimeout)
	defer cancel()
	list, err := rt.containers(ctx)
	if err != nil {
		e.roundProblem(&e.containerSweeps, "", "containers not listed", err)
		return
	}
	e.sweepSecrets()
	e.roundProblem(&e.containerSweeps, "", "", nil)
	for _, c := range list {
		if e.attemptRunsHere(c.attempt) {
			continue
		}
		if err := rt.remove(ctx, c.handle); err != nil {
			e.roundProblem(&e.containerSweeps, c.handle, "container not removed", err)
			continue
		}
		_ = os.RemoveAll(e.containerDir(c.attempt))
		e.Logger.Info("container of an attempt no longer running removed", "container", c.handle, "attempt_id", c.attempt, "running", c.running)
	}
}

func ociRun(specPath string) int {
	logf := func(format string, a ...any) {
		_, _ = os.Stderr.Seek(0, io.SeekEnd)
		fmt.Fprintf(os.Stderr, "kairo container: "+format+"\n", a...)
	}
	spec, err := readContainerSpec(specPath)
	if err != nil {
		logf("%v", err)
		return shimNotStarted
	}
	incusproject.Name = spec.Project
	kind := specRuntime(spec)
	rt, ok := runtimeFor(kind)
	if !ok {
		logf("runtime %s does not run on %s", kind, runtime.GOOS)
		return shimNotStarted
	}
	if runtime.GOOS != "windows" && os.Getenv("HOME") == "" {
		_ = os.Setenv("HOME", "/root")
	}
	ctx, cancelStart := context.WithCancel(context.Background())
	defer cancelStart()
	var mu sync.Mutex
	current, stopAsked := "", false
	done := make(chan struct{})
	sigs := make(chan os.Signal, 8)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	go func() {
		for range sigs {
			mu.Lock()
			first, handle := !stopAsked, current
			stopAsked = true
			mu.Unlock()
			if first && handle == "" {
				cancelStart()
			}
			if !first || handle == "" {
				continue
			}
			go stopContainer(ctx, rt, handle, spec.Instance, done, logf)
		}
	}()
	handle, exit, err := rt.run(ctx, spec, logf, func(h string) bool {
		mu.Lock()
		defer mu.Unlock()
		current = h
		return !stopAsked
	})
	close(done)
	signal.Stop(sigs)
	mu.Lock()
	asked := stopAsked
	mu.Unlock()
	if asked && exit == shimNotStarted && handle == "" {
		logf("asked to stop while it was being made: not started (%v)", err)
		exit, err = exitStoppedBeforeStart, nil
	}
	if err != nil {
		logf("%v", err)
		if exit == shimNotStarted {
			writeNotStarted(spec.RunDir, err)
		}
	}
	if handle != "" {
		rmCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		if err := rt.remove(rmCtx, handle); err != nil {
			logf("container %s not removed: %v", handle, err)
		}
		cancel()
	}
	_ = os.Remove(specPath)
	return exit
}

const exitStoppedBeforeStart = 128 + 15

func stopContainer(ctx context.Context, rt ociRuntime, handle, instance string, done <-chan struct{}, logf func(string, ...any)) {
	logf("stopping %s", instance)
	deadline := time.Now().Add((wslcStopSeconds + 30) * time.Second)
	for {
		stopCtx, cancel := context.WithDeadline(ctx, deadline)
		err := rt.stop(stopCtx, handle)
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			logf("container %s not stopped: %v", instance, err)
			return
		}
		select {
		case <-done:
			return
		case <-time.After(2 * time.Second):
		}
	}
}

var runtimeFor = runtimeNamed

func runOCIHelper(args []string) {
	if len(args) != 3 {
		return
	}
	switch args[1] {
	case ociRunArg, containerRunArg, wslcRunArg:
		os.Exit(ociRun(args[2]))
	}
}
