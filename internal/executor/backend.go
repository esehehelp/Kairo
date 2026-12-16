package executor

import (
	"context"
	"errors"
	"os/exec"

	"kairo/internal/processidentity"
	"kairo/internal/store"
)

type backend interface {
	launcher(launch *store.Launch) (*exec.Cmd, error)
	liveness(ctx context.Context, attemptID string, pid int, identity string) (processidentity.Liveness, error)
	ended(attemptID string)
	stop(ctx context.Context, t processTree) error
	kill(ctx context.Context, t processTree) error
	alive(ctx context.Context, t processTree) (bool, error)
	sample(ctx context.Context, targets []usageTarget) map[string]usageSample
}

type instanceSweeper interface {
	sweep(ctx context.Context)
}

var kindlessBackend func(*Local) backend

func (e *Local) backend() backend {
	if e.anyKind {
		b := anyKindBackend{ociBackend: ociBackend{e: e}}
		for _, kind := range e.runKinds {
			if rt, ok := runtimeFor(kind); ok && rt != nil && runtimePresent(kind) {
				b.rts = append(b.rts, rt)
			}
		}
		return b
	}
	if e.Kind == "" && kindlessBackend != nil {
		return kindlessBackend(e)
	}
	caps, _ := ociCapsOf(e.Kind)
	rt, _ := runtimeFor(e.Kind)
	return ociBackend{e: e, kind: e.Kind, caps: caps, rt: rt}
}

type anyKindBackend struct {
	ociBackend
	rts []ociRuntime
}

func (b anyKindBackend) kill(ctx context.Context, t processTree) error {
	var errs []error
	for _, rt := range b.rts {
		list, err := rt.containers(ctx)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, c := range list {
			if c.attempt == t.attemptID && c.running {
				errs = append(errs, rt.kill(ctx, c.handle))
			}
		}
	}
	errs = append(errs, b.e.killLauncherTree(ctx, t))
	return errors.Join(errs...)
}

func (b anyKindBackend) alive(ctx context.Context, t processTree) (bool, error) {
	alive, err := b.e.launcherTreeAlive(ctx, t)
	if err != nil || alive {
		return alive, err
	}
	for _, rt := range b.rts {
		list, err := rt.containers(ctx)
		if err != nil {
			return false, err
		}
		for _, c := range list {
			if c.attempt == t.attemptID && c.running {
				return true, nil
			}
		}
	}
	return false, nil
}
