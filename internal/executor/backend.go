package executor

import (
	"context"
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
	if e.Kind == "" && kindlessBackend != nil {
		return kindlessBackend(e)
	}
	caps, _ := ociCapsOf(e.Kind)
	rt, _ := runtimeFor(e.Kind)
	return ociBackend{e: e, kind: e.Kind, caps: caps, rt: rt}
}
