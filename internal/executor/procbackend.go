package executor

import (
	"context"
	"os"
	"os/exec"
	"strings"

	"kairo/internal/envspec"
	"kairo/internal/processidentity"
	"kairo/internal/store"
)

type procBackend struct{ e *Local }

func (b procBackend) launcher(launch *store.Launch) (*exec.Cmd, error) {
	own := b.e.attemptEnv(launch)
	given := map[string]bool{}
	for _, kv := range own {
		given[envKey(envName(kv))] = true
	}
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if !envspec.Reserved(name) && !given[envKey(name)] {
			env = append(env, kv)
		}
	}
	cmd := exec.Command(launch.Argv[0], launch.Argv[1:]...)
	cmd.Dir = launch.CWD
	cmd.Env = append(env, own...)
	return cmd, cmd.Err
}

func (procBackend) liveness(_ context.Context, _ string, pid int, identity string) (processidentity.Liveness, error) {
	return processidentity.HostProcessLiveness(pid, identity)
}

func (procBackend) ended(string) {}

func (b procBackend) stop(ctx context.Context, t processTree) error {
	return b.e.stopLauncherTree(ctx, t)
}

func (b procBackend) kill(ctx context.Context, t processTree) error {
	return b.e.killLauncherTree(ctx, t)
}

func (b procBackend) alive(ctx context.Context, t processTree) (bool, error) {
	return b.e.launcherTreeAlive(ctx, t)
}

func (procBackend) sample(context.Context, []usageTarget) map[string]usageSample {
	return map[string]usageSample{}
}

func ForTestsRunKindlessAsProcesses() {
	kindlessBackend = func(e *Local) backend { return procBackend{e} }
}
