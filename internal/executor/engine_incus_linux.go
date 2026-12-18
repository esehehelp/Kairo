package executor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
)

func newIncusEngine() *incusEngine {
	return &incusEngine{
		run: func(ctx context.Context, args ...string) ([]byte, error) { return incusCommand(ctx, nil, args...) },
		sh: func(ctx context.Context, name string, args ...string) ([]byte, error) {
			ctx, cancel := withDefaultTimeout(ctx, incusCallTimeout)
			defer cancel()
			out, err := boundCommand(ctx, name, args...).CombinedOutput()
			if err != nil {
				return out, commandError(name+" "+strings.Join(args, " "), err, out)
			}
			return out, nil
		},
		mounted:    mountedAt,
		privileged: func() bool { return os.Geteuid() == 0 },
		units:      "/etc/systemd/system",
		mounts:     "/var/lib/kairo/engine",
	}
}

func mountedAt(dir string) bool {
	body, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false
	}
	want := filepath.Clean(dir)
	for _, line := range strings.Split(string(body), "\n") {
		if f := strings.Fields(line); len(f) > 4 && filepath.Clean(unescapeMountField(f[4])) == want {
			return true
		}
	}
	return false
}
