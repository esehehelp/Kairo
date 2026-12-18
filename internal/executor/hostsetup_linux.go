package executor

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func SetUpHost(ctx context.Context, s HostSetup) ([]string, error) {
	if os.Geteuid() != 0 {
		return nil, errors.New("kairo agent setup runs as root")
	}
	var uname unix.Utsname
	_ = unix.Uname(&uname)
	h := &hostSetter{
		engine: newIncusEngine(),
		total:  filesystemTotal,
		mountinfo: func() (string, error) {
			body, err := os.ReadFile("/proc/self/mountinfo")
			return string(body), err
		},
		noswap: kernelHasNoswap(unix.ByteSliceToString(uname.Release[:])),
		owner: func(path string) (int, int, error) {
			var st unix.Stat_t
			if err := unix.Stat(path, &st); err != nil {
				return 0, 0, err
			}
			return int(st.Uid), int(st.Gid), nil
		},
		inUse: secretsInUse,
		lock:  lockSecretsFile,
		lib:   "/usr/local/lib/kairo",
		self:  os.Executable,
	}
	return h.setUp(ctx, s)
}

func filesystemTotal(path string) int64 {
	for p := path; ; p = filepath.Dir(p) {
		var st unix.Statfs_t
		if err := unix.Statfs(p, &st); err == nil {
			return int64(st.Blocks) * int64(st.Bsize)
		}
		if filepath.Dir(p) == p {
			return 0
		}
	}
}
