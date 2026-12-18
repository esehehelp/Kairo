package executor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func SetUpHost(ctx context.Context, s HostSetup) ([]string, error) {
	if os.Geteuid() != 0 {
		return nil, errors.New("kairo agent setup runs as root")
	}
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	if err := rootOnly(self); err != nil {
		return nil, fmt.Errorf("kairo agent setup runs as root from %s, but %w: run it from a build only root can change", self, err)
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
		inUse:   secretsInUse,
		lock:    lockSecretsFile,
		lib:     "/usr/local/lib/kairo",
		self:    os.Executable,
		trusted: rootOnlyNoLink,
	}
	return h.setUp(ctx, s)
}

func rootOnlyNoLink(path string) error {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return err
	}
	switch st.Mode & unix.S_IFMT {
	case unix.S_IFDIR:
	case unix.S_IFREG:
		if st.Mode&0o100 == 0 {
			return fmt.Errorf("%s, mode %o, is not for root to run", path, st.Mode&0o7777)
		}
	default:
		return fmt.Errorf("%s is no plain file or directory", path)
	}
	return rootOnly(path)
}

func rootOnly(path string) error {
	for p := path; ; p = filepath.Dir(p) {
		var st unix.Stat_t
		if err := unix.Stat(p, &st); err != nil {
			return err
		}
		sticky := st.Mode&unix.S_ISVTX != 0 && st.Mode&unix.S_IFMT == unix.S_IFDIR && p != path
		if st.Uid != 0 || (st.Mode&0o022 != 0 && !sticky) {
			return fmt.Errorf("%s is %d's, mode %o, so another than root can change it", p, st.Uid, st.Mode&0o7777)
		}
		if filepath.Dir(p) == p {
			return nil
		}
	}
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
