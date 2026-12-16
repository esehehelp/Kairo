package executor

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"
)

var secretsRoot = "/run/kairo/secrets"

const secretNoFollow = unix.O_NOFOLLOW

var secretsOnTmpfs = func(f *os.File) error {
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &st); err != nil {
		return err
	}
	if st.Type != unix.TMPFS_MAGIC {
		return fmt.Errorf("%s is not on a tmpfs", f.Name())
	}
	return nil
}

func secretsDirOwned(f *os.File) error {
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return fmt.Errorf("%s is no directory", f.Name())
	}
	if int(st.Uid) != os.Geteuid() {
		return fmt.Errorf("%s belongs to uid %d, not to this agent's %d", f.Name(), st.Uid, os.Geteuid())
	}
	return nil
}

var secretsMount struct {
	sync.Mutex
	warned map[string]bool
}

func ensureSecretsMount(logger *slog.Logger) {
	secretsMount.Lock()
	defer secretsMount.Unlock()
	warn := func(key, msg string, args ...any) {
		if secretsMount.warned == nil {
			secretsMount.warned = map[string]bool{}
		}
		if !secretsMount.warned[key] {
			secretsMount.warned[key] = true
			logger.Warn(msg, args...)
		}
	}
	swaps, _ := os.ReadFile("/proc/swaps")
	swapOn := swapActive(string(swaps))
	info, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		warn("mountinfo", "delivered secrets: mounts not read; their tmpfs is not checked for swap", "error", err)
		return
	}
	inUse, err := secretsInUse(secretsRoot)
	if err != nil {
		warn("in-use", "delivered secrets: their directory not read", "error", err)
		return
	}
	self, _ := os.Readlink("/proc/self/ns/mnt")
	init, _ := os.Readlink("/proc/1/ns/mnt")
	var uname unix.Utsname
	_ = unix.Uname(&uname)
	plan := planSecretsMount(parseMountinfo(string(info)), secretsRoot, swapOn, inUse, self != "" && self == init && os.Geteuid() == 0, kernelHasNoswap(unix.ByteSliceToString(uname.Release[:])))
	if plan.warn != "" {
		warn(plan.warn, "delivered secrets: "+plan.warn, "root", secretsRoot)
	}
	if !plan.mount {
		return
	}
	if plan.unmount {
		if err := unix.Unmount(secretsRoot, 0); err != nil {
			warn("unmount", "delivered secrets: their tmpfs, which may be swapped out, not unmounted to mount it again without swap", "root", secretsRoot, "error", err)
			return
		}
	}
	if err := os.MkdirAll(filepath.Dir(secretsRoot), 0o755); err != nil {
		warn("mkdir", "delivered secrets: their directory not made", "error", err)
		return
	}
	if err := os.MkdirAll(secretsRoot, 0o700); err != nil {
		warn("mkdir", "delivered secrets: their directory not made", "error", err)
		return
	}
	if err := unix.Mount("tmpfs", secretsRoot, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, "mode=0700,noswap"); err != nil {
		warn("mount", "delivered secrets: a tmpfs without swap not mounted for them; they are written to a tmpfs that may be swapped out", "root", secretsRoot, "error", err)
		return
	}
	after, err := os.ReadFile("/proc/self/mountinfo")
	if err == nil {
		if m, ok := mountAt(parseMountinfo(string(after)), secretsRoot); ok && m.fstype == "tmpfs" && m.has("noswap") {
			logger.Info("delivered secrets: a tmpfs without swap mounted for them", "root", secretsRoot)
			return
		}
	}
	warn("verify", "delivered secrets: their tmpfs mounted, but noswap not found among its options", "root", secretsRoot)
}
