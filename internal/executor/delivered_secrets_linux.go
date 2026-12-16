package executor

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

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

var secretsWarned = map[string]bool{}

func ensureSecretsMount(logger *slog.Logger) {
	changeSecretsMount(func(inUse bool, inUseErr error) {
		warn := func(key, msg string, args ...any) {
			if !secretsWarned[key] {
				secretsWarned[key] = true
				logger.Warn(msg, args...)
			}
		}
		swaps, err := os.ReadFile("/proc/swaps")
		if err != nil {
			warn("swaps", "delivered secrets: whether swap is on not read; their tmpfs is mounted without swap all the same", "error", err)
		}
		swapOn := swapMayBeOn(swaps, err)
		info, err := os.ReadFile("/proc/self/mountinfo")
		if err != nil {
			warn("mountinfo", "delivered secrets: mounts not read; their tmpfs is not checked for swap", "error", err)
			return
		}
		if inUseErr != nil {
			warn("in-use", "delivered secrets: their directory not read", "error", inUseErr)
			return
		}
		self, _ := os.Readlink("/proc/self/ns/mnt")
		host, _ := os.Readlink("/proc/1/ns/mnt")
		var uname unix.Utsname
		_ = unix.Uname(&uname)
		plan := planSecretsMount(parseMountinfo(string(info)), secretsRoot, swapOn, inUse, self != "" && self == host && os.Geteuid() == 0, kernelHasNoswap(unix.ByteSliceToString(uname.Release[:])))
		if plan.warn != "" {
			warn(plan.warn, "delivered secrets: "+plan.warn, "root", secretsRoot)
		}
		if !plan.mount {
			return
		}
		fd, err := openRootOwnedDir(secretsRoot)
		if err != nil {
			warn("verify", "delivered secrets: a tmpfs without swap not mounted for them, as the way to their directory is not root's own directories", "root", secretsRoot, "error", err)
			return
		}
		defer unix.Close(fd)
		if err := unix.Mount("tmpfs", fmt.Sprintf("/proc/self/fd/%d", fd), "tmpfs", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, "mode=0700,noswap"); err != nil {
			warn("mount", "delivered secrets: a tmpfs without swap not mounted for them; they are written to a tmpfs that may be swapped out", "root", secretsRoot, "error", err)
			return
		}
		if after, err := os.ReadFile("/proc/self/mountinfo"); err == nil {
			if m, ok := mountAt(parseMountinfo(string(after)), secretsRoot); ok && m.fstype == "tmpfs" && m.has("noswap") {
				logger.Info("delivered secrets: a tmpfs without swap mounted for them", "root", secretsRoot)
				return
			}
		}
		warn("verify-mount", "delivered secrets: their tmpfs mounted, but noswap not found among its options", "root", secretsRoot)
	})
}

func lockSecretsFile(exclusive bool) (func(), error) {
	dir := filepath.Dir(secretsRoot)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	fd, err := unix.Open(filepath.Join(dir, "secrets.lock"), unix.O_RDWR|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("secrets lock: %w", err)
	}
	how := unix.LOCK_SH
	if exclusive {
		how = unix.LOCK_EX
	}
	for {
		if err = unix.Flock(fd, how); !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("secrets lock: %w", err)
	}
	return func() {
		_ = unix.Flock(fd, unix.LOCK_UN)
		unix.Close(fd)
	}, nil
}

func entryMountID(parent *os.Root, name string) (uint64, error) {
	f, err := parent.Open(".")
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var st unix.Statx_t
	if err = unix.Statx(int(f.Fd()), name, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_MNT_ID, &st); err != nil {
		return 0, err
	}
	if st.Mask&unix.STATX_MNT_ID != 0 {
		return st.Mnt_id, nil
	}
	return 1<<63 | unix.Mkdev(st.Dev_major, st.Dev_minor), nil
}

func rootOwnedDir(st unix.Stat_t) bool {
	writable := st.Mode&0o022 != 0 && st.Mode&unix.S_ISVTX == 0
	return st.Mode&unix.S_IFMT == unix.S_IFDIR && st.Uid == 0 && !writable
}

func openRootOwnedDir(path string) (int, error) {
	fd, err := unix.Open("/", unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	var top unix.Stat_t
	if err = unix.Fstat(fd, &top); err != nil || !rootOwnedDir(top) {
		unix.Close(fd)
		if err == nil {
			err = errors.New("/ is not a directory of root's that only root may write")
		}
		return -1, err
	}
	parts := strings.Split(strings.Trim(filepath.Clean(path), "/"), "/")
	at := ""
	for i, part := range parts {
		at += "/" + part
		open := func() (int, error) {
			return unix.Openat(fd, part, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		}
		next, err := open()
		if errors.Is(err, unix.ENOENT) && i > 0 {
			mode := uint32(0o755)
			if i == len(parts)-1 {
				mode = 0o700
			}
			if err = unix.Mkdirat(fd, part, mode); err == nil || errors.Is(err, unix.EEXIST) {
				next, err = open()
			}
		}
		unix.Close(fd)
		if err != nil {
			return -1, fmt.Errorf("%s: %w", at, err)
		}
		var st unix.Stat_t
		if err = unix.Fstat(next, &st); err != nil {
			unix.Close(next)
			return -1, fmt.Errorf("%s: %w", at, err)
		}
		if !rootOwnedDir(st) {
			unix.Close(next)
			return -1, fmt.Errorf("%s is not a directory of root's that only root may write", at)
		}
		fd = next
	}
	return fd, nil
}
