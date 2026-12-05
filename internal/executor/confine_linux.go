package executor

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

func confineMounts(writable []string, tmp string) error {
	var system []string
	for _, p := range []string{"/dev/shm", "/proc"} {
		if fi, err := os.Stat(p); err == nil && fi.IsDir() {
			if mounted, known, err := isMountPoint(p); err == nil && known && mounted {
				system = append(system, p)
			} else {
				writable = append(writable, p)
			}
		}
	}
	for _, w := range writable {
		if err := unix.Mount(w, w, "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
			return fmt.Errorf("bind %s: %w", w, err)
		}
	}
	if tmp != "" {
		if fi, err := os.Stat("/tmp"); err == nil && fi.IsDir() {
			if err := unix.Mount(tmp, "/tmp", "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
				return fmt.Errorf("bind %s over /tmp: %w", tmp, err)
			}
			writable = append(writable, "/tmp")
		}
	}
	if err := readOnlyBut(append(writable, system...)); err != nil {
		return err
	}
	return nil
}

func readOnlyBut(keep []string) error {
	body, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	slave := false
	for _, line := range strings.Split(string(body), "\n") {
		fields := strings.Fields(line)
		sep := slices.Index(fields, "-")
		if len(fields) < 5 || sep < 0 || sep+1 >= len(fields) {
			continue
		}
		point, fstype := filepath.Clean(unescapeMountField(fields[4])), fields[sep+1]
		if slices.ContainsFunc(keep, func(k string) bool { return point == k || strings.HasPrefix(point, strings.TrimSuffix(k, "/")+"/") }) {
			continue
		}
		err := unix.MountSetattr(unix.AT_FDCWD, point, 0, &unix.MountAttr{Attr_set: unix.MOUNT_ATTR_RDONLY})
		switch {
		case err == nil, errors.Is(err, unix.ENOENT):
		case errors.Is(err, unix.EBUSY) && (fstype == "devpts" || isCharDevice(point)):
		case (errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES)) && detachableWhenRefused(point):
			if !slave {
				if serr := unix.Mount("", "/", "", unix.MS_REC|unix.MS_SLAVE, ""); serr != nil {
					return fmt.Errorf("make %s read-only: %w (and the mounts not made one way to take it away: %v)", point, err, serr)
				}
				slave = true
			}
			if uerr := unix.Unmount(point, unix.MNT_DETACH); uerr != nil && !errors.Is(uerr, unix.EINVAL) && !errors.Is(uerr, unix.ENOENT) {
				return fmt.Errorf("make %s read-only: %w (and not taken away: %v)", point, err, uerr)
			}
			fmt.Fprintf(os.Stderr, "kairo: %s (%s) could not be made read-only (%v): taken away from the attempt\n", point, fstype, err)
		default:
			return fmt.Errorf("make %s read-only: %w", point, err)
		}
	}
	return nil
}

func isCharDevice(p string) bool {
	fi, err := os.Stat(p)
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}
