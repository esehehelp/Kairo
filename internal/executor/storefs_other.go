//go:build !windows

package executor

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"kairo/internal/thinpool"
)

const markerOpenFlags = syscall.O_NONBLOCK

func isLink(fi os.FileInfo) bool { return fi.Mode()&os.ModeSymlink != 0 }

func openTreeEntry(r *os.Root, name string, flags int) (*os.File, error) {
	return r.OpenFile(name, flags, 0)
}

func deviceOf(fi os.FileInfo) uint64 {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return uint64(st.Dev)
	}
	return 0
}

func onFilesystem(root, filesystem string) (bool, error) {
	a, err := os.Stat(root)
	if err != nil {
		return false, err
	}
	b, err := os.Stat(filesystem)
	if err != nil {
		return false, err
	}
	if mounted, known, err := isMountPoint(filesystem); err != nil {
		return false, err
	} else if known && !mounted {
		return false, fmt.Errorf("%s is not a mount point", filesystem)
	}
	return deviceOf(a) == deviceOf(b), nil
}

func isMountPoint(p string) (mounted, known bool, err error) {
	if _, err := os.Stat("/proc/self/mountinfo"); errors.Is(err, fs.ErrNotExist) {
		return false, false, nil
	}
	p = filepath.Clean(p)
	points, err := mountsUnder(p)
	if err != nil {
		return false, true, err
	}
	for _, m := range points {
		if m == p {
			return true, true, nil
		}
	}
	return false, true, nil
}

func checkResolvesTo(root string) error {
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		return err
	}
	if resolved != root {
		return fmt.Errorf("%w: root %s resolves to %s", errScratchLink, root, resolved)
	}
	return nil
}

func checkFilesystemType(string) error { return nil }

func stableFileIDs(string) bool { return true }

func diskUsage(dir string) (int64, int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, 0, err
	}
	return int64(uint64(st.Blocks) * uint64(st.Bsize)), thinpool.Cap(context.Background(), dir, int64(uint64(st.Bavail)*uint64(st.Bsize))), nil
}

func mountsUnder(dir string) ([]string, error) {
	f, err := os.Open("/proc/self/mountinfo")
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return parseMountsUnder(bufio.NewScanner(f), filepath.Clean(dir))
}

func parseMountsUnder(lines *bufio.Scanner, dir string) ([]string, error) {
	lines.Buffer(make([]byte, 64*1024), 1024*1024)
	var out []string
	for lines.Scan() {
		fields := strings.Fields(lines.Text())
		if len(fields) < 5 {
			continue
		}
		point := filepath.Clean(unescapeMountField(fields[4]))
		if point == dir || strings.HasPrefix(point, dir+"/") {
			out = append(out, point)
		}
	}
	return out, lines.Err()
}

func placeOf(p string) (string, error) {
	f, err := os.Open("/proc/self/mountinfo")
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	defer f.Close()
	return parsePlace(bufio.NewScanner(f), p)
}

func parsePlace(lines *bufio.Scanner, p string) (string, error) {
	lines.Buffer(make([]byte, 64*1024), 1024*1024)
	best, place := -1, ""
	for lines.Scan() {
		fields := strings.Fields(lines.Text())
		if len(fields) < 5 {
			continue
		}
		point := filepath.Clean(unescapeMountField(fields[4]))
		var rest string
		switch {
		case point == "/":
			rest = p
		case p == point:
			rest = "/"
		case strings.HasPrefix(p, point+"/"):
			rest = p[len(point):]
		default:
			continue
		}
		if len(point) >= best {
			best = len(point)
			place = fields[2] + ":" + path.Join(unescapeMountField(fields[3]), rest)
		}
	}
	return place, lines.Err()
}

func unescapeMountField(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+4 <= len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func syncRenamed(dir *os.Root, _ ...string) error {
	f, err := dir.Open(".")
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
