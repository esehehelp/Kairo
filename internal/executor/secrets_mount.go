package executor

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

type mountEntry struct {
	point, fstype string
	options       []string
}

func (m mountEntry) has(option string) bool { return slices.Contains(m.options, option) }

func unescapeMount(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if n, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(n))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func parseMountinfo(info string) []mountEntry {
	var out []mountEntry
	for _, line := range strings.Split(info, "\n") {
		fields := strings.Fields(line)
		sep := slices.Index(fields, "-")
		if len(fields) < 6 || sep < 6 || len(fields) < sep+4 {
			continue
		}
		m := mountEntry{point: unescapeMount(fields[4]), fstype: fields[sep+1]}
		m.options = append(strings.Split(fields[5], ","), strings.Split(fields[sep+3], ",")...)
		out = append(out, m)
	}
	return out
}

func mountAt(mounts []mountEntry, point string) (mountEntry, bool) {
	var found mountEntry
	ok := false
	for _, m := range mounts {
		if m.point == point {
			found, ok = m, true
		}
	}
	return found, ok
}

func swapActive(swaps string) bool {
	lines := 0
	for _, line := range strings.Split(strings.TrimSpace(swaps), "\n") {
		if strings.TrimSpace(line) != "" {
			lines++
		}
	}
	return lines > 1
}

func swapMayBeOn(swaps []byte, err error) bool {
	return err != nil || swapActive(string(swaps))
}

func secretsInUse(root string) (bool, error) {
	executors, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, x := range executors {
		attempts, err := os.ReadDir(filepath.Join(root, x.Name()))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
		if len(attempts) > 0 {
			return true, nil
		}
	}
	return false, nil
}

type secretsMountPlan struct {
	mount bool
	warn  string
}

func planSecretsMount(mounts []mountEntry, root string, swapOn, inUse, mayMount, noswap bool) secretsMountPlan {
	m, own := mountAt(mounts, root)
	switch {
	case own && m.fstype == "tmpfs" && m.has("noswap"), !swapOn:
		return secretsMountPlan{}
	case own:
		return secretsMountPlan{warn: "something other than a tmpfs without swap is mounted for them; it is left as it is"}
	case !mayMount:
		return secretsMountPlan{warn: "they are on a tmpfs that may be swapped out, and this agent cannot mount one without swap (it is not root in the host's mount namespace)"}
	case !noswap:
		return secretsMountPlan{warn: "they are on a tmpfs that may be swapped out: this kernel mounts none without swap (noswap needs Linux 6.4)"}
	case inUse:
		return secretsMountPlan{warn: "they are on a tmpfs that may be swapped out; one without swap is mounted for them once no attempt holds secrets there"}
	}
	return secretsMountPlan{mount: true}
}

func kernelHasNoswap(release string) bool {
	parts := strings.SplitN(release, ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	digits := strings.IndexFunc(parts[1], func(r rune) bool { return r < '0' || r > '9' })
	if digits < 0 {
		digits = len(parts[1])
	}
	minor, err := strconv.Atoi(parts[1][:digits])
	if err != nil {
		return false
	}
	return major > 6 || major == 6 && minor >= 4
}
