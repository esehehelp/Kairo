package processidentity

import (
	"strings"
	"sync/atomic"
)

var containerCgroup atomic.Pointer[string]

func init() { SetContainerNames("", "kairo-") }

func SetContainerNames(project, prefix string) {
	name := "lxc.payload."
	if project != "" && project != "default" {
		name += project + "_"
	}
	name += prefix
	containerCgroup.Store(&name)
}

func ContainerCgroupGlob() string { return *containerCgroup.Load() + "*" }

func attemptIDFromCgroup(body []byte) string {
	prefix := *containerCgroup.Load() + "att-"
	for _, line := range strings.Split(string(body), "\n") {
		path, ok := strings.CutPrefix(strings.TrimSpace(line), "0::/")
		if !ok {
			continue
		}
		first, _, _ := strings.Cut(path, "/")
		if rest, ok := strings.CutPrefix(first, prefix); ok && rest != "" && !strings.ContainsAny(rest, "-_") {
			return "att_" + rest
		}
	}
	return ""
}

func attemptFromCgroup(pid int, identity string, read func(int) (process, error), cgroup func(int) ([]byte, error)) string {
	body, err := cgroup(pid)
	if err != nil {
		return ""
	}
	if again, err := read(pid); err != nil || again.exited || again.identity != identity {
		return ""
	}
	return attemptIDFromCgroup(body)
}
