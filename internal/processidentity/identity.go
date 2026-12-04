package processidentity

import (
	"fmt"
	"strconv"
	"strings"
)

type Liveness int

const (
	LivenessUnknown Liveness = iota
	LivenessAlive
	LivenessAbsent
)

func LinuxIdentityFromStat(pid int, stat string) (string, error) {
	p, err := linuxProcessFromStat(pid, stat)
	return p.identity, err
}

func linuxProcessFromStat(pid int, stat string) (process, error) {
	malformed := fmt.Errorf("malformed /proc/%d/stat", pid)
	end := strings.LastIndexByte(stat, ')')
	if end < 0 {
		return process{}, malformed
	}
	fields := strings.Fields(stat[end+1:])
	if len(fields) <= 19 {
		return process{}, malformed
	}
	start := fields[19]
	ticks, err := strconv.ParseUint(start, 10, 64)
	if err != nil || ticks == 0 {
		return process{}, fmt.Errorf("/proc/%d/stat: invalid starttime %q", pid, start)
	}
	parent, _ := strconv.Atoi(fields[1])
	exited := fields[0] == "Z" || fields[0] == "X"
	return process{identity: fmt.Sprintf("proc:%d:starttime:%s", pid, start), parent: parent, start: ticks, exited: exited}, nil
}

const filetimeUnixEpoch = 116444736000000000

func WindowsIdentityFromFiletime(pid int, creation uint64) string {
	return fmt.Sprintf("pid:%d:start:%d", pid, (int64(creation)-filetimeUnixEpoch)*100)
}

type Lineage struct {
	AttemptID string
	Ancestors []string
}

const maxAncestors = 64

type process struct {
	identity string
	parent   int
	start    uint64
	exited   bool
}

func lineage(pid int, identity string, read func(int) (process, error), environ func(int) ([]byte, error)) Lineage {
	p, err := read(pid)
	if err != nil || p.exited || p.identity != identity {
		return Lineage{}
	}
	var l Lineage
	if environ != nil {
		body, err := environ(pid)
		if again, againErr := read(pid); err == nil && againErr == nil && again.identity == identity {
			l.AttemptID = attemptIDFromEnviron(body)
		}
	}
	l.Ancestors = ancestors(p, read)
	return l
}

func ancestors(p process, read func(int) (process, error)) []string {
	var out []string
	for len(out) < maxAncestors && p.parent > 0 {
		parent, err := read(p.parent)
		if err != nil || parent.exited || parent.start > p.start {
			break
		}
		out = append(out, parent.identity)
		p = parent
	}
	return out
}

func attemptIDFromEnviron(environ []byte) string {
	for _, kv := range strings.Split(string(environ), "\x00") {
		if value, ok := strings.CutPrefix(kv, "KAIRO_ATTEMPT_ID="); ok {
			return value
		}
	}
	return ""
}
