package processidentity

import (
	"fmt"
	"strconv"
	"strings"
	"time"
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
	name := ""
	if open := strings.IndexByte(stat, '('); open >= 0 && open < end {
		name = stat[open+1 : end]
	}
	return process{identity: fmt.Sprintf("proc:%d:starttime:%s", pid, start), parent: parent, start: ticks, exited: exited, name: name}, nil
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
	name     string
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

type Process struct {
	PID      int    `json:"pid"`
	Name     string `json:"name,omitempty"`
	Path     string `json:"path,omitempty"`
	Started  string `json:"started,omitempty"`
	Identity string `json:"identity"`
	Agent    string `json:"agent,omitempty"`
}

const maxChain = 16

var interpreters = []string{"node", "bun", "deno", "python", "python3", "pythonw"}

var agentPackages = []struct{ marker, agent string }{
	{"@anthropic-ai/claude-code", "claude"},
	{"@google/gemini-cli", "gemini"},
	{"@openai/codex", "codex"},
	{"opencode-ai", "opencode"},
	{"pi-coding-agent", "pi"},
	{"/site-packages/aider/", "aider"},
	{" -m aider", "aider"},
}

func agentFromCommandLine(name, cmdline string) string {
	stem := strings.TrimSuffix(strings.ToLower(name), ".exe")
	known := false
	for _, i := range interpreters {
		known = known || stem == i
	}
	if !known {
		return ""
	}
	line := strings.ToLower(strings.ReplaceAll(cmdline, `\`, "/"))
	for _, p := range agentPackages {
		if strings.Contains(line, p.marker) {
			return p.agent
		}
	}
	return ""
}

func Chain(pid int) []Process {
	return chain(pid, readProcess, ExecutablePath, startedAt, CommandLine)
}

func chain(pid int, read func(int) (process, error), exe func(int) (string, error), started func(process) time.Time, cmdline func(int) (string, error)) []Process {
	var out []Process
	p, err := read(pid)
	for err == nil && !p.exited && len(out) < maxChain {
		path, _ := exe(pid)
		name := baseName(path)
		if p.name != "" {
			name = p.name
		}
		entry := Process{PID: pid, Name: name, Path: path, Identity: p.identity}
		if cmdline != nil {
			if line, cerr := cmdline(pid); cerr == nil {
				entry.Agent = agentFromCommandLine(name, line)
			}
		}
		if at := started(p); !at.IsZero() {
			entry.Started = at.UTC().Format(time.RFC3339Nano)
		}
		out = append(out, entry)
		if p.parent <= 0 || p.parent == pid {
			break
		}
		parent, perr := read(p.parent)
		if perr != nil || parent.exited || parent.start > p.start {
			break
		}
		pid, p = p.parent, parent
	}
	return out
}

func baseName(path string) string {
	if i := strings.LastIndexAny(path, `/\`); i >= 0 {
		return path[i+1:]
	}
	return path
}

func attemptIDFromEnviron(environ []byte) string {
	for _, kv := range strings.Split(string(environ), "\x00") {
		if value, ok := strings.CutPrefix(kv, "KAIRO_ATTEMPT_ID="); ok {
			return value
		}
	}
	return ""
}
