package processidentity

import (
	"errors"
	"os"
	"testing"
	"time"
)

func TestTheChainOfThisProcessStartsWithItAndNamesIt(t *testing.T) {
	chain := Chain(os.Getpid())
	if len(chain) == 0 || chain[0].PID != os.Getpid() || chain[0].Name == "" || chain[0].Identity == "" {
		t.Fatalf("chain of this process: %+v", chain)
	}
	if _, err := time.Parse(time.RFC3339Nano, chain[0].Started); err != nil {
		t.Fatalf("start of this process %q: %v", chain[0].Started, err)
	}
}

func TestAChainStopsAtAParentStartedAfterItsChild(t *testing.T) {
	procs := map[int]process{
		10: {identity: "a", parent: 20, start: 300},
		20: {identity: "b", parent: 30, start: 200},
		30: {identity: "c", parent: 40, start: 100},
		40: {identity: "reused", parent: 1, start: 500},
	}
	read := func(pid int) (process, error) {
		if p, ok := procs[pid]; ok {
			return p, nil
		}
		return process{}, errors.New("gone")
	}
	exe := func(pid int) (string, error) {
		return map[int]string{10: `C:\\bin\\kairo.exe`, 20: "/usr/bin/bash", 30: `C:\\apps\\claude.exe`}[pid], nil
	}
	got := chain(10, read, exe, func(process) time.Time { return time.Time{} }, nil)
	if len(got) != 3 || got[0].Name != "kairo.exe" || got[1].Name != "bash" || got[2].Name != "claude.exe" {
		t.Fatalf("chain %+v: three processes, stopping before a parent younger than its child", got)
	}
}

func TestAnAgentRunByAnInterpreterIsNamedFromItsCommandLine(t *testing.T) {
	cases := []struct{ name, cmdline, want string }{
		{"node.exe", `"C:\Program Files\nodejs\node.exe" C:\Users\me\AppData\Roaming\npm\node_modules\@anthropic-ai\claude-code\cli.js`, "claude"},
		{"node", "node /usr/lib/node_modules/@google/gemini-cli/dist/index.js", "gemini"},
		{"node", "node server.js", ""},
		{"node", "node /srv/app/node_modules/mongoose/index.js", ""},
		{"python3", "python3 -m aider --model x", "aider"},
		{"bash", "bash -c @anthropic-ai/claude-code", ""},
	}
	for _, c := range cases {
		if got := agentFromCommandLine(c.name, c.cmdline); got != c.want {
			t.Fatalf("%s %q: %q, want %q", c.name, c.cmdline, got, c.want)
		}
	}
}

func TestTheCommandLineOfThisProcessIsRead(t *testing.T) {
	line, err := CommandLine(os.Getpid())
	if err != nil || line == "" {
		t.Fatalf("command line of this process: %q %v", line, err)
	}
}
