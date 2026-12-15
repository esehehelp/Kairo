package main

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"

	"kairo/internal/processidentity"
)

func TestTheCallersRootIsTheFirstAgentAboveIt(t *testing.T) {
	chain := []processidentity.Process{
		{PID: 1, Name: "kairo.exe", Path: `C:\bin\kairo.exe`},
		{PID: 2, Name: "bash.exe", Path: `C:\Program Files\Git\usr\bin\bash.exe`},
		{PID: 3, Name: "agy.exe", Path: `C:\Users\me\AppData\Local\agy\agy.exe`},
		{PID: 4, Name: "WindowsTerminal.exe"},
		{PID: 5, Name: "explorer.exe"},
	}
	info := describeCaller(append([]processidentity.Process(nil), chain...))
	if info.PID != 1 || info.Root == nil || info.Root.PID != 3 || info.RootKind != "agent" || info.Root.Path == "" {
		t.Fatalf("root of a CLI run by agy: %+v", info)
	}
	if info.Chain[0].Path == "" || info.Chain[1].Path != "" {
		t.Fatalf("only the CLI's own path is kept in the chain: %+v", info.Chain)
	}
	person := describeCaller([]processidentity.Process{{PID: 1, Name: "kairo.exe"}, {PID: 2, Name: "pwsh.exe"}, {PID: 4, Name: "WindowsTerminal.exe"}, {PID: 5, Name: "explorer.exe"}})
	if person.Root == nil || person.Root.Name != "pwsh.exe" || person.RootKind != "terminal" || person.Host != "WindowsTerminal.exe" {
		t.Fatalf("root of a CLI run in a terminal: %+v", person)
	}
	editor := describeCaller([]processidentity.Process{{PID: 1, Name: "kairo.exe"}, {PID: 2, Name: "powershell.exe"}, {PID: 3, Name: "Antigravity.exe"}, {PID: 5, Name: "explorer.exe"}})
	if editor.Root == nil || editor.Root.Name != "powershell.exe" || editor.RootKind != "editor" || editor.Host != "Antigravity.exe" {
		t.Fatalf("root of a CLI run in an editor's terminal: %+v", editor)
	}
	node := describeCaller([]processidentity.Process{{PID: 1, Name: "kairo"}, {PID: 2, Name: "bash"}, {PID: 3, Name: "node", Agent: "claude"}, {PID: 4, Name: "tmux"}})
	if node.Root == nil || node.Root.PID != 3 || node.RootKind != "agent" {
		t.Fatalf("root of a CLI run by an agent on node: %+v", node)
	}
	clipped := describeCaller([]processidentity.Process{{PID: 1, Name: "kairo"}, {PID: 2, Name: "desktop-command", Path: "/usr/local/bin/desktop-commander"}, {PID: 3, Name: "systemd"}})
	if clipped.Root == nil || clipped.Root.PID != 2 || clipped.RootKind != "agent" {
		t.Fatalf("root whose comm is cut to 15 bytes: %+v", clipped)
	}
	updated := describeCaller([]processidentity.Process{{PID: 1, Name: "kairo.exe"}, {PID: 2, Name: "pwsh.exe"}, {PID: 3, Name: "agy.exe.1796951943112468100.old"}, {PID: 4, Name: "pwsh.exe"}, {PID: 5, Name: "WindowsTerminal.exe"}})
	if updated.Root == nil || updated.Root.PID != 3 || updated.RootKind != "agent" {
		t.Fatalf("root of a CLI run by an agent that updated itself while running: %+v", updated)
	}
	deleted := describeCaller([]processidentity.Process{{PID: 1, Name: "kairo"}, {PID: 2, Name: "bash"}, {PID: 3, Name: "x", Path: "/home/me/.local/bin/claude (deleted)"}, {PID: 4, Name: "systemd"}})
	if deleted.Root == nil || deleted.Root.PID != 3 || deleted.RootKind != "agent" {
		t.Fatalf("root whose binary was replaced while it runs: %+v", deleted)
	}
	cut := describeCaller([]processidentity.Process{{PID: 1, Name: "kairo.exe"}, {PID: 2, Name: "cmd.exe"}})
	if cut.Root == nil || cut.Root.PID != 2 || cut.RootKind != "cut" {
		t.Fatalf("root of a chain cut short: %+v", cut)
	}
}

func TestACallersPathsKeepNoHomeAndItsRootPrintsNoControls(t *testing.T) {
	home := filepath.FromSlash("/home/me")
	if got := homeRelative(filepath.Join(home, ".local", "bin", "kairo"), home); got != "~/.local/bin/kairo" {
		t.Fatalf("a path under home: %q", got)
	}
	outside := filepath.FromSlash("/opt/tools/x")
	if got := homeRelative(outside, home); got != outside {
		t.Fatalf("a path outside home: %q", got)
	}
	raw := []byte(`{"pid":1,"root":{"pid":2,"name":"agy\u001b[2J.exe","identity":"x"},"root_kind":"agent","chain":[]}`)
	if got := callerRoot(raw); got != "agy[2J.exe 2" {
		t.Fatalf("root printed %q", got)
	}
	renamed := []byte(`{"pid":1,"root":{"pid":38304,"name":"agy.exe.1796951943112468100.old","identity":"x"},"root_kind":"agent","chain":[]}`)
	if got := callerRoot(renamed); got != "agy.exe 38304" {
		t.Fatalf("root renamed by its own update printed %q", got)
	}
}

func TestEveryRequestCarriesItsCaller(t *testing.T) {
	h := http.Header{}
	setKairoHeaders(h, "kairo_admin_x")
	body, err := base64.RawURLEncoding.DecodeString(h.Get(callerHeader))
	if err != nil {
		t.Fatal(err)
	}
	var info callerInfo
	if err := json.Unmarshal(body, &info); err != nil || info.PID == 0 || len(info.Chain) == 0 {
		t.Fatalf("caller sent: %s %v", body, err)
	}
}
