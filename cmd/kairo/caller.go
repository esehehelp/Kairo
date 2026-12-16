package main

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"kairo/internal/processidentity"
)

const callerHeader = "X-Kairo-Caller"

var (
	agentRoots   = []string{"claude", "agy", "codex", "pi", "gemini", "aider", "opencode", "goose", "cursor-agent", "desktop-commander", "supergateway"}
	editorHosts  = []string{"code", "cursor", "antigravity", "windsurf", "zed", "idea64", "pycharm64", "goland64"}
	terminalHost = []string{"windowsterminal", "openconsole", "conhost", "wezterm-gui", "alacritty", "kitty", "tmux", "screen", "gnome-terminal-server", "konsole", "xterm", "mintty"}
	sessionRoots = []string{"explorer", "svchost", "services", "wininit", "winlogon", "sihost", "userinit", "smss", "init", "systemd", "sshd", "sshd-session", "sshd-auth", "login", "launchd"}
)

type callerInfo struct {
	PID      int                       `json:"pid"`
	Root     *processidentity.Process  `json:"root,omitempty"`
	RootKind string                    `json:"root_kind,omitempty"`
	Host     string                    `json:"host,omitempty"`
	Chain    []processidentity.Process `json:"chain"`
}

func processStem(name string) string {
	stem := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(name)), " (deleted)")
	if i := strings.Index(stem, ".exe"); i > 0 {
		stem = stem[:i]
	}
	return stem
}

func describeCaller(chain []processidentity.Process) callerInfo {
	info := callerInfo{Chain: chain}
	if len(chain) == 0 {
		return info
	}
	info.PID = chain[0].PID
	pick := func(i int, kind string) {
		root := chain[i]
		info.Root, info.RootKind = &root, kind
	}
	for i := 1; i < len(chain) && info.Root == nil; i++ {
		stems := []string{processStem(chain[i].Name), processStem(filepath.Base(filepath.FromSlash(chain[i].Path)))}
		in := func(list []string) bool {
			return slices.ContainsFunc(stems, func(s string) bool { return s != "" && s != "." && slices.Contains(list, s) })
		}
		switch {
		case chain[i].Agent != "" || in(agentRoots):
			pick(i, "agent")
		case in(editorHosts), in(terminalHost):
			kind := "terminal"
			if in(editorHosts) {
				kind = "editor"
			}
			info.Host = chain[i].Name
			pick(max(1, i-1), kind)
		case in(sessionRoots):
			pick(max(1, i-1), "session")
		}
	}
	if info.Root == nil && len(chain) > 1 {
		pick(len(chain)-1, "cut")
	}
	home, _ := os.UserHomeDir()
	for i := range info.Chain {
		if i != 0 {
			info.Chain[i].Path = ""
		} else {
			info.Chain[i].Path = homeRelative(info.Chain[i].Path, home)
		}
	}
	if info.Root != nil {
		info.Root.Path = homeRelative(info.Root.Path, home)
	}
	return info
}

func homeRelative(path, home string) string {
	if home == "" || path == "" {
		return path
	}
	if rel, err := filepath.Rel(home, path); err == nil && !strings.HasPrefix(rel, "..") && !filepath.IsAbs(rel) {
		return filepath.ToSlash(filepath.Join("~", rel))
	}
	return path
}

var callerDescribed = sync.OnceValue(func() *callerInfo {
	chain := processidentity.Chain(os.Getpid())
	if len(chain) == 0 {
		return nil
	}
	info := describeCaller(chain)
	return &info
})

var callerValue = sync.OnceValue(func() string {
	info := callerDescribed()
	if info == nil {
		return ""
	}
	body, err := json.Marshal(info)
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(body)
})

func (c *callerInfo) harness() string {
	if c == nil || c.RootKind != "agent" || c.Root == nil {
		return ""
	}
	if c.Root.Agent != "" {
		return c.Root.Agent
	}
	for _, stem := range []string{processStem(c.Root.Name), processStem(filepath.Base(filepath.FromSlash(c.Root.Path)))} {
		if slices.Contains(agentRoots, stem) {
			return stem
		}
	}
	return processStem(c.Root.Name)
}

var harnessEnv = map[string]map[string][]string{
	"claude": {"X-Kairo-Session": {"CLAUDE_CODE_SESSION_ID"}, "X-Kairo-Effort": {"CLAUDE_EFFORT"}},
	"agy":    {"X-Kairo-Session": {"ANTIGRAVITY_CONVERSATION_ID"}},
}

func auditHeaders(getenv func(string) string, harness string) map[string]string {
	out := map[string]string{}
	for header, env := range map[string]string{"X-Kairo-Reason": "KAIRO_REASON", "X-Kairo-Session": "KAIRO_SESSION", "X-Kairo-Harness": "KAIRO_HARNESS", "X-Kairo-Model": "KAIRO_MODEL", "X-Kairo-Effort": "KAIRO_EFFORT"} {
		if v := strings.TrimSpace(getenv(env)); v != "" {
			out[header] = v
		}
	}
	for header, envs := range harnessEnv[harness] {
		if out[header] != "" {
			continue
		}
		for _, env := range envs {
			if v := strings.TrimSpace(getenv(env)); v != "" {
				out[header] = v
				break
			}
		}
	}
	return out
}
