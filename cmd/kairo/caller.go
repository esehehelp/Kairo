package main

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"sync"

	"kairo/internal/processidentity"
)

const callerHeader = "X-Kairo-Caller"

var (
	agentRoots   = []string{"claude", "agy", "antigravity", "codex", "pi", "gemini", "aider", "opencode", "goose", "cursor-agent", "desktop-commander", "supergateway"}
	sessionRoots = []string{"explorer", "svchost", "services", "wininit", "winlogon", "sihost", "userinit", "smss", "init", "systemd", "sshd", "login", "launchd"}
)

type callerInfo struct {
	PID      int                       `json:"pid"`
	Root     *processidentity.Process  `json:"root,omitempty"`
	RootKind string                    `json:"root_kind,omitempty"`
	Chain    []processidentity.Process `json:"chain"`
}

func processStem(name string) string {
	return strings.TrimSuffix(strings.ToLower(name), ".exe")
}

func describeCaller(chain []processidentity.Process) callerInfo {
	info := callerInfo{Chain: chain}
	if len(chain) == 0 {
		return info
	}
	info.PID = chain[0].PID
	for i := 1; i < len(chain); i++ {
		if slices.Contains(agentRoots, processStem(chain[i].Name)) {
			root := chain[i]
			info.Root, info.RootKind = &root, "agent"
			break
		}
	}
	if info.Root == nil {
		for i := len(chain) - 1; i >= 1; i-- {
			if chain[i].Name != "" && !slices.Contains(sessionRoots, processStem(chain[i].Name)) {
				root := chain[i]
				info.Root, info.RootKind = &root, "outermost"
				break
			}
		}
	}
	for i := range info.Chain {
		if i != 0 {
			info.Chain[i].Path = ""
		}
	}
	return info
}

var callerValue = sync.OnceValue(func() string {
	chain := processidentity.Chain(os.Getpid())
	if len(chain) == 0 {
		return ""
	}
	body, err := json.Marshal(describeCaller(chain))
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(body)
})
