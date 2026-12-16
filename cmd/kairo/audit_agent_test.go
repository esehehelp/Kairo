package main

import (
	"testing"

	"kairo/internal/processidentity"
	"kairo/internal/store"
)

func TestAnAgentIsNamedFromKairosVariablesThenOnlyFromItsOwnHarnesss(t *testing.T) {
	env := map[string]string{
		"CLAUDE_CODE_SESSION_ID":      "6f1d2c3b-claude",
		"CLAUDE_EFFORT":               "max",
		"ANTIGRAVITY_CONVERSATION_ID": "conv-agy",
	}
	getenv := func(k string) string { return env[k] }
	if got := auditHeaders(getenv, "claude"); got["X-Kairo-Session"] != "6f1d2c3b-claude" || got["X-Kairo-Effort"] != "max" || got["X-Kairo-Model"] != "" || len(got) != 2 {
		t.Fatalf("under claude: %v", got)
	}
	if got := auditHeaders(getenv, "agy"); got["X-Kairo-Session"] != "conv-agy" || len(got) != 1 {
		t.Fatalf("under agy, with claude's variables inherited: %v", got)
	}
	if got := auditHeaders(getenv, "pi"); len(got) != 0 {
		t.Fatalf("under pi, which names nothing in its environment, with claude's and agy's inherited: %v", got)
	}
	env["KAIRO_SESSION"], env["KAIRO_EFFORT"], env["KAIRO_MODEL"], env["KAIRO_HARNESS"], env["KAIRO_REASON"] = "named", "high", "claude-opus-5-5", "claude", "why"
	if got := auditHeaders(getenv, "claude"); got["X-Kairo-Session"] != "named" || got["X-Kairo-Effort"] != "high" || got["X-Kairo-Model"] != "claude-opus-5-5" || got["X-Kairo-Harness"] != "claude" || got["X-Kairo-Reason"] != "why" {
		t.Fatalf("kairo's own variables before the harness's: %v", got)
	}
	for _, c := range []struct {
		info callerInfo
		want string
	}{
		{callerInfo{RootKind: "agent", Root: &processidentity.Process{Name: "claude.exe.old.1796849040906.26188"}}, "claude"},
		{callerInfo{RootKind: "agent", Root: &processidentity.Process{Name: "node", Path: "/usr/lib/node_modules/.bin/claude"}}, "claude"},
		{callerInfo{RootKind: "agent", Root: &processidentity.Process{Name: "python3", Agent: "aider"}}, "aider"},
		{callerInfo{RootKind: "terminal", Root: &processidentity.Process{Name: "pwsh.exe"}}, ""},
		{callerInfo{RootKind: "agent"}, ""},
	} {
		if got := c.info.harness(); got != c.want {
			t.Fatalf("the harness of %+v: %q, want %q", c.info.Root, got, c.want)
		}
	}
	var none *callerInfo
	if none.harness() != "" {
		t.Fatal("no caller, yet a harness")
	}
	harness, model, effort, session := "claude", "claude-opus-5-5", "max", "6f1d"
	if got := auditAgent(store.AuditEntry{Harness: &harness, Model: &model, Effort: &effort, Session: &session}); got != "claude claude-opus-5-5 max [6f1d]" {
		t.Fatalf("the agent shown: %q", got)
	}
	if got := auditAgent(store.AuditEntry{}); got != "-" {
		t.Fatalf("no agent shown: %q", got)
	}
	if got := auditAgent(store.AuditEntry{Harness: &harness, Effort: &effort}); got != "claude - max [-]" {
		t.Fatalf("an agent refused for its model and session, shown: %q", got)
	}
}
