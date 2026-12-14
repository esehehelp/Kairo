package store

import (
	"context"
	"testing"
	"time"
)

func TestAnAgentTokenKnowsWhomItActsForAndTheAuditIsFiltered(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	_, agentSecret, err := store.CreateAPITokenFor(ctx, "claude-a", RoleAdmin, "", "owner")
	if err != nil {
		t.Fatal(err)
	}
	_, humanSecret, err := store.CreateAPIToken(ctx, "owner-cli", RoleAdmin, "")
	if err != nil {
		t.Fatal(err)
	}
	agent, err := store.AuthenticateAPIToken(ctx, agentSecret)
	if err != nil || agent.Kind != TokenAgent || agent.OnBehalfOf == nil || *agent.OnBehalfOf != "owner" {
		t.Fatalf("agent token %+v %v", agent, err)
	}
	human, err := store.AuthenticateAPIToken(ctx, humanSecret)
	if err != nil || human.Kind != TokenHuman || human.OnBehalfOf != nil {
		t.Fatalf("person's token %+v %v", human, err)
	}
	if _, _, err := store.CreateAPITokenFor(ctx, "n1-agent", RoleNode, "n1", "owner"); err == nil {
		t.Fatal("a node token acting for someone")
	}
	reason, owner := "because", "owner"
	for _, e := range []AuditEntry{
		{Principal: "claude-a", Kind: TokenAgent, OnBehalfOf: &owner, Method: "POST", Route: "/api/x", Path: "/api/x", Status: 200, Reason: &reason},
		{Principal: "owner-cli", Kind: TokenHuman, Method: "DELETE", Route: "/api/y", Path: "/api/y", Status: 204},
		{At: time.Now().Add(-48 * time.Hour).UTC().Format(time.RFC3339Nano), Principal: "claude-a", Kind: TokenAgent, OnBehalfOf: &owner, Method: "POST", Route: "/api/old", Path: "/api/old", Status: 200, Reason: &reason},
	} {
		if err := store.RecordAudit(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	day, err := store.ListAudit(ctx, AuditFilter{Since: time.Now().Add(-24 * time.Hour)})
	if err != nil || len(day) != 2 || day[0].Principal != "owner-cli" || day[1].Reason == nil || *day[1].Reason != "because" {
		t.Fatalf("the last day: %+v %v", day, err)
	}
	mine, err := store.ListAudit(ctx, AuditFilter{Since: time.Now().Add(-72 * time.Hour), Principal: "owner"})
	if err != nil || len(mine) != 2 {
		t.Fatalf("the agents acting for owner over three days: %+v %v", mine, err)
	}
}
