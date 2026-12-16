package store

import (
	"context"
	"errors"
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
	reason, owner, harness, model, effort := "because", "owner", "claude", "claude-opus-5-5", "max"
	for _, e := range []AuditEntry{
		{Principal: "claude-a", Kind: TokenAgent, OnBehalfOf: &owner, Method: "POST", Route: "/api/x", Path: "/api/x", Status: 200, Reason: &reason, Harness: &harness, Model: &model, Effort: &effort},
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
	if a, h := day[1], day[0]; a.Harness == nil || *a.Harness != "claude" || a.Model == nil || *a.Model != "claude-opus-5-5" || a.Effort == nil || *a.Effort != "max" || h.Harness != nil || h.Model != nil || h.Effort != nil {
		t.Fatalf("the harness, model and effort read back: agent %+v, person %+v", a, h)
	}
	mine, err := store.ListAudit(ctx, AuditFilter{Since: time.Now().Add(-72 * time.Hour), Principal: "owner"})
	if err != nil || len(mine) != 2 {
		t.Fatalf("the agents acting for owner over three days: %+v %v", mine, err)
	}
}

func TestATokensScopesAreCheckedSetAndDropped(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	bad := []string{"projects:"}
	if _, _, err := store.CreateAPITokenScoped(ctx, "x", RoleAdmin, "", "", &bad); err == nil {
		t.Fatal("a scope with no project")
	}
	node := []string{"cluster"}
	if _, _, err := store.CreateAPITokenScoped(ctx, "n", RoleNode, "n1", "", &node); err == nil {
		t.Fatal("a node token with scopes")
	}
	scopes := []string{"services:neo", "projects:neo", "projects:neo"}
	_, secret, err := store.CreateAPITokenScoped(ctx, "neo", RoleAdmin, "", "owner", &scopes)
	if err != nil {
		t.Fatal(err)
	}
	token, err := store.AuthenticateAPIToken(ctx, secret)
	if err != nil || token.Scopes == nil || len(*token.Scopes) != 2 || (*token.Scopes)[0] != "projects:neo" {
		t.Fatalf("scopes kept %+v %v", token.Scopes, err)
	}
	if token, err = store.SetAPITokenScopes(ctx, "neo", nil); err != nil || token.Scopes != nil {
		t.Fatalf("scopes dropped %+v %v", token.Scopes, err)
	}
	none := []string{}
	if token, err = store.SetAPITokenScopes(ctx, token.ID, &none); err != nil || token.Scopes == nil || len(*token.Scopes) != 0 {
		t.Fatalf("no scope at all %+v %v", token.Scopes, err)
	}
	if token, err = store.AuthenticateAPIToken(ctx, secret); err != nil || token.Scopes == nil || len(*token.Scopes) != 0 {
		t.Fatalf("no scope at all, authenticated %+v %v", token.Scopes, err)
	}
	if _, err := store.SetAPITokenScopes(ctx, "nobody", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("scopes of no token: %v", err)
	}
}
