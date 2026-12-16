package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"slices"
	"testing"

	"kairo/internal/store"
)

func TestAnExecutorDisabledInItsAgentsConfigHasItsAttemptsLostAndNotTakenBackOnceEnabled(t *testing.T) {
	d := newTestDaemon(t, false)
	token := declareStoreNode(t, d)
	ctx := context.Background()
	if _, _, err := d.store.SubmitExecution(ctx, store.ExecutionSpec{ClientRequestID: "launch", Scope: store.ScopePath{Project: "p"}, Argv: []string{"run"}, CWD: "."}); err != nil {
		t.Fatal(err)
	}
	reservation, err := d.store.ReserveNext(ctx, "e")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = d.store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := d.store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 4242, "pid-4242"); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", d.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	states := func() (string, string) {
		t.Helper()
		var attempt, lease string
		if err := db.QueryRow(`SELECT a.state,l.state FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, launch.Attempt.ID).Scan(&attempt, &lease); err != nil {
			t.Fatal(err)
		}
		return attempt, lease
	}
	adopt := []store.AdoptedAttempt{{AttemptID: launch.Attempt.ID, ExecutorID: "e", PID: 4242, ProcessIdentity: "pid-4242"}}
	register := func(enabled bool) (adopted, lost []string) {
		t.Helper()
		body := map[string]any{"node": store.Node{ID: "n", Name: "n", OS: "windows", Architecture: "amd64"},
			"executors": []store.Executor{{ID: "e", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: enabled}}, "adopt": adopt}
		status, response := d.call(t, http.MethodPost, "/api/agent/register", token, body)
		if status != http.StatusOK {
			t.Fatalf("register: %d %s", status, response)
		}
		var answer struct {
			Adopted      []string `json:"adopted"`
			NodeAttempts []string `json:"node_attempts"`
		}
		if err := json.Unmarshal(response, &answer); err != nil {
			t.Fatal(err)
		}
		return answer.Adopted, answer.NodeAttempts
	}
	if attempt, lease := states(); attempt != "running" || lease != "active" {
		t.Fatalf("before: attempt %s, lease %s", attempt, lease)
	}
	if _, lost := register(false); !slices.Contains(lost, launch.Attempt.ID) {
		t.Fatalf("lost attempts of the node %v, want the disabled executor's %s", lost, launch.Attempt.ID)
	}
	if attempt, lease := states(); attempt != "lost" || lease != "stale" {
		t.Fatalf("an attempt of an executor disabled in its agent's config: attempt %s, lease %s", attempt, lease)
	}
	if adopted, _ := register(true); len(adopted) != 0 {
		t.Fatalf("taken back once its executor is enabled again: %v", adopted)
	}
	if attempt, _ := states(); attempt != "lost" {
		t.Fatalf("attempt %s once its executor is enabled again", attempt)
	}
	if n, err := d.store.ConfirmAttemptsAbsent(ctx, "e", []store.AbsentAttempt{{AttemptID: launch.Attempt.ID, ExecutorID: "e"}}); err != nil || n != 1 {
		t.Fatalf("the agent's report of its absence, once stopped: %d %v", n, err)
	}
}
