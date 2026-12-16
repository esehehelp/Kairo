package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestOnlyTheDisabledExecutorsAttemptIsLostAndItsAbsenceIsTakenWhileItStaysDisabled(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	for _, n := range []string{"n", "m"} {
		if err := d.store.UpsertNode(ctx, store.Node{ID: n, Name: n, OS: "windows", Architecture: "amd64", Enabled: true}); err != nil {
			t.Fatal(err)
		}
		if err := d.store.UpsertProvider(ctx, n+"-fs", n, "filesystem", nil); err != nil {
			t.Fatal(err)
		}
		if err := d.store.UpsertResourceInstance(ctx, store.ResourceInstance{ID: n + "-disk", NodeID: n, ProviderID: n + "-fs", Kind: "disk", StableIdentity: "D:", Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
			t.Fatal(err)
		}
	}
	executors := map[string]string{"on": "n", "off": "n", "elsewhere": "m"}
	for id, node := range executors {
		if err := d.store.UpsertExecutor(ctx, store.Executor{ID: id, NodeID: node, Kind: "windows", Attributes: json.RawMessage(`{"role":"` + id + `"}`), Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	spec := machine.Spec{Nodes: []machine.Node{{ID: "n"}, {ID: "m"}}, Stores: []machine.Store{
		{ID: "n-scratch", Class: machine.StoreVolatile, Node: "n", Root: "D:/kairo", Filesystem: "D:"},
		{ID: "m-scratch", Class: machine.StoreVolatile, Node: "m", Root: "D:/kairo", Filesystem: "D:"},
	}}
	if _, err := d.store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	attempts := map[string]string{}
	for id := range executors {
		if _, _, err := d.store.SubmitExecution(ctx, store.ExecutionSpec{ClientRequestID: "run-" + id, Scope: store.ScopePath{Project: "p"}, Argv: []string{"run"}, CWD: ".",
			ExecutorSelector: json.RawMessage(`{"labels":{"role":"` + id + `"}}`)}); err != nil {
			t.Fatal(err)
		}
		reservation, err := d.store.ReserveNext(ctx, id)
		if err != nil || reservation == nil {
			t.Fatalf("reserve on %s: %+v %v", id, reservation, err)
		}
		if err = d.store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
			t.Fatal(err)
		}
		launch, err := d.store.AuthorizeLaunch(ctx, reservation)
		if err != nil {
			t.Fatal(err)
		}
		if err = d.store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 4242, "pid-"+id); err != nil {
			t.Fatal(err)
		}
		attempts[id] = launch.Attempt.ID
	}
	token := d.token(t, "n", store.RoleNode, "n")
	body := map[string]any{"node": store.Node{ID: "n", Name: "n", OS: "windows", Architecture: "amd64"}, "executors": []store.Executor{
		{ID: "on", Kind: "windows", Attributes: json.RawMessage(`{"role":"on"}`), Enabled: true},
		{ID: "off", Kind: "windows", Attributes: json.RawMessage(`{"role":"off"}`), Enabled: false},
	}, "adopt": []store.AdoptedAttempt{{AttemptID: attempts["on"], ExecutorID: "on", PID: 4242, ProcessIdentity: "pid-on"}}}
	if status, response := d.call(t, http.MethodPost, "/api/agent/register", token, body); status != http.StatusOK {
		t.Fatalf("register: %d %s", status, response)
	}
	db, err := sql.Open("pgx", d.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for id, want := range map[string][2]string{"on": {"running", "active"}, "off": {"lost", "stale"}, "elsewhere": {"running", "active"}} {
		var attempt, lease string
		if err := db.QueryRow(`SELECT a.state,l.state FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, attempts[id]).Scan(&attempt, &lease); err != nil {
			t.Fatal(err)
		}
		if attempt != want[0] || lease != want[1] {
			t.Fatalf("executor %s's attempt: %s, lease %s; want %s, %s", id, attempt, lease, want[0], want[1])
		}
	}
	if status, response := d.call(t, http.MethodPost, "/api/agent/attempts-absent", token, map[string]any{"executor_id": "off", "absent": []store.AbsentAttempt{{AttemptID: attempts["off"], ExecutorID: "off"}}}); status != http.StatusOK {
		t.Fatalf("absence told while its executor stays disabled: %d %s", status, response)
	}
	var absent bool
	if err := db.QueryRow(`SELECT process_absent_at IS NOT NULL FROM attempts WHERE id=$1`, attempts["off"]).Scan(&absent); err != nil || !absent {
		t.Fatalf("absence not taken while its executor stays disabled: %v %v", absent, err)
	}
}
