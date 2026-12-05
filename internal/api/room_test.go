package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

func TestAnAgentsAskForRoomPlansNothingWhenTheDaemonMakesRoomItself(t *testing.T) {
	for _, central := range []bool{true, false} {
		d := newTestDaemon(t, false)
		d.server.Config.Handler = (&Server{Store: d.store, CentralRoom: central, LogDirectory: d.logs, SourceDirectory: t.TempDir()}).Handler()
		ctx := context.Background()
		if err := d.store.UpsertNode(ctx, store.Node{ID: "n", Name: "n", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
			t.Fatal(err)
		}
		if err := d.store.UpsertExecutor(ctx, store.Executor{ID: "x", NodeID: "n", Kind: "local", Attributes: json.RawMessage(`{"site":"n"}`), Enabled: true}); err != nil {
			t.Fatal(err)
		}
		if err := d.store.UpsertProvider(ctx, "n-host", "n", "host", nil); err != nil {
			t.Fatal(err)
		}
		ram := store.ResourceInstance{ID: "n-ram", NodeID: "n", ProviderID: "n-host", Kind: "ram", StableIdentity: "physical-memory", Binding: json.RawMessage(`{}`)}
		total, free := int64(16<<30), int64(15<<30)
		at := time.Now().UTC()
		observe := func() {
			t.Helper()
			o := store.Observation{ResourceID: "n-ram", ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Hour).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}
			if err := d.store.ApplyObservationBatch(ctx, "n-host", []store.ResourceInstance{ram}, []store.Observation{o}, nil); err != nil {
				t.Fatal(err)
			}
		}
		observe()
		spec := func(name string, persistent bool, gib int64) store.ExecutionSpec {
			return store.ExecutionSpec{ClientRequestID: name, Scope: store.ScopePath{Project: "p", Queue: "q", Task: name}, Argv: []string{"run"}, CWD: ".",
				ExecutorSelector: json.RawMessage(`{"labels":{"site":"n"}}`), Persistent: persistent, Capacity: store.CapacityRequest{RAMBytes: gib << 30, Strength: "admitted"}}
		}
		if _, _, err := d.store.SubmitExecution(ctx, spec("serve", true, 8)); err != nil {
			t.Fatal(err)
		}
		reservation, err := d.store.ReserveNext(ctx, "x")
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
		if err = d.store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
			t.Fatal(err)
		}
		used := int64(8 << 30)
		if err = d.store.RecordAttemptUsage(ctx, launch.Attempt.ID, store.AttemptUsage{RAMBytes: &used}); err != nil {
			t.Fatal(err)
		}
		free = 2 << 30
		observe()
		if _, _, err = d.store.SubmitExecution(ctx, spec("waiter", false, 8)); err != nil {
			t.Fatal(err)
		}
		status, body := d.call(t, http.MethodPost, "/api/agent/ensure-preemption", d.token(t, "agent", store.RoleNode, "n"), map[string]any{"executor_id": "x"})
		if status != http.StatusOK {
			t.Fatalf("central=%v ask: %d %s", central, status, body)
		}
		asked := strings.Contains(string(body), launch.Attempt.ID)
		if asked == central {
			t.Fatalf("central=%v answer %s", central, body)
		}
		terminations, err := d.store.ListQuarantineTerminations(ctx, "x")
		if err != nil || (len(terminations) != 0) == central {
			t.Fatalf("central=%v terminations %+v %v", central, terminations, err)
		}
	}
}
