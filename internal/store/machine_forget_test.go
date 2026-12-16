package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
)

func TestADeadNodesDeclarationIsForgottenSoItsGPUCanBeDeclaredElsewhere(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store)
	addTestDisk(t, store, "node", "/")
	ctx := context.Background()
	volatile := machine.Store{ID: "node-v", Class: machine.StoreVolatile, Root: "/var/kairo", Filesystem: "/", Executor: "executor"}
	if result := declareSelf(t, store, "node", machine.Declaration{GPUs: []string{"GPU-0"}, Stores: []machine.Store{volatile}}); !result.Applied {
		t.Fatalf("node declares itself: %+v", result)
	}
	insertPacked(t, store, "obj_on_node", "executor", "node-v", "/var/kairo", strings.Repeat("ab", 32))
	forget := func(req MachineForgetRequest) (MachineForgetResult, error) {
		req.Node = "node"
		return store.ForgetMachine(ctx, req, "operator-test")
	}
	seen := func(ago time.Duration) {
		t.Helper()
		if _, err := store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE node_id='node'`, time.Now().UTC().Add(-ago).Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
	}
	countOf := func(query string) int {
		t.Helper()
		var n int
		if err := store.db.QueryRowContext(ctx, query).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for _, c := range []struct {
		req  MachineForgetRequest
		want string
	}{
		{MachineForgetRequest{}, "name the GPUs or stores"},
		{MachineForgetRequest{All: true, GPUs: []string{"GPU-0"}}, "name no GPU or store with it"},
		{MachineForgetRequest{GPUs: []string{"GPU-9"}}, "declares no GPU GPU-9"},
	} {
		seen(time.Hour)
		if _, err := store.testExec(`UPDATE nodes SET enabled=FALSE WHERE id='node'`); err != nil {
			t.Fatal(err)
		}
		if _, err := forget(c.req); !errors.Is(err, ErrMachineForgetRefused) || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("forget %+v: %v", c.req, err)
		}
		if _, err := store.testExec(`UPDATE nodes SET enabled=TRUE WHERE id='node'`); err != nil {
			t.Fatal(err)
		}
	}
	seen(10 * time.Second)
	if _, err := forget(MachineForgetRequest{All: true}); !errors.Is(err, ErrMachineForgetRefused) || !strings.Contains(err.Error(), "polled") {
		t.Fatalf("forget a live node: %v", err)
	}
	seen(time.Hour)
	if _, err := forget(MachineForgetRequest{All: true}); !errors.Is(err, ErrMachineForgetRefused) || !strings.Contains(err.Error(), "neither disabled nor fenced") {
		t.Fatalf("forget an enabled node: %v", err)
	}
	if _, err := store.FenceNode(ctx, "node", "operator-test", "it died"); err != nil {
		t.Fatal(err)
	}
	if got, err := forget(MachineForgetRequest{GPUs: []string{"GPU-0"}}); err != nil || got.Forgotten || len(got.GPUs) != 1 {
		t.Fatalf("a dry run on a fenced node: %+v %v", got, err)
	}
	leaseGPU0(t, store)
	seen(time.Hour)
	if _, err := store.testExec(`UPDATE nodes SET enabled=FALSE WHERE id='node'`); err != nil {
		t.Fatal(err)
	}
	if _, err := forget(MachineForgetRequest{GPUs: []string{"GPU-0"}, Confirm: true}); !errors.Is(err, ErrMachineConflict) || !strings.Contains(err.Error(), "GPU-0") {
		t.Fatalf("forget a leased GPU: %v", err)
	}
	if _, err := forget(MachineForgetRequest{Stores: []string{"node-v"}, Confirm: true}); !errors.Is(err, ErrMachineConflict) || !strings.Contains(err.Error(), "node-v (used by lease") {
		t.Fatalf("forget a store a live lease chose: %v", err)
	}
	if _, err := store.testExec(`UPDATE leases SET state='released',released_at='now'`); err != nil {
		t.Fatal(err)
	}
	const owned = `SELECT COUNT(*) FROM node_declarations WHERE node_id='node'`
	dry, err := forget(MachineForgetRequest{All: true})
	if err != nil {
		t.Fatal(err)
	}
	if dry.Forgotten || !dry.Central || strings.Join(dry.GPUs, ",") != "GPU-0" || strings.Join(dry.Stores, ",") != "node-v" || strings.Join(dry.DataLeft, ",") != "node-v" ||
		len(dry.Changes) != 1 || dry.Changes[0].From != "node" || dry.Changes[0].To != "" || len(dry.StoreChanges) != 1 {
		t.Fatalf("dry run %+v", dry)
	}
	if countOf(`SELECT COUNT(*) FROM machine_gpus WHERE node_id='node'`) != 1 || countOf(`SELECT COUNT(*) FROM machine_stores WHERE id='node-v'`) != 1 || countOf(owned) != 1 ||
		countOf(`SELECT COUNT(*) FROM coordination_events WHERE event_type='node_declaration_forgotten'`) != 0 {
		t.Fatal("a dry run changed something")
	}
	got, err := forget(MachineForgetRequest{All: true, Confirm: true})
	if err != nil || !got.Forgotten || !got.Central || strings.Join(got.DataLeft, ",") != "node-v" {
		t.Fatalf("forgotten %+v %v", got, err)
	}
	if countOf(`SELECT COUNT(*) FROM machine_gpus WHERE node_id='node'`) != 0 || countOf(`SELECT COUNT(*) FROM machine_stores WHERE id='node-v'`) != 0 || countOf(owned) != 0 ||
		countOf(`SELECT COUNT(*) FROM coordination_events WHERE event_type='node_declaration_forgotten' AND aggregate_id='node' AND payload_json::jsonb->>'actor'='operator-test'`) != 1 {
		t.Fatal("not forgotten")
	}
	if result := declareSelf(t, store, "other", machine.Declaration{GPUs: []string{"GPU-0"}}); !result.Applied || result.Problem != "" {
		t.Fatalf("the forgotten GPU declared on another node: %+v", result)
	}
	revived := declareSelf(t, store, "node", machine.Declaration{GPUs: []string{"GPU-0"}})
	if revived.Applied || !strings.Contains(revived.Problem, "GPU-0 is declared for node other") {
		t.Fatalf("the dead node, revived with its old declaration: %+v", revived)
	}
	machines, _ := declarationOf(t, store, "node")
	if len(machines.GPUs) != 1 || machines.GPUs[0].NodeID != "other" {
		t.Fatalf("GPUs %+v", machines.GPUs)
	}
}
