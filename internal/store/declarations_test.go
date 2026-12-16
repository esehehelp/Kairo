package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"kairo/internal/machine"
)

func declareSelf(t *testing.T, store *Store, nodeID string, d machine.Declaration) DeclareResult {
	t.Helper()
	result, err := store.DeclareNode(context.Background(), nodeID, &d, machine.DeclarationHash([]byte(machine.FormatDeclaration(d))), "", false)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func declarationOf(t *testing.T, store *Store, nodeID string) (Machines, NodeDeclaration) {
	t.Helper()
	machines, err := store.ListMachines(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range machines.Declarations {
		if d.NodeID == nodeID {
			return machines, d
		}
	}
	return machines, NodeDeclaration{}
}

func storeIDs(stores []machine.Store) string {
	var ids []string
	for _, s := range stores {
		ids = append(ids, s.ID)
	}
	return strings.Join(ids, ",")
}

func addOtherNode(t *testing.T, store *Store, filesystems ...string) {
	t.Helper()
	if err := store.UpsertNode(context.Background(), Node{ID: "other", Name: "other", OS: "windows", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	for _, fs := range filesystems {
		addTestDisk(t, store, "other", fs)
	}
}

func leaseGPU0(t *testing.T, store *Store) {
	t.Helper()
	ctx := context.Background()
	if _, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec("holds-gpu-0")); err != nil {
		t.Fatal(err)
	}
	if reservation, err := store.ReserveNext(ctx, "executor"); err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
}

func TestANodesDeclarationLeavesWhatOtherNodesHoldAlone(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store, "E:", "F:")
	ctx := context.Background()
	keep := machine.Store{ID: "other-f", Class: machine.StoreVolatile, Node: "other", Root: "F:/v", Filesystem: "F:"}
	gone := machine.Store{ID: "other-e", Class: machine.StoreVolatile, Node: "other", Root: "E:/v", Filesystem: "E:"}
	declareTestStore(t, store, keep, gone)
	leaseGPU0(t, store)
	if _, err := store.ApplyMachines(ctx, machine.Spec{Stores: []machine.Store{keep}}, true); !errors.Is(err, ErrMachineConflict) || !strings.Contains(err.Error(), "GPU-0") {
		t.Fatalf("a file that has gone stale for node's GPU: %v", err)
	}
	result := declareSelf(t, store, "other", machine.Declaration{Stores: []machine.Store{{ID: "other-f", Class: machine.StoreVolatile, Root: "F:/v", Filesystem: "F:"}}})
	if !result.Applied || result.Problem != "" || len(result.Changes) != 0 || len(result.StoreChanges) != 1 || result.StoreChanges[0].Store != "other-e" || result.StoreChanges[0].To != nil {
		t.Fatalf("other let its E: store go: %+v", result)
	}
	machines, d := declarationOf(t, store, "other")
	if len(machines.GPUs) != 1 || machines.GPUs[0].UUID != "GPU-0" || machines.GPUs[0].NodeID != "node" || storeIDs(machines.Stores) != "other-f" {
		t.Fatalf("after other declared itself: %+v %+v", machines.GPUs, machines.Stores)
	}
	if d.Problem != "" || d.AppliedHash == "" || d.AppliedHash != d.DeclarationHash || d.Declaration == nil {
		t.Fatalf("other's declaration: %+v", d)
	}
	if outcomes, err := store.ApplyPendingDeclarations(ctx); err != nil || len(outcomes) != 0 {
		t.Fatalf("pending after an applied declaration: %+v %v", outcomes, err)
	}
}

func TestALeasedGPULeavesOnceItsWorkHasEndedAndTakesNoNewWorkMeanwhile(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	leaseGPU0(t, store)
	result := declareSelf(t, store, "node", machine.Declaration{Host: &machine.Host{ID: "box", MaxSlowdown: 0.1}})
	if result.Applied || !strings.Contains(result.Problem, "waiting for the work on GPU-0 (leased)") || len(result.HostChanges) != 1 || len(result.Changes) != 0 {
		t.Fatalf("let a leased GPU go: %+v", result)
	}
	machines, d := declarationOf(t, store, "node")
	if len(machines.GPUs) != 1 || machines.GPUs[0].LeavingAt == "" || len(machines.Hosts) != 1 || d.Problem != result.Problem || d.AppliedHash == "" {
		t.Fatalf("leaving: %+v %+v %+v", machines.GPUs, machines.Hosts, d)
	}
	outcomes, err := store.ApplyPendingDeclarations(ctx)
	if err != nil || len(outcomes) != 1 || outcomes[0].Applied || outcomes[0].Changed {
		t.Fatalf("tried again while the GPU is leased: %+v %v", outcomes, err)
	}
	if _, err = store.testExec(`UPDATE leases SET state='released',released_at='now'`); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if _, _, err = store.SubmitExecution(ctx, schedulerExecutionSpec("after-leaving")); err != nil {
		t.Fatal(err)
	}
	if reservation, err := store.ReserveNext(ctx, "executor"); err != nil || reservation != nil {
		t.Fatalf("a leaving GPU leased again: %+v %v", reservation, err)
	}
	outcomes, err = store.ApplyPendingDeclarations(ctx)
	if err != nil || len(outcomes) != 1 || !outcomes[0].Applied || outcomes[0].NodeID != "node" {
		t.Fatalf("tried again once the work ended: %+v %v", outcomes, err)
	}
	machines, d = declarationOf(t, store, "node")
	if len(machines.GPUs) != 0 || d.Problem != "" || d.AppliedHash != d.DeclarationHash {
		t.Fatalf("applied: %+v %+v", machines.GPUs, d)
	}
	if outcomes, err = store.ApplyPendingDeclarations(ctx); err != nil || len(outcomes) != 0 {
		t.Fatalf("still pending: %+v %v", outcomes, err)
	}
}

func TestALeavingGPUDeclaredAgainStaysAndTakesWork(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	leaseGPU0(t, store)
	if result := declareSelf(t, store, "node", machine.Declaration{}); result.Applied {
		t.Fatalf("let a leased GPU go: %+v", result)
	}
	if result := declareSelf(t, store, "node", machine.Declaration{GPUs: []string{"GPU-0"}}); !result.Applied || result.Problem != "" {
		t.Fatalf("the GPU declared again: %+v", result)
	}
	if machines, _ := declarationOf(t, store, "node"); len(machines.GPUs) != 1 || machines.GPUs[0].LeavingAt != "" {
		t.Fatalf("still leaving once declared again: %+v", machines.GPUs)
	}
	if _, err := store.testExec(`UPDATE leases SET state='released',released_at='now'`); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if _, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec("after-staying")); err != nil {
		t.Fatal(err)
	}
	if reservation, err := store.ReserveNext(ctx, "executor"); err != nil || reservation == nil {
		t.Fatalf("the GPU declared again takes no work: %+v %v", reservation, err)
	}
}

func TestAStoreAReservedLaunchChoseIsNotTakenAway(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	scratch := machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Root: "D:/kairo", Filesystem: "D:"}
	other := machine.Store{ID: "d-other", Class: machine.StoreVolatile, Root: "D:/other", Filesystem: "D:"}
	if result := declareSelf(t, store, "node", machine.Declaration{GPUs: []string{"GPU-0"}, Stores: []machine.Store{scratch, other}}); !result.Applied {
		t.Fatalf("node declared its stores: %+v", result)
	}
	leaseGPU0(t, store)
	if _, err := store.testExec(`UPDATE leases SET store_id='d-scratch' WHERE state='reserved'`); err != nil {
		t.Fatal(err)
	}
	result := declareSelf(t, store, "node", machine.Declaration{GPUs: []string{"GPU-0"}, Stores: []machine.Store{other}})
	if result.Applied || !strings.Contains(result.Problem, "d-scratch (used by lease ") {
		t.Fatalf("the store a reserved launch chose let go: %+v", result)
	}
	if machines, _ := declarationOf(t, store, "node"); storeIDs(machines.Stores) != "d-other,d-scratch" {
		t.Fatalf("stores while a lease holds d-scratch: %s", storeIDs(machines.Stores))
	}
	if _, err := store.testExec(`UPDATE leases SET state='released',released_at='now'`); err != nil {
		t.Fatal(err)
	}
	outcomes, err := store.ApplyPendingDeclarations(ctx)
	if err != nil || len(outcomes) != 1 || !outcomes[0].Applied {
		t.Fatalf("tried again once the lease ended: %+v %v", outcomes, err)
	}
	if machines, _ := declarationOf(t, store, "node"); storeIDs(machines.Stores) != "d-other" {
		t.Fatalf("stores once the lease ended: %s", storeIDs(machines.Stores))
	}
}

func TestTheCentralDeclarationLeavesTheNodesThatDeclareThemselves(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store, "F:")
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	own := machine.Store{ID: "other-f", Class: machine.StoreVolatile, Node: "other", Root: "F:/v", Filesystem: "F:"}
	if result := declareSelf(t, store, "other", machine.Declaration{Stores: []machine.Store{own}}); !result.Applied || len(result.StoreChanges) != 1 {
		t.Fatalf("other declared its store: %+v", result)
	}
	nodeStore := machine.Store{ID: "node-d", Class: machine.StoreVolatile, Node: "node", Root: "D:/v", Filesystem: "D:"}
	result, err := store.ApplyMachines(ctx, storesSpec(nodeStore), false)
	if err != nil || len(result.SelfDeclared) != 1 || result.SelfDeclared[0] != "other" || len(result.StoreChanges) != 1 || result.StoreChanges[0].Store != "node-d" {
		t.Fatalf("a file without other's store: %+v %v", result, err)
	}
	machines, _ := declarationOf(t, store, "other")
	if storeIDs(machines.Stores) != "node-d,other-f" {
		t.Fatalf("stores: %s", storeIDs(machines.Stores))
	}
	if result, err = store.ApplyMachines(ctx, storesSpec(nodeStore, own), true); err != nil || len(result.SelfDeclared) != 0 {
		t.Fatalf("a file that agrees with other: %+v %v", result, err)
	}
	clash := nodeStore
	clash.ID = "other-f"
	if _, err = store.ApplyMachines(ctx, storesSpec(clash), true); err == nil || !strings.Contains(err.Error(), "declared twice") {
		t.Fatalf("a file reusing other's store id: %v", err)
	}
}

func TestAnUnreadableDeclarationKeepsTheLastOneRead(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store, "F:")
	ctx := context.Background()
	own := machine.Store{ID: "other-f", Class: machine.StoreVolatile, Root: "F:/v", Filesystem: "F:"}
	declareSelf(t, store, "other", machine.Declaration{Stores: []machine.Store{own}})
	_, before := declarationOf(t, store, "other")
	result, err := store.DeclareNode(ctx, "other", nil, "broken", "line 3: expected '='", false)
	if err != nil || result.ReadError == "" || result.Problem != "" || !result.Applied {
		t.Fatalf("a broken file: %+v %v", result, err)
	}
	machines, d := declarationOf(t, store, "other")
	if storeIDs(machines.Stores) != "other-f" || d.ReadError == "" || d.FileHash != "broken" || d.DeclarationHash != before.DeclarationHash {
		t.Fatalf("after a broken file: %s %+v", storeIDs(machines.Stores), d)
	}
	foreign := machine.Declaration{Stores: []machine.Store{{ID: "x", Class: machine.StoreVolatile, Node: "node", Root: "F:/x", Filesystem: "F:"}}}
	if result, err = store.DeclareNode(ctx, "other", &foreign, "foreign", "", false); err != nil || !strings.Contains(result.ReadError, "another node") {
		t.Fatalf("a declaration naming another node: %+v %v", result, err)
	}
	both := machine.Declaration{}
	if result, err = store.DeclareNode(ctx, "other", &both, "both", "line 1: broken", false); err != nil || result.ReadError == "" {
		t.Fatalf("a declaration sent with why it could not be read: %+v %v", result, err)
	}
	if machines, _ = declarationOf(t, store, "other"); storeIDs(machines.Stores) != "other-f" {
		t.Fatalf("a declaration sent with a read error was applied: %s", storeIDs(machines.Stores))
	}
	if _, err = store.DeclareNode(ctx, "ghost", &foreign, "h", "", false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an unknown node: %v", err)
	}
}

func TestANodeDoesNotTakeWhatAnotherNodeDeclares(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store)
	result := declareSelf(t, store, "other", machine.Declaration{GPUs: []string{"GPU-0"}})
	if result.Applied || !strings.Contains(result.Problem, "declared for node node") {
		t.Fatalf("took node's GPU: %+v", result)
	}
	machines, _ := declarationOf(t, store, "other")
	if len(machines.GPUs) != 1 || machines.GPUs[0].NodeID != "node" {
		t.Fatalf("GPUs: %+v", machines.GPUs)
	}
}

func TestADryRunDeclaresNothing(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store, "F:")
	d := machine.Declaration{Stores: []machine.Store{{ID: "other-f", Class: machine.StoreVolatile, Root: "F:/v", Filesystem: "F:"}}}
	result, err := store.DeclareNode(context.Background(), "other", &d, "h", "", true)
	if err != nil || !result.Applied || !result.DryRun || len(result.StoreChanges) != 1 {
		t.Fatalf("dry run: %+v %v", result, err)
	}
	machines, decl := declarationOf(t, store, "other")
	if len(machines.Stores) != 0 || decl.NodeID != "" || len(machines.Declarations) != 0 {
		t.Fatalf("a dry run kept something: %+v %+v", machines.Stores, machines.Declarations)
	}
}

func TestAnUnappliedDeclarationLeavesTheNodeToTheCentralDeclaration(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store, "F:")
	ctx := context.Background()
	gpu := []machine.Node{{ID: "node", GPUs: []string{"GPU-0"}}}
	if _, err := store.ApplyMachines(ctx, machine.Spec{Nodes: gpu, Hosts: []machine.Host{{ID: "pair", Nodes: []string{"node", "other"}}}}, false); err != nil {
		t.Fatal(err)
	}
	own := machine.Store{ID: "other-f", Class: machine.StoreVolatile, Root: "F:/v", Filesystem: "F:"}
	result := declareSelf(t, store, "other", machine.Declaration{Stores: []machine.Store{own}})
	if result.Applied || !strings.Contains(result.Problem, "several nodes") {
		t.Fatalf("declared itself out of a host of two nodes: %+v", result)
	}
	split, err := store.ApplyMachines(ctx, machine.Spec{Nodes: gpu, Hosts: []machine.Host{{ID: "pair", Nodes: []string{"node"}}}}, false)
	if err != nil || len(split.SelfDeclared) != 0 || len(split.HostChanges) != 1 {
		t.Fatalf("the central declaration splitting the host: %+v %v", split, err)
	}
	outcomes, err := store.ApplyPendingDeclarations(ctx)
	if err != nil || len(outcomes) != 1 || !outcomes[0].Applied {
		t.Fatalf("other's declaration once the host is split: %+v %v", outcomes, err)
	}
	after, err := store.ApplyMachines(ctx, machine.Spec{Nodes: gpu, Hosts: []machine.Host{{ID: "pair", Nodes: []string{"node"}}}}, false)
	if err != nil || len(after.SelfDeclared) != 1 || after.SelfDeclared[0] != "other" {
		t.Fatalf("the central declaration once other declares itself: %+v %v", after, err)
	}
	machines, _ := declarationOf(t, store, "other")
	if storeIDs(machines.Stores) != "other-f" {
		t.Fatalf("stores: %s", storeIDs(machines.Stores))
	}
}

func TestABrokenFirstFileLeavesTheNodeToTheCentralDeclaration(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store, "F:")
	ctx := context.Background()
	if _, err := store.DeclareNode(ctx, "other", nil, "broken", "line 1: broken", false); err != nil {
		t.Fatal(err)
	}
	central := machine.Store{ID: "other-f", Class: machine.StoreVolatile, Node: "other", Root: "F:/v", Filesystem: "F:"}
	result, err := store.ApplyMachines(ctx, storesSpec(central), false)
	if err != nil || len(result.SelfDeclared) != 0 || len(result.StoreChanges) != 1 {
		t.Fatalf("the central declaration of a node whose file was never read: %+v %v", result, err)
	}
	if outcomes, err := store.ApplyPendingDeclarations(ctx); err != nil || len(outcomes) != 0 {
		t.Fatalf("pending without a declaration read: %+v %v", outcomes, err)
	}
}

func TestADeclarationLeavesAnotherNodesClaimsAndDeviceState(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store)
	ctx := context.Background()
	if err := store.UpsertProvider(ctx, "other-gpu", "other", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-x-other", NodeID: "other", ProviderID: "other-gpu", Kind: "gpu", StableIdentity: "GPU-X", Binding: []byte(`{}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		`INSERT INTO external_claims(id,resource_id,claim_kind,evidence_json,first_observed_at,last_observed_at) VALUES('claim-x','gpu-x-other','unattributed_activity','{}','2026-12-16T00:00:00Z','2026-12-16T00:00:00Z')`,
		`INSERT INTO device_state(host_id,device_id) VALUES('elsewhere','GPU-gone')`,
		`INSERT INTO device_settings(host_id,device_id,owner_kind,owner_ref,settings_json,requested_by,requested_at) VALUES('elsewhere','GPU-gone','policy','policy','{}','test','2026-12-16T00:00:00Z')`,
	} {
		if _, err := store.testExec(statement); err != nil {
			t.Fatal(err)
		}
	}
	result := declareSelf(t, store, "node", machine.Declaration{GPUs: []string{"GPU-0", "GPU-X"}})
	if !result.Applied || len(result.Changes) != 1 || result.Changes[0].UUID != "GPU-X" {
		t.Fatalf("node declared GPU-X: %+v", result)
	}
	var open, state int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM external_claims WHERE id='claim-x' AND cleared_at IS NULL`).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM device_state WHERE host_id='elsewhere'`).Scan(&state); err != nil {
		t.Fatal(err)
	}
	var settings int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM device_settings WHERE host_id='elsewhere'`).Scan(&settings); err != nil {
		t.Fatal(err)
	}
	if open != 1 || state != 1 || settings != 1 {
		t.Fatalf("node's declaration cleared other's claim (%d open), another host's device state (%d left) or its settings (%d left)", open, state, settings)
	}
}

func TestASharedGPUIsKeptOrLetGoByOneNode(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store)
	ctx := context.Background()
	if _, err := store.ApplyMachines(ctx, machine.Spec{Nodes: []machine.Node{{ID: "node", GPUs: []string{"GPU-0"}}, {ID: "other", GPUs: []string{"GPU-0"}}}}, false); err != nil {
		t.Fatal(err)
	}
	if result := declareSelf(t, store, "other", machine.Declaration{GPUs: []string{"GPU-0"}}); !result.Applied || len(result.Changes) != 0 {
		t.Fatalf("other kept the GPU it shares: %+v", result)
	}
	if result := declareSelf(t, store, "other", machine.Declaration{}); !result.Applied || len(result.Changes) != 1 || result.Changes[0].To != "node" {
		t.Fatalf("other let the GPU it shares go: %+v", result)
	}
	if result := declareSelf(t, store, "other", machine.Declaration{GPUs: []string{"GPU-0"}}); result.Applied || !strings.Contains(result.Problem, "declared for node node") {
		t.Fatalf("other took node's GPU back: %+v", result)
	}
}

func TestALastVolatileStoreIsLetGoOnlyWhenTheHostSaysSo(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store, "F:")
	own := machine.Store{ID: "other-f", Class: machine.StoreVolatile, Root: "F:/v", Filesystem: "F:"}
	if result := declareSelf(t, store, "other", machine.Declaration{Stores: []machine.Store{own}}); !result.Applied {
		t.Fatalf("other declared its store: %+v", result)
	}
	result := declareSelf(t, store, "other", machine.Declaration{})
	if result.Applied || !strings.Contains(result.Problem, "last volatile store") || !strings.Contains(result.Problem, "let_go") {
		t.Fatalf("other's last volatile store let go: %+v", result)
	}
	result = declareSelf(t, store, "other", machine.Declaration{LetGo: []string{"other-f"}})
	if !result.Applied || len(result.StoreChanges) != 1 || result.StoreChanges[0].To != nil {
		t.Fatalf("other let its last volatile store go by name: %+v", result)
	}
}

func TestTheRetryGoesOnPastANodeThatFails(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store, "F:")
	ctx := context.Background()
	declareSelf(t, store, "node", machine.Declaration{GPUs: []string{"GPU-0"}})
	declareSelf(t, store, "other", machine.Declaration{Stores: []machine.Store{{ID: "other-f", Class: machine.StoreVolatile, Root: "F:/v", Filesystem: "F:"}}})
	for _, statement := range []string{
		`UPDATE node_declarations SET declaration_json='{',applied_hash=NULL WHERE node_id='node'`,
		`UPDATE node_declarations SET applied_hash=NULL WHERE node_id='other'`,
	} {
		if _, err := store.testExec(statement); err != nil {
			t.Fatal(err)
		}
	}
	outcomes, err := store.ApplyPendingDeclarations(ctx)
	if err == nil || !strings.Contains(err.Error(), "node node") || len(outcomes) != 1 || outcomes[0].NodeID != "other" || !outcomes[0].Applied {
		t.Fatalf("a node failing stopped the others: %+v %v", outcomes, err)
	}
}

func TestARemovedFileWithdrawsADeclarationNeverApplied(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store)
	ctx := context.Background()
	if result := declareSelf(t, store, "other", machine.Declaration{GPUs: []string{"GPU-0"}}); result.Applied {
		t.Fatalf("other took node's GPU: %+v", result)
	}
	central, err := store.ApplyMachines(ctx, storesSpec(), true)
	if err != nil || len(central.SelfPending) != 1 || central.SelfPending[0] != "other" {
		t.Fatalf("the central declaration does not name the declaration waiting: %+v %v", central, err)
	}
	result, err := store.WithdrawNode(ctx, "other")
	if err != nil || !result.Withdrawn {
		t.Fatalf("withdrawn: %+v %v", result, err)
	}
	if outcomes, err := store.ApplyPendingDeclarations(ctx); err != nil || len(outcomes) != 0 {
		t.Fatalf("a withdrawn declaration tried again: %+v %v", outcomes, err)
	}
	if _, d := declarationOf(t, store, "other"); d.NodeID != "" {
		t.Fatalf("after withdrawing: %+v", d)
	}
	if result, err = store.WithdrawNode(ctx, "other"); err != nil || result.Withdrawn || result.ReadError != "" {
		t.Fatalf("withdrawing nothing: %+v %v", result, err)
	}
}

func TestARemovedFileLeavesTheDeclarationOfANodeThatDeclaresItself(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store, "F:")
	ctx := context.Background()
	declareSelf(t, store, "other", machine.Declaration{Stores: []machine.Store{{ID: "other-f", Class: machine.StoreVolatile, Root: "F:/v", Filesystem: "F:"}}})
	result, err := store.WithdrawNode(ctx, "other")
	if err != nil || result.Withdrawn || !result.Applied || !strings.Contains(result.ReadError, "missing") {
		t.Fatalf("a removed file of a node that declares itself: %+v %v", result, err)
	}
	machines, d := declarationOf(t, store, "other")
	if storeIDs(machines.Stores) != "other-f" || d.AppliedHash == "" || !strings.Contains(d.ReadError, "missing") {
		t.Fatalf("after its file went: %s %+v", storeIDs(machines.Stores), d)
	}
	part, err := store.NodePart(ctx, "other")
	if err != nil || len(part.Stores) != 1 || part.Stores[0].ID != "other-f" || part.GPUs == nil {
		t.Fatalf("other's part: %+v %v", part, err)
	}
	if _, err = store.NodePart(ctx, "otherr"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an unknown node's part: %v", err)
	}
}

func TestACorruptStoredDeclarationLeavesTheListing(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addOtherNode(t, store, "F:")
	declareSelf(t, store, "other", machine.Declaration{Stores: []machine.Store{{ID: "other-f", Class: machine.StoreVolatile, Root: "F:/v", Filesystem: "F:"}}})
	if _, err := store.testExec(`UPDATE node_declarations SET declaration_json='{' WHERE node_id='other'`); err != nil {
		t.Fatal(err)
	}
	machines, d := declarationOf(t, store, "other")
	if storeIDs(machines.Stores) != "other-f" || d.Declaration != nil || !strings.Contains(d.Problem, "unreadable") {
		t.Fatalf("listing with a corrupt declaration: %s %+v", storeIDs(machines.Stores), d)
	}
}
