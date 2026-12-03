package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// roomVictimKind is what runs in the way of a waiting execution: a finite
// execution, a persistent one, or the hardware bench.
type roomVictimKind int

const (
	finiteVictim roomVictimKind = iota
	persistentVictim
	benchVictim
)

// startRoomVictim runs, on executorID, an execution of kind holding gpu-0.
func startRoomVictim(t *testing.T, store *Store, executorID string, kind roomVictimKind, unattributedPolicy string) (*ExecutionRequest, *Launch) {
	t.Helper()
	ctx := context.Background()
	spec := schedulerExecutionSpec("room-victim")
	spec.Exclusive[0].OnUnattributedActivity = unattributedPolicy
	switch kind {
	case persistentVictim:
		spec.Persistent, spec.Checkpointable, spec.Preemptible = true, false, false
	case benchVictim:
		spec.Scope = ScopePath{Project: BenchProject, Queue: BenchQueue, Task: "bnc_test"}
	}
	execution, _, err := store.SubmitExecution(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, executorID)
	if err != nil || reservation == nil {
		t.Fatalf("reserve victim: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 4321, "win:4321:start:1"); err != nil {
		t.Fatal(err)
	}
	return &execution, launch
}

// submitRoomWaiter submits a finite execution (persistent: a persistent one)
// that needs gpu-0.
func submitRoomWaiter(t *testing.T, store *Store, persistent bool) ExecutionRequest {
	t.Helper()
	spec := schedulerExecutionSpec("room-waiter")
	if persistent {
		spec.Persistent, spec.Checkpointable, spec.Preemptible = true, false, false
	}
	execution, _, err := store.SubmitExecution(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	return execution
}

// stopsAsked counts the suspend commands and kills asked of attemptID.
func stopsAsked(t *testing.T, store *Store, attemptID string) (suspends, kills int) {
	t.Helper()
	if err := store.db.QueryRow(`SELECT (SELECT COUNT(*) FROM commands WHERE attempt_id=$1),(SELECT COUNT(*) FROM yield_terminations WHERE attempt_id=$1)`, attemptID).Scan(&suspends, &kills); err != nil {
		t.Fatal(err)
	}
	return suspends, kills
}

// A finite execution waiting for the GPU a persistent one holds has it
// killed, once: the executor gets the kill as a termination, and nothing
// else about either execution changes.
func TestRoomKillsAPersistentExecutionOnce(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	victim, launch := startRoomVictim(t, store, "executor", persistentVictim, "wait")
	waiter := submitRoomWaiter(t, store, false)

	asked, err := store.EnsureRoom(ctx, "executor")
	if err != nil || len(asked) != 1 || asked[0] != launch.Attempt.ID {
		t.Fatalf("room: %v %v", asked, err)
	}
	again, err := store.EnsureRoom(ctx, "executor")
	if err != nil || len(again) != 1 || again[0] != launch.Attempt.ID {
		t.Fatalf("room asked again: %v %v", again, err)
	}
	if suspends, kills := stopsAsked(t, store, launch.Attempt.ID); suspends != 0 || kills != 1 {
		t.Fatalf("suspends %d, kills %d", suspends, kills)
	}
	c := &planCluster{t: t, store: store, ctx: ctx}
	if r := c.reserve("executor"); r != nil {
		t.Fatalf("reserved %s before the kill", r.Execution.ClientRequestID)
	}
	if wait := c.wait(waiter.ID); wait.Reason != "gpu_leased" || !strings.Contains(wait.Message, "(persistent) (being killed)") {
		t.Fatalf("waiter: %+v", wait)
	}
	var reason string
	if err = store.db.QueryRow(`SELECT reason FROM yield_terminations WHERE attempt_id=$1`, launch.Attempt.ID).Scan(&reason); err != nil || !strings.Contains(reason, waiter.ID) {
		t.Fatalf("kill reason %q %v", reason, err)
	}
	var events int
	if err = store.db.QueryRow(`SELECT COUNT(*) FROM coordination_events WHERE event_type='yield_termination_requested' AND aggregate_id=$1`, launch.Attempt.ID).Scan(&events); err != nil || events != 1 {
		t.Fatalf("events %d %v", events, err)
	}
	terminations, err := store.ListQuarantineTerminations(ctx, "executor")
	if err != nil || len(terminations) != 1 || terminations[0].AttemptID != launch.Attempt.ID || terminations[0].ExecutionID != victim.ID {
		t.Fatalf("terminations: %+v %v", terminations, err)
	}
	if err = store.MarkQuarantineTerminated(ctx, launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	if terminations, err = store.ListQuarantineTerminations(ctx, "executor"); err != nil || len(terminations) != 0 {
		t.Fatalf("carried out, still listed: %+v %v", terminations, err)
	}
	gotVictim, _ := store.GetExecution(ctx, victim.ID)
	gotWaiter, _ := store.GetExecution(ctx, waiter.ID)
	if gotVictim.State != "started" || gotWaiter.State != "waiting" {
		t.Fatalf("victim %s, waiter %s", gotVictim.State, gotWaiter.State)
	}
}

// The hardware bench is suspended (origin yield) for finite work that needs
// its device; one that rejected is not asked again.
func TestRoomSuspendsTheBench(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	victim, launch := startRoomVictim(t, store, "executor", benchVictim, "wait")
	submitRoomWaiter(t, store, false)
	asked, err := store.EnsureRoom(ctx, "executor")
	if err != nil || len(asked) != 1 {
		t.Fatalf("room: %v %v", asked, err)
	}
	var origin, attemptID string
	if err = store.db.QueryRow(`SELECT origin,attempt_id FROM commands WHERE id=$1`, asked[0]).Scan(&origin, &attemptID); err != nil || origin != "yield" || attemptID != launch.Attempt.ID {
		t.Fatalf("command %s of %s: %v", origin, attemptID, err)
	}
	var payload string
	if err = store.db.QueryRow(`SELECT payload_json FROM coordination_events WHERE event_type='suspend_requested' AND aggregate_id=$1`, asked[0]).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var event map[string]any
	if err = json.Unmarshal([]byte(payload), &event); err != nil || event["execution_id"] != victim.ID || event["origin"] != "yield" {
		t.Fatalf("event %s %v", payload, err)
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, asked[0], "rejected", json.RawMessage(`{"reason":"not at safe point"}`)); err != nil {
		t.Fatal(err)
	}
	if asked, err = store.EnsureRoom(ctx, "executor"); err != nil || len(asked) != 0 {
		t.Fatalf("a rejected suspend was asked again: %v %v", asked, err)
	}
}

// Running finite work is never stopped for waiting work, cooperative or
// not; a persistent waiter stops nothing; the bench stops no bench.
func TestRoomNeverStopsFiniteWork(t *testing.T) {
	for _, test := range []struct {
		name             string
		victim           roomVictimKind
		checkpointable   bool
		persistentWaiter bool
		benchWaiter      bool
	}{
		{name: "cooperative finite", victim: finiteVictim, checkpointable: true},
		{name: "finite", victim: finiteVictim},
		{name: "persistent waiter, persistent victim", victim: persistentVictim, persistentWaiter: true},
		{name: "persistent waiter, bench", victim: benchVictim, persistentWaiter: true},
		{name: "bench waiter, bench", victim: benchVictim, benchWaiter: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := openCoordinationStore(t)
			setupSchedulerInventory(t, store)
			ctx := context.Background()
			spec := schedulerExecutionSpec("room-victim")
			switch test.victim {
			case finiteVictim:
				spec.Checkpointable, spec.Preemptible = test.checkpointable, test.checkpointable
			case persistentVictim:
				spec.Persistent, spec.Checkpointable, spec.Preemptible = true, false, false
			case benchVictim:
				spec.Scope = ScopePath{Project: BenchProject, Queue: BenchQueue, Task: "bnc_running"}
			}
			if _, _, err := store.SubmitExecution(ctx, spec); err != nil {
				t.Fatal(err)
			}
			c := &planCluster{t: t, store: store, ctx: ctx}
			launch := c.start("executor")
			waiter := schedulerExecutionSpec("room-waiter")
			switch {
			case test.persistentWaiter:
				waiter.Persistent, waiter.Checkpointable, waiter.Preemptible = true, false, false
			case test.benchWaiter:
				waiter.Scope = ScopePath{Project: BenchProject, Queue: BenchQueue, Task: "bnc_waiting"}
			}
			if _, _, err := store.SubmitExecution(ctx, waiter); err != nil {
				t.Fatal(err)
			}
			if asked, err := store.EnsureRoom(ctx, "executor"); err != nil || len(asked) != 0 {
				t.Fatalf("room: %v %v", asked, err)
			}
			if suspends, kills := stopsAsked(t, store, launch.Attempt.ID); suspends != 0 || kills != 0 {
				t.Fatalf("suspends %d, kills %d", suspends, kills)
			}
		})
	}
}

// A persistent execution's GPU is taken from it only when it is safe to hand
// over once it is gone.
func TestRoomRefusesUnsafeGPUEvidence(t *testing.T) {
	for _, test := range []struct {
		name   string
		unsafe func(*testing.T, *Store)
	}{
		{name: "stale observation", unsafe: func(t *testing.T, store *Store) {
			total, free := int64(24<<30), int64(1<<30)
			stamp := time.Now().UTC()
			if err := store.RecordObservation(context.Background(), Observation{ResourceID: "gpu-0", ObservedAt: stamp.Format(time.RFC3339Nano), ValidUntil: stamp.Add(-time.Second).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "external claim", unsafe: func(t *testing.T, store *Store) {
			if err := store.ObserveClaim(context.Background(), ExternalClaim{ID: "external", ResourceID: "gpu-0", ClaimKind: "external_process"}); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "unattributed activity", unsafe: func(t *testing.T, store *Store) {
			if err := store.ObserveClaim(context.Background(), ExternalClaim{ID: "unattributed", ResourceID: "gpu-0", ClaimKind: "unattributed_activity"}); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "disabled resource", unsafe: func(t *testing.T, store *Store) {
			if err := store.SetResourceAdminState(context.Background(), "gpu-0", "disabled", "test"); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := openCoordinationStore(t)
			setupSchedulerInventory(t, store)
			_, launch := startRoomVictim(t, store, "executor", persistentVictim, "wait")
			submitRoomWaiter(t, store, false)
			test.unsafe(t, store)
			if asked, err := store.EnsureRoom(context.Background(), "executor"); err != nil || len(asked) != 0 {
				t.Fatalf("unsafe evidence made room: %v %v", asked, err)
			}
			if suspends, kills := stopsAsked(t, store, launch.Attempt.ID); suspends != 0 || kills != 0 {
				t.Fatalf("suspends %d, kills %d", suspends, kills)
			}
		})
	}
}

// Executors of one node share its GPUs: a waiter for one executor has the
// persistent execution of another killed, on that executor.
func TestRoomCrossesExecutorsOnTheSamePhysicalNode(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "wsl-exec", NodeID: "node", Kind: "wsl2", Attributes: json.RawMessage(`{"environment":"wsl2"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "win-local", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	_, launch := startRoomVictim(t, store, "wsl-exec", persistentVictim, "allow")
	if err := store.ObserveClaim(ctx, ExternalClaim{ID: "wsl-gpu-activity", ResourceID: "gpu-0", ClaimKind: "unattributed_activity"}); err != nil {
		t.Fatal(err)
	}
	waiting := schedulerExecutionSpec("windows-room-waiter")
	waiting.ExecutorSelector = json.RawMessage(`{"labels":{"environment":"windows"}}`)
	if _, _, err := store.SubmitExecution(ctx, waiting); err != nil {
		t.Fatal(err)
	}
	if asked, err := store.EnsureRoom(ctx, "win-local"); err != nil || len(asked) != 1 {
		t.Fatalf("room: %v %v", asked, err)
	}
	terminations, err := store.ListQuarantineTerminations(ctx, "wsl-exec")
	if err != nil || len(terminations) != 1 || terminations[0].AttemptID != launch.Attempt.ID {
		t.Fatalf("the victim's executor was not asked: %+v %v", terminations, err)
	}
}

// The victim's own unattributed-activity policy says whether its GPU is safe
// to hand over with activity on it.
func TestRoomHonorsTheVictimsUnattributedPolicy(t *testing.T) {
	for _, test := range []struct {
		policy string
		kills  int
	}{{"wait", 0}, {"allow", 1}} {
		t.Run(test.policy, func(t *testing.T) {
			store := openCoordinationStore(t)
			setupSchedulerInventory(t, store)
			_, launch := startRoomVictim(t, store, "executor", persistentVictim, test.policy)
			submitRoomWaiter(t, store, false)
			if err := store.ObserveClaim(context.Background(), ExternalClaim{ID: "unattributed", ResourceID: "gpu-0", ClaimKind: "unattributed_activity"}); err != nil {
				t.Fatal(err)
			}
			if _, err := store.EnsureRoom(context.Background(), "executor"); err != nil {
				t.Fatal(err)
			}
			if _, kills := stopsAsked(t, store, launch.Attempt.ID); kills != test.kills {
				t.Fatalf("kills %d, want %d", kills, test.kills)
			}
		})
	}
}

// roomRAMNode gives the scheduler inventory's node 16 GiB of RAM, free as
// observed.
func roomRAMNode(t *testing.T, store *Store, free int64) {
	t.Helper()
	ctx := context.Background()
	if err := store.UpsertProvider(ctx, "host-provider", "node", "host", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "host-ram", NodeID: "node", ProviderID: "host-provider", Kind: "ram", StableIdentity: "host-memory", AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	roomObserveRAM(t, store, free)
}

func roomObserveRAM(t *testing.T, store *Store, free int64) {
	t.Helper()
	total := int64(16 << 30)
	observed := time.Now().UTC()
	if err := store.RecordObservation(context.Background(), Observation{ResourceID: "host-ram", ObservedAt: observed.Format(time.RFC3339Nano), ValidUntil: observed.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
}

// A persistent execution's RAM is room a finite one can have: it is killed
// for it, though what it uses now leaves less free than the waiter needs.
func TestRoomCountsAPersistentExecutionsRAMAsReclaimable(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	roomRAMNode(t, store, 15<<30)
	ctx := context.Background()
	victim := schedulerExecutionSpec("ram-victim")
	victim.Exclusive = nil
	victim.Persistent, victim.Checkpointable, victim.Preemptible = true, false, false
	victim.Capacity = CapacityRequest{RAMBytes: 8 << 30, Strength: "admitted"}
	if _, _, err := store.SubmitExecution(ctx, victim); err != nil {
		t.Fatal(err)
	}
	c := &planCluster{t: t, store: store, ctx: ctx}
	launch := c.start("executor")
	roomObserveRAM(t, store, 2<<30)
	waiter := schedulerExecutionSpec("ram-waiter")
	waiter.Exclusive = nil
	waiter.Capacity = CapacityRequest{RAMBytes: 8 << 30, Strength: "admitted"}
	if _, _, err := store.SubmitExecution(ctx, waiter); err != nil {
		t.Fatal(err)
	}
	if asked, err := store.EnsureRoom(ctx, "executor"); err != nil || len(asked) != 0 {
		t.Fatalf("room before what it uses is known: %v %v", asked, err)
	}
	used := int64(13 << 30)
	if err := store.RecordAttemptUsage(ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	if asked, err := store.EnsureRoom(ctx, "executor"); err != nil || len(asked) != 1 || asked[0] != launch.Attempt.ID {
		t.Fatalf("room: %v %v", asked, err)
	}
}

// Nothing is killed for a request no room could hold (more RAM than the
// node has), nor for a waiter behind a closed gate.
func TestRoomIsNotMadeInVain(t *testing.T) {
	t.Run("more RAM than the node has", func(t *testing.T) {
		store := openCoordinationStore(t)
		setupSchedulerInventory(t, store)
		roomRAMNode(t, store, 15<<30)
		ctx := context.Background()
		victim := schedulerExecutionSpec("ram-victim")
		victim.Persistent, victim.Checkpointable, victim.Preemptible = true, false, false
		victim.Capacity = CapacityRequest{RAMBytes: 8 << 30, Strength: "admitted"}
		if _, _, err := store.SubmitExecution(ctx, victim); err != nil {
			t.Fatal(err)
		}
		c := &planCluster{t: t, store: store, ctx: ctx}
		launch := c.start("executor")
		roomObserveRAM(t, store, 16<<30)
		waiter := schedulerExecutionSpec("ram-waiter")
		waiter.Capacity = CapacityRequest{RAMBytes: 20 << 30, Strength: "admitted"}
		if _, _, err := store.SubmitExecution(ctx, waiter); err != nil {
			t.Fatal(err)
		}
		if asked, err := store.EnsureRoom(ctx, "executor"); err != nil || len(asked) != 0 {
			t.Fatalf("room: %v %v", asked, err)
		}
		if _, kills := stopsAsked(t, store, launch.Attempt.ID); kills != 0 {
			t.Fatalf("killed for nothing")
		}
	})
	t.Run("closed gate", func(t *testing.T) {
		store := openCoordinationStore(t)
		setupSchedulerInventory(t, store)
		_, launch := startRoomVictim(t, store, "executor", persistentVictim, "wait")
		submitRoomWaiter(t, store, false)
		scopes, err := store.GetScopeByPath(context.Background(), ScopePath{Project: "scheduler-project", Queue: "train", Task: "model"})
		if err != nil {
			t.Fatal(err)
		}
		// the waiter's task scope is the victim's too: a pause would kill the
		// victim (persistent.go), so the gate is closed by hand
		if _, err = store.testExec(`UPDATE admission_gates SET state='closed' WHERE scope_id=$1`, scopes.Task.ID); err != nil {
			t.Fatal(err)
		}
		if asked, err := store.EnsureRoom(context.Background(), "executor"); err != nil || len(asked) != 0 {
			t.Fatalf("room through a closed gate: %v %v", asked, err)
		}
		if _, kills := stopsAsked(t, store, launch.Attempt.ID); kills != 0 {
			t.Fatalf("killed through a closed gate")
		}
	})
}
