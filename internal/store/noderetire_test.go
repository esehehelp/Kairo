package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestARetiredNodesLeasesAreReleased(t *testing.T) {
	store, _, launch := startCooperativeExecution(t, "retire")
	ctx := context.Background()
	if _, err := store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE id='executor'`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RetireNode(ctx, "node", "me", "gone"); !errors.Is(err, ErrExecutorLive) {
		t.Fatalf("a polling node retired: %v", err)
	}
	if _, err := store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE id='executor'`, time.Now().UTC().Add(-10*time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`ALTER TABLE coordination_events ADD CONSTRAINT refuse_retire CHECK (event_type<>'node_retired')`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RetireNode(ctx, "node", "me", "container deleted"); err == nil {
		t.Fatal("retirement succeeded without its event")
	}
	var lease, attempt string
	var fenced, executorEnabled, nodeEnabled bool
	if err := store.db.QueryRow(`SELECT l.state,a.state,x.enabled,n.enabled,EXISTS(SELECT 1 FROM coordination_events WHERE event_type='node_fenced')
		FROM leases l JOIN attempts a ON a.id=l.attempt_id JOIN executors x ON x.id=l.executor_id JOIN nodes n ON n.id=x.node_id WHERE l.id=$1`,
		launch.Lease.ID).Scan(&lease, &attempt, &executorEnabled, &nodeEnabled, &fenced); err != nil {
		t.Fatal(err)
	}
	if lease != "active" || attempt != "running" || !executorEnabled || !nodeEnabled || fenced {
		t.Fatalf("after failed retirement: lease %s attempt %s executor enabled %v node enabled %v fenced %v", lease, attempt, executorEnabled, nodeEnabled, fenced)
	}
	if _, err := store.testExec(`ALTER TABLE coordination_events DROP CONSTRAINT refuse_retire`); err != nil {
		t.Fatal(err)
	}
	released, err := store.RetireNode(ctx, "node", "me", "container deleted")
	if err != nil || released.Released != 1 || released.AlreadyRetiredAt != "" {
		t.Fatalf("retired: %+v %v", released, err)
	}
	if err = store.db.QueryRow(`SELECT l.state,a.state FROM leases l JOIN attempts a ON a.id=l.attempt_id WHERE l.id=$1`, launch.Lease.ID).Scan(&lease, &attempt); err != nil {
		t.Fatal(err)
	}
	if err = store.db.QueryRow(`SELECT x.enabled,n.enabled FROM executors x JOIN nodes n ON n.id=x.node_id WHERE x.id='executor'`).Scan(&executorEnabled, &nodeEnabled); err != nil {
		t.Fatal(err)
	}
	if lease != "released" || attempt != "quiesced" || executorEnabled || nodeEnabled {
		t.Fatalf("after retiring: lease %s attempt %s executor enabled %v node enabled %v", lease, attempt, executorEnabled, nodeEnabled)
	}
}

func TestARunThatExitedOnANodeRetiredBeforeItsAgentSettledItContinues(t *testing.T) {
	store := landingFixture(t)
	ctx := context.Background()
	launch := reserveOn(t, store, "executor")
	if launch == nil {
		t.Fatal("train not placed on node")
	}
	epoch := launch.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	commandID, err := store.EnqueueSuspend(ctx, launch.Attempt.ID, "scope_pause", "test")
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, "checkpointed", json.RawMessage(`{"continuation_ref":"/kairo/output/ckpt/retired"}`)); err != nil {
		t.Fatal(err)
	}
	if err = store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 75, ""); err != nil {
		t.Fatal(err)
	}
	if _, err = store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE node_id='node'`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	released, err := store.RetireNode(ctx, "node", "me", "gone")
	if err != nil || released.Released != 1 {
		t.Fatalf("retired with %+v: %v", released, err)
	}
	var attempt, lease string
	if err = store.db.QueryRow(`SELECT a.state,l.state FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, launch.Attempt.ID).Scan(&attempt, &lease); err != nil || attempt != "quiesced" || lease != "released" {
		t.Fatalf("an attempt that exited on the retired node: %s, its lease %s: %v", attempt, lease, err)
	}
	if err = store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var continuations int
	if err = store.db.QueryRow(`SELECT COUNT(*) FROM execution_requests WHERE input_continuation_ref='/kairo/output/ckpt/retired'`).Scan(&continuations); err != nil || continuations != 1 {
		t.Fatalf("the run suspended on the retired node has %d continuations: %v", continuations, err)
	}
	if _, err = store.testExec(`UPDATE attempts SET state='exited',quiesced_at=NULL WHERE id=$1`, launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = store.testExec(`UPDATE leases SET state='releasing',released_at=NULL WHERE attempt_id=$1`, launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	again, err := store.RetireNode(ctx, "node", "me", "gone")
	if err != nil || again.Released != 1 || again.AlreadyRetiredAt == "" {
		t.Fatalf("a retire again, with an exited attempt left: %+v %v", again, err)
	}
	if err = store.db.QueryRow(`SELECT a.state,l.state FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, launch.Attempt.ID).Scan(&attempt, &lease); err != nil || attempt != "quiesced" || lease != "released" {
		t.Fatalf("left settled by a retire again: attempt %s, lease %s: %v", attempt, lease, err)
	}
}

func TestARetireSettlesTheExitedRunsOfItsOwnNodeOnce(t *testing.T) {
	store := landingFixture(t)
	ctx := context.Background()
	train := reserveOn(t, store, "executor")
	if train == nil {
		t.Fatal("train not placed on node")
	}
	other := schedulerExecutionSpec("other")
	other.Scope = ScopePath{Project: "others", Queue: "q", Task: "other"}
	if _, _, err := store.SubmitExecution(ctx, other); err != nil {
		t.Fatal(err)
	}
	addNode2GPU(t, store)
	elsewhere := reserveOn(t, store, "exec2")
	if elsewhere == nil {
		t.Fatal("other not placed on node2")
	}
	for _, l := range []*Launch{train, elsewhere} {
		if err := store.ActivateLaunch(ctx, l.Attempt.ID, l.Lease.ID, l.Lease.CoordinationEpoch, l.AuthorizationToken, 100, "launcher:100"); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.RecordTerminal(ctx, elsewhere.Attempt.ID, elsewhere.Lease.ID, elsewhere.Lease.CoordinationEpoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	var project string
	if err := store.db.QueryRow(`SELECT project_scope_id FROM execution_requests WHERE id=$1`, train.Execution.ID).Scan(&project); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PauseScope(ctx, project, "op", "pause-before-retire"); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcilePauseOperations(ctx, true); err != nil {
		t.Fatal(err)
	}
	var commandID string
	if err := store.db.QueryRow(`SELECT id FROM commands WHERE attempt_id=$1 ORDER BY created_at DESC LIMIT 1`, train.Attempt.ID).Scan(&commandID); err != nil {
		t.Fatal(err)
	}
	epoch := train.Lease.CoordinationEpoch
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err := store.AckCommand(ctx, train.Attempt.ID, train.Lease.ID, epoch, commandID, phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.AckCommand(ctx, train.Attempt.ID, train.Lease.ID, epoch, commandID, "checkpointed", json.RawMessage(`{"continuation_ref":"/kairo/output/ckpt/once"}`)); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordTerminal(ctx, train.Attempt.ID, train.Lease.ID, epoch, 75, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE executors SET last_seen_at=$1`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	settled := func() (events, continuations int) {
		t.Helper()
		if err := store.db.QueryRow(`SELECT (SELECT COUNT(*) FROM coordination_events WHERE event_type IN('attempt_quiesced','lease_released','stale_lease_reconciled') AND aggregate_id IN($1,$2)),
			(SELECT COUNT(*) FROM execution_requests WHERE input_continuation_ref='/kairo/output/ckpt/once')`, train.Attempt.ID, train.Lease.ID).Scan(&events, &continuations); err != nil {
			t.Fatal(err)
		}
		return events, continuations
	}
	for i := range 2 {
		retired, err := store.RetireNode(ctx, "node", "me", "gone")
		if err != nil || i == 0 && (retired.Released != 1 || retired.AlreadyRetiredAt != "") || i == 1 && (retired.Released != 0 || retired.AlreadyRetiredAt == "") {
			t.Fatalf("retire %d: %+v %v", i, retired, err)
		}
		var fenced, retirements int
		if err := store.db.QueryRow(`SELECT COUNT(*) FILTER (WHERE event_type='node_fenced'),COUNT(*) FILTER (WHERE event_type='node_retired') FROM coordination_events WHERE aggregate_type='node' AND aggregate_id='node'`).Scan(&fenced, &retirements); err != nil || fenced != 1 || retirements != 1 {
			t.Fatalf("after retire %d: fenced %d times, retired %d times: %v", i, fenced, retirements, err)
		}
		for range 2 {
			if err := store.ReconcileProjectTasks(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if events, continuations := settled(); events != 2 || continuations != 1 {
			t.Fatalf("after retire %d: %d settling events, %d continuations; want 2 and 1", i, events, continuations)
		}
	}
	var attempt, lease, target string
	var live int
	if err := store.db.QueryRow(`SELECT a.state,l.state,(SELECT state FROM pause_targets WHERE attempt_id=a.id),(SELECT COUNT(*) FROM attempt_processes WHERE attempt_id=a.id AND exited_at IS NULL)
		FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, train.Attempt.ID).Scan(&attempt, &lease, &target, &live); err != nil {
		t.Fatal(err)
	}
	if attempt != "quiesced" || lease != "released" || target != "quiesced" || live != 0 {
		t.Fatalf("the run on the retired node: attempt %s, lease %s, pause target %s, %d processes live", attempt, lease, target, live)
	}
	if err := store.db.QueryRow(`SELECT a.state,l.state FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, elsewhere.Attempt.ID).Scan(&attempt, &lease); err != nil || attempt != "exited" || lease != "releasing" {
		t.Fatalf("an exited run on another node, after the retire: attempt %s, lease %s: %v", attempt, lease, err)
	}
}

func TestAnAgentReplacingAFencedOneSettlesWhatItsPredecessorLeftExited(t *testing.T) {
	store := landingFixture(t)
	ctx := context.Background()
	launch := reserveOn(t, store, "executor")
	if launch == nil {
		t.Fatal("train not placed on node")
	}
	epoch := launch.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	commandID, err := store.EnqueueSuspend(ctx, launch.Attempt.ID, "scope_pause", "test")
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, "checkpointed", json.RawMessage(`{"continuation_ref":"/kairo/output/ckpt/fenced"}`)); err != nil {
		t.Fatal(err)
	}
	if err = store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 75, ""); err != nil {
		t.Fatal(err)
	}
	if _, err = store.testExec(`UPDATE executors SET last_seen_at=$1`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if _, err = store.FenceNode(ctx, "node", "me", "agent gone"); err != nil {
		t.Fatal(err)
	}
	if _, _, err = store.ReregisterExecutor(ctx, "executor", nil); err != nil {
		t.Fatal(err)
	}
	candidates, err := store.ListQuiescenceCandidates(ctx, "executor")
	if err != nil || len(candidates) != 1 || candidates[0].Attempt.ID != launch.Attempt.ID {
		t.Fatalf("the new agent's quiescence candidates %+v %v", candidates, err)
	}
	c := candidates[0]
	if err = store.FinalizeQuiescence(ctx, c.Attempt.ID, c.Lease.ID, c.Lease.CoordinationEpoch); err == nil {
		t.Fatal("settled without a GPU observation after the exit")
	}
	observeGPU(t, store, "gpu-0")
	if err = store.FinalizeQuiescence(ctx, c.Attempt.ID, c.Lease.ID, c.Lease.CoordinationEpoch); err != nil {
		t.Fatalf("the new agent settling its predecessor's exited attempt: %v", err)
	}
	if err = store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var continuations int
	if err = store.db.QueryRow(`SELECT COUNT(*) FROM execution_requests WHERE input_continuation_ref='/kairo/output/ckpt/fenced'`).Scan(&continuations); err != nil || continuations != 1 {
		t.Fatalf("the run suspended before its agent was fenced has %d continuations: %v", continuations, err)
	}
}
