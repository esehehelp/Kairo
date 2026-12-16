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
	if err != nil || released != 1 {
		t.Fatalf("retired: %d %v", released, err)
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
	if err != nil || released != 1 {
		t.Fatalf("retired with %d leases released: %v", released, err)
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
}
