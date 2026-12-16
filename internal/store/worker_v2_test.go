package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"kairo/internal/store/dbtx"
)

func startCooperativeExecution(t *testing.T, requestID string) (*Store, ExecutionRequest, *Launch) {
	t.Helper()
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	execution, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec(requestID))
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "executor")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	return store, execution, launch
}

func TestSuspendCheckpointExitAndQuiescenceAreDistinctFacts(t *testing.T) {
	store, execution, launch := startCooperativeExecution(t, "suspend-order")
	ctx := context.Background()
	epoch := launch.Lease.CoordinationEpoch
	if err := store.RegisterProcess(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 0, 200, "worker:200"); err != nil {
		t.Fatal(err)
	}
	if err := store.RegisterProcess(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 0, 201, "worker:201"); !errors.Is(err, ErrWorkerRankTaken) {
		t.Fatalf("live worker rank identity was overwritten: %v", err)
	}
	commandID, err := store.EnqueueSuspend(ctx, launch.Attempt.ID, "scope_pause", "test")
	if err != nil {
		t.Fatal(err)
	}
	for wantDelivery := 1; wantDelivery <= 2; wantDelivery++ {
		commands, pollErr := store.PollCommands(ctx, launch.Attempt.ID, launch.Lease.ID, epoch)
		if pollErr != nil || len(commands) != 1 || commands[0].ID != commandID || commands[0].DeliveryCount != wantDelivery {
			t.Fatalf("poll %d: commands=%+v err=%v", wantDelivery, commands, pollErr)
		}
	}
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, "checkpointed", json.RawMessage(`{"continuation_ref":"checkpoint://first"}`)); err != nil {
		t.Fatal(err)
	}
	for _, eventType := range []string{"suspend_requested", "checkpoint_published"} {
		var payloadJSON string
		if err = store.db.QueryRow(`SELECT payload_json FROM coordination_events WHERE event_type=$1 AND aggregate_id=$2`, eventType, map[string]string{"suspend_requested": commandID, "checkpoint_published": launch.Attempt.ID}[eventType]).Scan(&payloadJSON); err != nil {
			t.Fatal(err)
		}
		var payload map[string]any
		if err = json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
			t.Fatal(err)
		}
		if payload["execution_id"] != execution.ID || payload["attempt_id"] != launch.Attempt.ID || payload["lease_id"] != launch.Lease.ID {
			t.Fatalf("%s event lacks exact execution chain: %s", eventType, payloadJSON)
		}
	}
	if commands, pollErr := store.PollCommands(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); pollErr != nil || len(commands) != 0 {
		t.Fatalf("checkpointed command was redelivered: %+v %v", commands, pollErr)
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, "checkpointed", json.RawMessage(`{"continuation_ref":"checkpoint://different"}`)); err != nil {
		t.Fatal(err)
	}
	var attemptState, leaseState, continuation string
	if err = store.db.QueryRow(`SELECT a.state,l.state,a.continuation_ref FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, launch.Attempt.ID).Scan(&attemptState, &leaseState, &continuation); err != nil {
		t.Fatal(err)
	}
	if attemptState != "quiescing" || leaseState != "releasing" || continuation != "checkpoint://first" {
		t.Fatalf("checkpoint facts collapsed or changed: attempt=%s lease=%s continuation=%s", attemptState, leaseState, continuation)
	}

	if err = store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 75, ""); err != nil {
		t.Fatal(err)
	}
	terminal, err := store.GetExecution(ctx, execution.ID)
	if err != nil || terminal.State != "terminal" || terminal.TerminalCause == nil || *terminal.TerminalCause != "process_exit" {
		t.Fatalf("raw terminal fact missing: %+v %v", terminal, err)
	}
	if err = store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err == nil {
		t.Fatal("launcher exit falsely implied distributed quiescence")
	}
	if err = store.MarkAttemptProcessExited(ctx, launch.Attempt.ID, "worker", 0, "worker:200"); err != nil {
		t.Fatal(err)
	}
	if err = store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err == nil {
		t.Fatal("observation from before process exit proved quiescence")
	}
	refreshSchedulerGPU(t, store)
	if err = store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if err = store.db.QueryRow(`SELECT a.state,l.state FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, launch.Attempt.ID).Scan(&attemptState, &leaseState); err != nil {
		t.Fatal(err)
	}
	if attemptState != "quiesced" || leaseState != "released" {
		t.Fatalf("quiescence did not release lease: attempt=%s lease=%s", attemptState, leaseState)
	}
}

func TestFinalizeQuiescenceHonorsUnattributedActivityPolicy(t *testing.T) {
	for _, tc := range []struct {
		name      string
		policy    string
		wantError bool
	}{
		{name: "allowed", policy: "allow"},
		{name: "waiting", policy: "wait", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := openCoordinationStore(t)
			setupSchedulerInventory(t, store)
			ctx := context.Background()
			spec := schedulerExecutionSpec("release-with-unattributed-" + tc.name)
			spec.Exclusive[0].OnUnattributedActivity = tc.policy
			_, _, err := store.SubmitExecution(ctx, spec)
			if err != nil {
				t.Fatal(err)
			}
			reservation, err := store.ReserveNext(ctx, "executor")
			if err != nil || reservation == nil {
				t.Fatalf("reserve: %+v %v", reservation, err)
			}
			if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
				t.Fatal(err)
			}
			launch, err := store.AuthorizeLaunch(ctx, reservation)
			if err != nil {
				t.Fatal(err)
			}
			epoch := launch.Lease.CoordinationEpoch
			if err = store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
				t.Fatal(err)
			}
			if err = store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 1, ""); err != nil {
				t.Fatal(err)
			}
			refreshSchedulerGPU(t, store)
			if err = store.ObserveClaim(ctx, ExternalClaim{ID: "desktop", ResourceID: "gpu-0", ClaimKind: "unattributed_activity"}); err != nil {
				t.Fatal(err)
			}
			err = store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch)
			if tc.wantError && err == nil {
				t.Fatal("forbidden unattributed activity released lease")
			}
			if !tc.wantError && err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestExitCodesRemainUnclassifiedAndNeverResubmit(t *testing.T) {
	for _, exitCode := range []int{0, 1, 75} {
		store, execution, launch := startCooperativeExecution(t, "exit-code-"+string(rune('a'+exitCode%26)))
		if err := store.RecordTerminal(context.Background(), launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, exitCode, ""); err != nil {
			t.Fatal(err)
		}
		value, err := store.GetExecution(context.Background(), execution.ID)
		if err != nil || value.State != "terminal" || value.TerminalCause == nil || *value.TerminalCause != "process_exit" {
			t.Fatalf("exit %d was classified: %+v err=%v", exitCode, value, err)
		}
		var requests int
		if err = store.db.QueryRow(`SELECT COUNT(*) FROM execution_requests`).Scan(&requests); err != nil || requests != 1 {
			t.Fatalf("exit %d caused resubmission: count=%d err=%v", exitCode, requests, err)
		}
	}
}

func TestDelayedCheckpointAckCannotRegressExitedAttempt(t *testing.T) {
	store, _, launch := startCooperativeExecution(t, "delayed-checkpoint")
	ctx := context.Background()
	epoch := launch.Lease.CoordinationEpoch
	commandID, err := store.EnqueueSuspend(ctx, launch.Attempt.ID, "scope_pause", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 75, ""); err != nil {
		t.Fatal(err)
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, "checkpointed", json.RawMessage(`{"continuation_ref":"checkpoint://late"}`)); err != nil {
		t.Fatal(err)
	}
	var attemptState, leaseState, continuation string
	if err = store.db.QueryRow(`SELECT a.state,l.state,a.continuation_ref FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, launch.Attempt.ID).Scan(&attemptState, &leaseState, &continuation); err != nil {
		t.Fatal(err)
	}
	if attemptState != "exited" || leaseState != "releasing" || continuation != "checkpoint://late" {
		t.Fatalf("late checkpoint regressed state: attempt=%s lease=%s continuation=%s", attemptState, leaseState, continuation)
	}
	refreshSchedulerGPU(t, store)
	if err = store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
}

func TestDelayedRejectedAckCannotReactivateExitedLease(t *testing.T) {
	store, _, launch := startCooperativeExecution(t, "delayed-rejected")
	ctx := context.Background()
	epoch := launch.Lease.CoordinationEpoch
	commandID, err := store.EnqueueSuspend(ctx, launch.Attempt.ID, "scope_pause", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, "accepted", nil); err != nil {
		t.Fatal(err)
	}
	if err = store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 1, ""); err != nil {
		t.Fatal(err)
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, "rejected", json.RawMessage(`{"reason":"late"}`)); err != nil {
		t.Fatal(err)
	}
	var attemptState, leaseState string
	if err = store.db.QueryRow(`SELECT a.state,l.state FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, launch.Attempt.ID).Scan(&attemptState, &leaseState); err != nil {
		t.Fatal(err)
	}
	if attemptState != "exited" || leaseState != "releasing" {
		t.Fatalf("late rejection regressed state: attempt=%s lease=%s", attemptState, leaseState)
	}
	refreshSchedulerGPU(t, store)
	if err = store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
}

func TestFencingANodeMakesTheLeasesOfItsSilentExecutorsStale(t *testing.T) {
	store, execution, launch := startCooperativeExecution(t, "fence")
	ctx := context.Background()
	if _, err := store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE id='executor'`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FenceNode(ctx, "node", "me", "gone"); !errors.Is(err, ErrExecutorLive) {
		t.Fatalf("a polling executor's node fenced: %v", err)
	}
	if _, err := store.FenceNode(ctx, "no-such-node", "me", "gone"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a node without executors: %v", err)
	}
	if _, err := store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE id='executor'`, time.Now().UTC().Add(-10*time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	stale, err := store.FenceNode(ctx, "node", "me", "gone")
	if err != nil || stale["executor"] != 1 {
		t.Fatalf("fenced: %v %v", stale, err)
	}
	var attemptState, leaseState, executionState string
	if err := store.db.QueryRowContext(ctx, `SELECT a.state,l.state,e.state FROM attempts a JOIN leases l ON l.attempt_id=a.id JOIN execution_requests e ON e.id=a.execution_id WHERE a.id=$1`, launch.Attempt.ID).Scan(&attemptState, &leaseState, &executionState); err != nil {
		t.Fatal(err)
	}
	if attemptState != "lost" || leaseState != "stale" || executionState != "terminal" {
		t.Fatalf("attempt %s, lease %s, execution %s (%s)", attemptState, leaseState, executionState, execution.ID)
	}
	events, err := store.ListEvents(ctx, EventFilter{Limit: 1000})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range events {
		found = found || e.EventType == "node_fenced" && e.AggregateID == "node"
	}
	if !found {
		t.Fatal("no node_fenced event")
	}
}

func TestTheWSLCVMsMemoryIsKairosOnlyWhileAnAttemptRunsOnTheGPU(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	spec := schedulerExecutionSpec("wslc-vm-memory")
	_, _, err := store.SubmitExecution(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "executor")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	epoch := launch.Lease.CoordinationEpoch
	if err = store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	claim := func(explains bool) ExternalClaim {
		return ExternalClaim{ID: "claim-gpu-0-unattributed", ResourceID: "gpu-0", ClaimKind: "unattributed_activity",
			Evidence: json.RawMessage(fmt.Sprintf(`{"used_memory_bytes":6000000000,"kairo_vm_bytes":5000000000,"kairo_vm_explains":%v}`, explains))}
	}
	open := func() int {
		t.Helper()
		var n int
		if err := store.db.QueryRow(`SELECT COUNT(*) FROM external_claims WHERE resource_id='gpu-0' AND claim_kind='unattributed_activity' AND cleared_at IS NULL`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if err = store.ApplyObservationBatch(ctx, "gpu-provider", nil, nil, []ExternalClaim{claim(true)}); err != nil {
		t.Fatal(err)
	}
	if n := open(); n != 0 {
		t.Fatalf("the running attempt's memory in the VM was taken for unattributed activity (%d)", n)
	}
	if err = store.ApplyObservationBatch(ctx, "gpu-provider", nil, nil, []ExternalClaim{claim(false)}); err != nil {
		t.Fatal(err)
	}
	if n := open(); n != 1 {
		t.Fatalf("memory beyond the VM's was taken off (%d)", n)
	}
	if err = store.ClearClaim(ctx, "claim-gpu-0-unattributed"); err != nil {
		t.Fatal(err)
	}
	if err = store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	if err = store.ApplyObservationBatch(ctx, "gpu-provider", nil, nil, []ExternalClaim{claim(true)}); err != nil {
		t.Fatal(err)
	}
	if n := open(); n != 1 {
		t.Fatalf("the VM's memory after the attempt ended was taken off (%d)", n)
	}
	if err = store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err == nil {
		t.Fatal("the lease was released while the VM still held the GPU's memory")
	}
}

func TestAWorkerHeartbeatDoesNotWaitBehindTheWriterLock(t *testing.T) {
	store, _, launch := startCooperativeExecution(t, "heartbeat-unlocked")
	ctx := context.Background()
	holder, err := store.beginWrite(dbtx.WithHolder(ctx, "a long planning pass"))
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback()
	done := make(chan error, 1)
	go func() {
		done <- store.Heartbeat(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, json.RawMessage(`{"unit":"steps","current":3}`))
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a heartbeat waited behind the writer lock")
	}
	holder.Rollback()
	var progress string
	if err := store.db.QueryRowContext(ctx, `SELECT progress_json FROM attempts WHERE id=$1`, launch.Attempt.ID).Scan(&progress); err != nil || !strings.Contains(progress, `"current":3`) {
		t.Fatalf("progress %q %v", progress, err)
	}
	if err := store.Heartbeat(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch+1, nil); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("a heartbeat on a stale epoch: %v", err)
	}
}

func TestAHeartbeatAfterARevocationCommitsIsStaleAndRecordsNothing(t *testing.T) {
	store, _, launch := startCooperativeExecution(t, "heartbeat-revoked")
	ctx := context.Background()
	revoker, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer revoker.Rollback()
	if _, err = revoker.ExecContext(ctx, `SET TRANSACTION READ WRITE`); err != nil {
		t.Fatal(err)
	}
	if _, err = revoker.ExecContext(ctx, `UPDATE attempts SET state='lost' WHERE id=$1`, launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- store.Heartbeat(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, json.RawMessage(`{"unit":"steps","current":7}`))
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting int
		if err = store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'UPDATE attempts SET last_heartbeat_at%'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("the heartbeat did not wait for the revocation's row: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the heartbeat never waited for the revocation's row")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err = revoker.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = <-done; !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("a heartbeat over a revocation committed first: %v", err)
	}
	var progress string
	var history int
	if err = store.db.QueryRowContext(ctx, `SELECT COALESCE(progress_json,''),(SELECT COUNT(*) FROM attempt_progress WHERE attempt_id=$1 AND current=7) FROM attempts WHERE id=$1`, launch.Attempt.ID).Scan(&progress, &history); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(progress, `"current":7`) || history != 0 {
		t.Fatalf("a stale heartbeat recorded progress %q (%d history rows)", progress, history)
	}
}
