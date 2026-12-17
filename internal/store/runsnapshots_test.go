package store

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"kairo/internal/id"
	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestARunningRunsOutputIsSnapshotted(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	declareTestStore(t, store,
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "d-durable", Class: machine.StoreDurable, Node: "node", Root: "D:/durable", Filesystem: "D:"},
	)
	launch := authorizeScratchTest(t, store, "snap")
	if err := store.RecordRunOutput(ctx, outputOf(launch, "d-scratch")); err != nil {
		t.Fatal(err)
	}
	if err := store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	snapshots := func() []data.PackOrder {
		t.Helper()
		orders, err := store.PacksToMake(ctx, "executor")
		if err != nil {
			t.Fatal(err)
		}
		var out []data.PackOrder
		for _, o := range orders {
			if o.Kind == data.ObjectRunSnapshot {
				out = append(out, o)
			}
		}
		return out
	}
	if got := snapshots(); len(got) != 0 {
		t.Fatalf("snapshots with the policy off: %+v", got)
	}
	store.SetDataPolicy(data.DataPolicy{RunSnapshotInterval: time.Hour})
	if got := snapshots(); len(got) != 0 {
		t.Fatalf("a run just started was snapshotted: %+v", got)
	}
	old := time.Now().Add(-2 * time.Hour).In(time.FixedZone("", 12*3600)).Format(time.RFC3339Nano)
	if _, err := store.testExec(`UPDATE run_outputs SET created_at=$1 WHERE run_id=$2`, old, launch.RunID); err != nil {
		t.Fatal(err)
	}
	got := snapshots()
	if len(got) != 1 || got[0].SourceID != launch.RunID+"~1" || got[0].Since != "" || got[0].Path != "D:/kairo/outputs/"+launch.RunID {
		t.Fatalf("first snapshot %+v", got)
	}
	first := got[0]
	if again := snapshots(); len(again) != 1 || again[0].ObjectID != first.ObjectID {
		t.Fatalf("a second snapshot while one is packing: %+v", again)
	}
	sha := strings.Repeat("ab", 32)
	recordPack := func(o data.PackOrder) {
		t.Helper()
		if err := store.RecordPack(ctx, data.PackMade{ObjectID: o.ObjectID, ExecutorID: "executor", PackPath: "D:/kairo/packs/" + o.ObjectID + ".tar.zst",
			ManifestPath: "D:/kairo/packs/" + o.ObjectID + ".tar.zst.files.tsv", PackBytes: 100, ContentBytes: 50, Files: 1, PackSHA256: sha, ManifestSHA256: sha, PresentListed: true}); err != nil {
			t.Fatal(err)
		}
	}
	recordPack(first)
	var listed bool
	if err := store.db.QueryRow(`SELECT present_listed FROM data_objects WHERE id=$1`, first.ObjectID).Scan(&listed); err != nil || !listed {
		t.Fatalf("a snapshot's present list not recorded: %v %v", listed, err)
	}
	if got = snapshots(); len(got) != 0 {
		t.Fatalf("snapshotted again within the interval: %+v", got)
	}
	firstAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	since := firstAt.Format(time.RFC3339Nano)
	if _, err := store.testExec(`UPDATE data_objects SET created_at=$1 WHERE id=$2`, since, first.ObjectID); err != nil {
		t.Fatal(err)
	}
	stamp := firstAt.Add(500 * time.Millisecond).Format(time.RFC3339Nano)
	commandID := id.New("cmd")
	if _, err := store.testExec(`INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at)
		VALUES($1,$2,$3,$4,$5,'checkpoint','operator_checkpoint','test','checkpointed',$6,$6)`,
		commandID, launch.Execution.ID, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, stamp); err != nil {
		t.Fatal(err)
	}
	got = snapshots()
	if len(got) != 1 || got[0].SourceID != launch.RunID+"~2" || got[0].Since != since || got[0].Previous != first.ObjectID || first.Previous != "" {
		t.Fatalf("after a checkpoint %+v", got)
	}
	if data.RunOfSnapshot(got[0].SourceID) != launch.RunID {
		t.Fatalf("run of %s", got[0].SourceID)
	}
	second := got[0]
	checkpointOf := func(objectID string) string {
		t.Helper()
		var command sql.NullString
		if err := store.db.QueryRow(`SELECT checkpoint_command_id FROM data_objects WHERE id=$1`, objectID).Scan(&command); err != nil {
			t.Fatal(err)
		}
		return command.String
	}
	if got, want := checkpointOf(second.ObjectID), commandID; got != want {
		t.Fatalf("the checkpoint's snapshot names command %q, want %q", got, want)
	}
	if got := checkpointOf(first.ObjectID); got != "" {
		t.Fatalf("a periodic snapshot names command %q", got)
	}
	recordPack(second)
	if _, err := store.testExec(`UPDATE data_objects SET created_at=$1 WHERE id=$2`, firstAt.Add(750*time.Millisecond).Format(time.RFC3339Nano), second.ObjectID); err != nil {
		t.Fatal(err)
	}
	if got = snapshots(); len(got) != 0 {
		t.Fatalf("snapshotted again for a checkpoint already covered: %+v", got)
	}
	if err := store.SettleDeletion(ctx, data.ObjectDeletion{ObjectID: first.ObjectID, ExecutorID: "executor", State: data.SourceDeleting}); err == nil {
		t.Fatal("a run snapshot's directory was claimed for deletion")
	}
}
