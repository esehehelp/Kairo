package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func history(t *testing.T, store *Store, resourceID string, ago time.Duration, free int64) {
	t.Helper()
	at := time.Now().UTC().Add(-ago).Format(time.RFC3339Nano)
	if _, err := store.testExec(`INSERT INTO resource_history(resource_id,sampled_at,free_bytes,reserved) VALUES($1,$2::timestamptz,$3,0)`, resourceID, at, free); err != nil {
		t.Fatal(err)
	}
}

func TestAFilesystemsGrowthIsTheLargestFallOfItsFreeSpace(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	disk := "node-disk-D:"
	for _, s := range []struct {
		ago  time.Duration
		free int64
	}{{90 * time.Minute, 2000}, {50 * time.Minute, 900}, {40 * time.Minute, 950}, {30 * time.Minute, 700}, {20 * time.Minute, 800}, {10 * time.Minute, 750}} {
		history(t, store, disk, s.ago, s.free)
	}
	growths, err := data.DiskGrowthsTx(ctx, store.db, time.Now())
	if err != nil || growths[disk] != 250 {
		t.Fatalf("growths %v %v, want %s 250 (950 to 700)", growths, err, disk)
	}
	d := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"}
	if g, err := data.StoreGrowthTx(ctx, store.db, d, time.Now()); err != nil || g != 250 {
		t.Fatalf("store growth %d %v", g, err)
	}
	if leave, err := data.LeaveFreeTx(ctx, store.db, d, time.Now()); err != nil || leave != data.MinFetchHeadroom+250 {
		t.Fatalf("leave free %d %v", leave, err)
	}
	d.ReserveFreeBytes = 4 << 30
	if leave, err := data.LeaveFreeTx(ctx, store.db, d, time.Now()); err != nil || leave != 4<<30+250 {
		t.Fatalf("leave free with a reserve %d %v", leave, err)
	}
	d.Filesystem = "Q:"
	if g, err := data.StoreGrowthTx(ctx, store.db, d, time.Now()); err != nil || g != 0 {
		t.Fatalf("unknown filesystem's growth %d %v", g, err)
	}
}

func TestAFilesystemsGrowthIsReadAgainOnlyAfterAFewSecondsWhereItIsCached(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	disk := "node-disk-D:"
	history(t, store, disk, 50*time.Minute, 10_000)
	history(t, store, disk, 40*time.Minute, 9_000)
	d := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"}
	cached := store.WithGrowthCache(context.Background())
	growth := func(ctx context.Context) int64 {
		t.Helper()
		g, err := data.StoreGrowthTx(ctx, store.db, d, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		growths, err := data.DiskGrowthsTx(ctx, store.db, time.Now())
		if err != nil || growths[disk] != g {
			t.Fatalf("growths %v %v, store's %d", growths, err, g)
		}
		return g
	}
	if g := growth(cached); g != 1000 {
		t.Fatalf("growth %d", g)
	}
	history(t, store, disk, 30*time.Minute, 7_000)
	if g := growth(cached); g != 1000 {
		t.Fatalf("growth %d read again within %v", g, 5*time.Second)
	}
	if g := growth(context.Background()); g != 3000 {
		t.Fatalf("growth %d where it is not cached", g)
	}
}

func TestPlannerKeepsTheRoomWhatRunsWritesInto(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 100)
	c.observe("a-disk", 100*gib, 20*gib)
	history(t, c.store, "a-disk", 40*time.Minute, 30*gib)
	history(t, c.store, "a-disk", 20*time.Minute, 22*gib)
	history(t, c.store, "a-disk", 5*time.Minute, 23*gib)
	bench := planSpec("bench", "p2", 0, 1000, 1)
	bench.Capacity.Disks = []DiskRequest{{Filesystem: "/", ReserveBytes: 8 * gib}}
	job := c.submit(bench)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s into the room a run writes into", r.Execution.ClientRequestID)
	}
	if w := c.wait(job.ID); w.Reason != "insufficient_disk" || !strings.Contains(w.Message, "8.0 GiB kept free for what runs there") || !strings.Contains(w.Message, "expected to start in about 1h00m") {
		t.Fatalf("waits for %+v", w)
	}
	c.observe("a-disk", 100*gib, 40*gib)
	c.expectReserved("exec-a", job)
}

func TestAFilesystemsGrowthLeavesOutWhatKairoWroteThere(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	d := machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"}
	declareTestStore(t, store, d)
	ctx := context.Background()
	disk := "node-disk-D:"
	history(t, store, disk, 50*time.Minute, 10_000)
	history(t, store, disk, 10*time.Minute, 9_000)
	growth := func() int64 {
		t.Helper()
		growths, err := data.DiskGrowthsTx(ctx, store.db, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		g, err := data.StoreGrowthTx(ctx, store.db, d, time.Now())
		if err != nil || g != growths[disk] {
			t.Fatalf("store growth %d %v, filesystem's %d", g, err, growths[disk])
		}
		return g
	}
	if g := growth(); g != 1000 {
		t.Fatalf("raw growth %d", g)
	}
	insertPacked(t, store, "obj_pack", "executor", "d-scratch", "D:/kairo", strings.Repeat("ab", 32))
	recent := time.Now().UTC().Add(-20 * time.Minute).Format(time.RFC3339Nano)
	if _, err := store.testExec(`UPDATE data_objects SET pack_bytes=200,packed_at=$1 WHERE id='obj_pack'`, recent); err != nil {
		t.Fatal(err)
	}
	if g := growth(); g != 800 {
		t.Fatalf("growth with a pack made there %d", g)
	}
	insertPacked(t, store, "obj_old", "executor", "d-scratch", "D:/kairo", strings.Repeat("cd", 32))
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at) VALUES('obj_old','d-scratch','executor','D:/kairo','D:/kairo/in/obj_old','fetching',300,$1,$1)`, recent); err != nil {
		t.Fatal(err)
	}
	if g := growth(); g != 500 {
		t.Fatalf("growth with a fetch there %d", g)
	}
	launch := authorizeScratchTest(t, store, "writer")
	if _, err := store.testExec(`INSERT INTO lease_items(lease_id,kind,quantity,filesystem) VALUES($1,'disk',350,'D:')`, launch.Lease.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO attempt_usage(attempt_id,disk_written_bytes,observed_at) VALUES($1,5000,$2)`, launch.Attempt.ID, recent); err != nil {
		t.Fatal(err)
	}
	if g := growth(); g != 500 {
		t.Fatalf("growth with a run's bytes written but none held on the store %d", g)
	}
	if _, err := store.testExec(`INSERT INTO attempt_scratch(attempt_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at) VALUES($1,'d-scratch','executor','D:/kairo','D:/kairo/scratch/x','active',60,$2,$2)`, launch.Attempt.ID, recent); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO run_outputs(run_id,store_id,executor_id,root,path,state,last_attempt_id,bytes,created_at,updated_at) VALUES($1,'d-scratch','executor','D:/kairo','D:/kairo/out/x','active',$1,40,$2,$2)`, launch.Attempt.ID, recent); err != nil {
		t.Fatal(err)
	}
	if g := growth(); g != 400 {
		t.Fatalf("growth with a run holding less than its reservation on the store %d", g)
	}
	if _, err := store.testExec(`UPDATE attempt_scratch SET bytes=4000 WHERE attempt_id=$1`, launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	if g := growth(); g != 150 {
		t.Fatalf("growth with a run holding more than its reservation on the store %d", g)
	}
	if _, err := store.testExec(`UPDATE run_outputs SET store_id='elsewhere'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE attempt_scratch SET bytes=10 WHERE attempt_id=$1`, launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	held, err := data.AttemptStoreBytesTx(ctx, store.db, time.Now().Add(-time.Hour))
	if err != nil || held[launch.Attempt.ID]["d-scratch"] != 10 || held[launch.Attempt.ID]["elsewhere"] != 40 {
		t.Fatalf("held %v %v", held, err)
	}
	if g := growth(); g != 490 {
		t.Fatalf("growth with a run's output on another store %d", g)
	}
	if leave := data.PackLeaveFree(d); leave != data.MinFetchHeadroom {
		t.Fatalf("a pack leaves %d free", leave)
	}
}

func TestAThinPoolsGrowthLeavesOutWhatKairoWroteOnTheFilesystemsOnIt(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "/srv/kairo-volatile")
	addTestDisk(t, store, "node", "lvm-thin:pve/data")
	declareTestStore(t, store, machine.Store{ID: "v", Class: machine.StoreVolatile, Node: "node", Root: "/srv/kairo-volatile/kairo", Filesystem: "/srv/kairo-volatile"})
	ctx := context.Background()
	at := time.Now().UTC()
	total, free := int64(100_000), int64(50_000)
	if err := store.ApplyObservationBatch(ctx, "node-fs", nil, []Observation{{ResourceID: "node-disk-/srv/kairo-volatile", ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano),
		TotalBytes: &total, FreeBytes: &free, Evidence: json.RawMessage(`{"thin_pool":"pve/data"}`)}}, nil); err != nil {
		t.Fatal(err)
	}
	pool := "node-disk-lvm-thin:pve/data"
	history(t, store, pool, 50*time.Minute, 10_000)
	history(t, store, pool, 10*time.Minute, 8_000)
	insertPacked(t, store, "obj_pack", "executor", "v", "/srv/kairo-volatile/kairo", strings.Repeat("ab", 32))
	if _, err := store.testExec(`UPDATE data_objects SET pack_bytes=1500,packed_at=$1 WHERE id='obj_pack'`, at.Add(-20*time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	growths, err := data.DiskGrowthsTx(ctx, store.db, time.Now())
	if err != nil || growths[pool] != 500 {
		t.Fatalf("the thin pool's growth %v %v, want 500", growths, err)
	}
}

func TestAThinPoolsGrowthLeavesOutWhatItsContainerEngineGrewBy(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "lvm-thin:pve/data")
	ctx := context.Background()
	pool := "node-disk-lvm-thin:pve/data"
	history(t, store, pool, 50*time.Minute, 100_000)
	history(t, store, pool, 10*time.Minute, 60_000)
	now := time.Now().UTC()
	total := int64(200_000)
	for i, engine := range []int64{5_000, 9_000, 35_000, 30_000} {
		at := now.Add(time.Duration(i-40) * time.Minute)
		free := int64(100_000 - 10_000*i)
		if err := store.ApplyObservationBatch(ctx, "node-fs", nil, []Observation{{ResourceID: pool, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano),
			TotalBytes: &total, FreeBytes: &free, Evidence: json.RawMessage(fmt.Sprintf(`{"thin_pool":"pve/data","engine_bytes":%d}`, engine))}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	growths, err := data.DiskGrowthsTx(ctx, store.db, time.Now())
	if err != nil || growths[pool] != 40_000-25_000 {
		t.Fatalf("the pool's growth %v %v, want 15000 (40000 fallen, its engine 25000 more)", growths, err)
	}
}

func TestAStoresEngineGrowthIsLeftOutOfItsFilesystemAndItsThinPool(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "/srv/kairo-volatile")
	addTestDisk(t, store, "node", "lvm-thin:pve/data")
	declareTestStore(t, store, machine.Store{ID: "v", Class: machine.StoreVolatile, Node: "node", Root: "/srv/kairo-volatile/store", Filesystem: "/srv/kairo-volatile", Containers: true})
	ctx := context.Background()
	at := time.Now().UTC()
	total, free, seen := int64(100_000), int64(50_000), int64(90_000)
	if err := store.ApplyObservationBatch(ctx, "node-fs", nil, []Observation{{ResourceID: "node-disk-/srv/kairo-volatile", ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano),
		TotalBytes: &total, FreeBytes: &seen, Evidence: json.RawMessage(`{"thin_pool":"pve/data"}`)}}, nil); err != nil {
		t.Fatal(err)
	}
	fs, pool := "node-disk-/srv/kairo-volatile", "node-disk-lvm-thin:pve/data"
	for _, id := range []string{fs, pool} {
		history(t, store, id, 50*time.Minute, 100_000)
		history(t, store, id, 10*time.Minute, 90_000)
	}
	for _, engine := range []int64{1_000, 7_000, 4_000} {
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "v", ExecutorID: "executor", Root: "/srv/kairo-volatile/store", Usable: true, TotalBytes: &total, FreeBytes: &free, EngineBytes: engine}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	growths, err := data.DiskGrowthsTx(ctx, store.db, time.Now())
	if err != nil || growths[fs] != 10_000-3_000 || growths[pool] != 10_000-3_000 {
		t.Fatalf("growths %v %v, want 7000 on the filesystem and its pool", growths, err)
	}
	if _, err := store.testExec(`UPDATE store_engine_history SET sampled_at=sampled_at-interval '3 hours'`); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "v", ExecutorID: "executor", Root: "/srv/kairo-volatile/store", Usable: true, TotalBytes: &total, FreeBytes: &free, EngineBytes: 4_000}); err != nil {
		t.Fatal(err)
	}
	var kept int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM store_engine_history`).Scan(&kept); err != nil || kept != 1 {
		t.Fatalf("history kept %d rows %v", kept, err)
	}
}
