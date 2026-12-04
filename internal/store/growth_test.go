package store

import (
	"context"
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
	if w := c.wait(job.ID); w.Reason != "insufficient_disk" || !strings.Contains(w.Message, "8.0 GiB kept free for what runs there") {
		t.Fatalf("waits for %+v", w)
	}
	c.observe("a-disk", 100*gib, 40*gib)
	c.expectReserved("exec-a", job)
}
