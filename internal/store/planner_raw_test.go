package store

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"kairo/internal/orchestration"
	"kairo/internal/store/data"
)

func streamOf(url string, bytes int64) []orchestration.StreamDecl {
	return []orchestration.StreamDecl{{Name: "mix", Stream: orchestration.Stream{Sources: []orchestration.StreamSource{{Raw: "corpus", Weight: 1, Format: "jsonl.zst"}}},
		Files: map[string][]orchestration.RawFile{"corpus": {{Name: "part-0.jsonl.zst", URL: url, Size: bytes, SHA256: strings.Repeat("a", 64), SizeKnown: true}}}}}
}

func TestStreamFilesNotOnAStoreYetAreRoomTheirExecutionNeedsThere(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-a", NodeID: "a", Kind: "incus", Enabled: true, Attributes: json.RawMessage(`{"site":"a","pool":"all","runtime":"incus"}`)}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, c.store, "a", "exec-a")
	big := planSpec("big", "p1", 0)
	big.Streams, big.Image = streamOf("https://example.org/big", 600*gib), testImagePin
	waiting := c.submit(big)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s with more stream files to bring than the store has room for", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiting.ID); w.Reason != "insufficient_disk" || !strings.Contains(w.Message, "is kept for stream files not there yet (600.0 GiB of them this execution's)") {
		t.Fatalf("big waits for %+v", w)
	}
	if err := c.store.WithdrawExecution(c.ctx, waiting.ID); err != nil {
		t.Fatal(err)
	}
	small := planSpec("small", "p1", 0)
	small.Streams, small.Image = streamOf("https://example.org/small", 100*gib), testImagePin
	c.expectReserved("exec-a", c.submit(small))
	raws, err := data.LoadRawNeedsTx(c.ctx, c.store.db, streamOf("https://example.org/small", 100*gib), streamOf("https://example.org/other", 7*gib))
	if err != nil || raws.ToBring("a-scratch") != 100*gib || raws.ToBring("elsewhere") != 0 {
		t.Fatalf("to bring %d: %v", raws.ToBring("a-scratch"), err)
	}
	if got := raws.Missing("a-scratch", streamOf("https://example.org/small", 100*gib)); got != 0 {
		t.Fatalf("a file an execution leased there brings counted again: %d", got)
	}
	if got := raws.Missing("a-scratch", streamOf("https://example.org/other", 7*gib)); got != 7*gib {
		t.Fatalf("another file not there yet: %d", got)
	}
	if _, err := c.store.testExec(`DELETE FROM resource_history WHERE resource_id=$1`, "a-disk-/scratch-a"); err != nil {
		t.Fatal(err)
	}
	c.observe("a-disk-/scratch-a", 1000*gib, 500*gib)
	samples, err := c.store.HardwareSamples(c.ctx, time.Now().Add(-time.Hour), time.Now().Add(time.Minute), time.Hour, nil)
	if err != nil {
		t.Fatal(err)
	}
	var toBring float64
	for _, series := range samples.Series {
		if series.Kind == "disk" && slices.Contains(series.Resources, "a-disk-/scratch-a") {
			for _, v := range series.Metrics["raw_to_bring"] {
				if v != nil {
					toBring = max(toBring, *v)
				}
			}
		}
	}
	if toBring != float64(100*gib) {
		t.Fatalf("stream files to bring in the disk's history: %v", toBring)
	}
	job := planSpec("job", "p2", 0)
	job.Image = testImagePin
	job.Capacity.Disks = []DiskRequest{{ReserveBytes: 450 * gib}}
	held := c.submit(job)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s into the room kept for stream files", r.Execution.ClientRequestID)
	}
	if w := c.wait(held.ID); w.Reason != "insufficient_disk" || !strings.Contains(w.Message, "100.0 GiB more than it could evict is kept for stream files not there yet") {
		t.Fatalf("job waits for %+v", w)
	}
	if _, err := c.store.testExec(`INSERT INTO raw_placements(store_id,root,sha256,executor_id,bytes,state,created_at,last_used_at) VALUES('a-scratch','/scratch-a/kairo',$1,'exec-a',$2,'ready',$3,$3)`, strings.Repeat("a", 64), 100*gib, now()); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", held)
}
