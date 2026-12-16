package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"kairo/internal/loader"
	"kairo/internal/orchestration"
	"kairo/internal/store/data"
)

func launchWithTwoStreams(t *testing.T) (*Store, *Launch) {
	t.Helper()
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "ctr", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"environment":"wsl2","runtime":"incus"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, store, "node", "ctr")
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "ram", NodeID: "node", ProviderID: "gpu-provider", Kind: "ram", StableIdentity: "physical-memory", Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	total, free := int64(64<<30), int64(40<<30)
	observed := time.Now().UTC()
	if err := store.RecordObservation(ctx, Observation{ResourceID: "ram", ObservedAt: observed.Format(time.RFC3339Nano), ValidUntil: observed.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	stream := "sources = [ { raw = \"corpus\", format = \"jsonl.zst\", field = \"text\" } ]\nshuffle = { seed = 9, block = 64 }\nmemory_bytes = 268435456\n"
	body := "schema_version = 1\n[project]\nname = \"streamed\"\n[images.py]\nref = \"python:3.12\"\n" +
		"[raws.corpus]\nurls = [\"https://example.org/corpus/part-0.jsonl.zst\"]\n" +
		"[streams.mix-1]\n" + stream + "[streams.mix-2]\n" + stream +
		"[[tasks]]\nname = \"train\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"python\", \"-V\"]\ncwd = \"/\"\nimage = \"py\"\nstreams = [\"mix-1\", \"mix-2\"]\nstream_records = { mix-1 = 1000, mix-2 = 1000 }\n" +
		"[tasks.execution.executor]\nlabels = { environment = \"wsl2\" }\n"
	v := projectSpec(t, body)
	v.Manifest.ImagePins = map[string]string{"py": testImagePin}
	v, err := orchestration.Normalize(v.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, v); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "ctr")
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
	return store, launch
}

func readingAt(epoch int64) loader.Status {
	return loader.Status{World: 1, Ranks: []loader.RankStatus{{Rank: 0, Reading: []loader.SourceAt{{Source: "corpus", Epoch: epoch}}}}}
}

func streamEpochsTold(t *testing.T, store *Store, attemptID string) map[string]int {
	t.Helper()
	events, err := store.ListEvents(context.Background(), EventFilter{Limit: 10000})
	if err != nil {
		t.Fatal(err)
	}
	told := map[string]int{}
	for _, e := range events {
		var p struct {
			Stream string
			Epoch  int64
		}
		if e.EventType == "stream_epoch" && e.AggregateID == attemptID && json.Unmarshal(e.Payload, &p) == nil {
			told[fmt.Sprintf("%s@%d", p.Stream, p.Epoch)]++
		}
	}
	return told
}

func storedEpoch(t *testing.T, store *Store, attemptID, stream string) int64 {
	t.Helper()
	var body string
	if err := store.db.QueryRow(`SELECT status_json FROM attempt_streams WHERE attempt_id=$1 AND stream=$2`, attemptID, stream).Scan(&body); err != nil {
		t.Fatal(err)
	}
	var st loader.Status
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		t.Fatal(err)
	}
	return data.SourceEpochs(st)["corpus"]
}

func TestAStreamReportBehindTheOneStoredLowersNoEpoch(t *testing.T) {
	store, launch := launchWithTwoStreams(t)
	ctx := context.Background()
	report := func(epoch int64) {
		t.Helper()
		if err := store.RecordAttemptStreams(ctx, launch.Attempt.ID, []data.AttemptStream{{Stream: "mix-1", Status: readingAt(epoch)}}); err != nil {
			t.Fatal(err)
		}
	}
	report(1)
	report(0)
	if got := storedEpoch(t, store, launch.Attempt.ID, "mix-1"); got != 1 {
		t.Fatalf("a report at epoch 0 after one at 1 left epoch %d stored", got)
	}
	report(1)
	report(2)
	if told := streamEpochsTold(t, store, launch.Attempt.ID); told["mix-1@1"] != 1 || told["mix-1@2"] != 1 {
		t.Fatalf("epochs told %v, want 1 and 2 once each", told)
	}
}

func TestOverlappingStreamReportsOfOneAttemptNeitherDeadlockNorTellAnEpochTwice(t *testing.T) {
	store, launch := launchWithTwoStreams(t)
	ctx := context.Background()
	const reports = 24
	var wg sync.WaitGroup
	errs := make(chan error, reports)
	for i := range reports {
		epoch := int64(i % 4)
		order := []string{"mix-1", "mix-2"}
		if i%2 == 1 {
			order = []string{"mix-2", "mix-1"}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			var streams []data.AttemptStream
			for _, name := range order {
				streams = append(streams, data.AttemptStream{Stream: name, Status: readingAt(epoch)})
			}
			if err := store.RecordAttemptStreams(ctx, launch.Attempt.ID, streams); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("an overlapping report: %v", err)
	}
	told := streamEpochsTold(t, store, launch.Attempt.ID)
	for _, stream := range []string{"mix-1", "mix-2"} {
		if got := storedEpoch(t, store, launch.Attempt.ID, stream); got != 3 {
			t.Fatalf("%s: epoch %d stored after reports up to 3", stream, got)
		}
		if told[stream+"@3"] != 1 {
			t.Fatalf("%s: epoch 3 told %d times: %v", stream, told[stream+"@3"], told)
		}
	}
	for key, n := range told {
		if n != 1 {
			t.Fatalf("%s told %d times: %v", key, n, told)
		}
	}
}
