package main

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

func TestDataListPassesOutputFilters(t *testing.T) {
	f := newContractAPI()
	f.fallback = func(w http.ResponseWriter, r *http.Request) {
		writeJSONResponse(w, http.StatusOK, map[string]any{"objects": []store.DataObject{{ID: "obj_train", Kind: "output", State: "packed"}}})
	}
	server := f.serve(t)
	for _, mode := range [][]string{nil, {"--json"}} {
		args := append([]string{"data", "list", "--api", server.URL, "--project", "p", "--task", "train", "--execution", "exe_train", "--limit", "1"}, mode...)
		out, err := captureStdout(t, func() error { return run(args) })
		if err != nil || !strings.Contains(out, "obj_train") {
			t.Fatalf("list %v: %q %v", mode, out, err)
		}
		if len(mode) > 0 && !json.Valid([]byte(out)) {
			t.Fatalf("list --json: %q", out)
		}
	}
	want := "GET /api/data/objects?execution=exe_train&limit=1&project=p&task=train"
	if got := f.seen(); !slices.Equal(got, []string{want, want}) {
		t.Fatalf("requests: %v", got)
	}
}

func TestDataValuesPrintsScoresAndSimulation(t *testing.T) {
	f := newContractAPI()
	vLow := 6.0
	f.fallback = func(w http.ResponseWriter, r *http.Request) {
		writeJSONResponse(w, http.StatusOK, store.DataValuesResult{
			Policy: store.EvictionPolicyValue,
			Objects: []store.ValueScore{
				{ObjectID: "obj_leaf", Kind: store.EvictTemporal, StoreID: "s1", NodeID: "n1", Project: "ml", Task: "view", Bytes: 10 << 30, RegenSeconds: 60, DeltaSeconds: 60, ValuePerGiB: &vLow, Evictable: true},
				{ObjectID: "obj_pin", Kind: store.EvictTemporal, StoreID: "s1", NodeID: "n1", Project: "ml", Task: "embed", Bytes: 10 << 30, Evictable: false, ProtectedReason: "non-reproducible"},
			},
			Simulated: []store.ValueScore{
				{ObjectID: "obj_leaf", Kind: store.EvictTemporal, StoreID: "s1", NodeID: "n1", Project: "ml", Task: "view", Bytes: 10 << 30, RegenSeconds: 60, DeltaSeconds: 60, ValuePerGiB: &vLow, Evictable: true},
			},
		})
	}
	server := f.serve(t)
	out, err := captureStdout(t, func() error {
		return run([]string{"data", "values", "--api", server.URL, "--store", "s1", "--project", "ml", "--simulate-free", "10GiB"})
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"policy: value", "obj_leaf", "6.00", "protected: non-reproducible", "simulated sequential eviction (1 objects, 10 GiB)"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output lacks %q:\n%s", want, out)
		}
	}
	out, err = captureStdout(t, func() error {
		return run([]string{"data", "values", "--api", server.URL, "--store", "s1", "--project", "ml", "--simulate-free", "10GiB", "--json"})
	})
	if err != nil || !json.Valid([]byte(out)) {
		t.Fatalf("values --json: %q %v", out, err)
	}
	wantReq := "GET /api/data/values?project=ml&simulate_free=10737418240&store=s1"
	if got := f.seen(); !slices.Equal(got, []string{wantReq, wantReq}) {
		t.Fatalf("requests: %v", got)
	}
	if _, err := captureStdout(t, func() error {
		return run([]string{"data", "values", "--api", server.URL, "--simulate-free", "bogus"})
	}); err == nil {
		t.Fatal("expected error for invalid --simulate-free")
	}
}

func TestDataRoutesCLIPrintsSummaryAndJSON(t *testing.T) {
	f := newContractAPI()
	f.fallback = func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/data/routes" {
			http.NotFound(w, r)
			return
		}
		writeJSONResponse(w, http.StatusOK, store.DataRoutesResult{
			CASThresholdBytes:              64 << 20,
			ReleaseCheckpointWallsOnOutput: true,
			Summary: []store.RouteLaneSummary{
				{Lane: store.LaneCheckpointChain, Objects: 2, Bytes: 200 << 20, ReclaimableBytes: 200 << 20, CASObjects: 2, CASBytes: 200 << 20},
			},
			Objects: []store.DataRouteEntry{
				{ObjectID: "obj_snap1", Kind: store.ObjectRunSnapshot, Lifecycle: "durable", StoreID: "e-dur", Project: "ml", Task: "prep", Bytes: 100 << 20, Lane: store.LaneCheckpointChain, StorageFormat: "cas-blob", Action: "reclaim-temporal-snapshot", Reason: "run finished with temporal output", Reclaimable: true},
			},
		})
	}
	server := f.serve(t)
	out, err := captureStdout(t, func() error {
		return run([]string{"data", "routes", "--api", server.URL, "--project", "ml", "--lane", "checkpoint-chain"})
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"cas_threshold: 64 MiB", "checkpoint-chain", "obj_snap1", "reclaim-temporal-snapshot"} {
		if !strings.Contains(out, want) {
			t.Fatalf("routes output lacks %q:\n%s", want, out)
		}
	}
	out, err = captureStdout(t, func() error {
		return run([]string{"data", "routes", "--api", server.URL, "--json"})
	})
	if err != nil || !json.Valid([]byte(out)) {
		t.Fatalf("routes --json: %q %v", out, err)
	}
}

func TestDataForgetSaysWhatChangesAndConfirms(t *testing.T) {
	f := newContractAPI()
	var asked []store.ForgetRequest
	f.fallback = func(w http.ResponseWriter, r *http.Request) {
		var req store.ForgetRequest
		if r.URL.Path != "/api/data/forgets" || json.NewDecoder(r.Body).Decode(&req) != nil {
			http.NotFound(w, r)
			return
		}
		asked = append(asked, req)
		writeJSONResponse(w, http.StatusOK, store.ForgetResult{Store: req.Store, Nodes: []string{"pve1"}, Forgotten: req.Confirm,
			Objects: []store.ForgottenObject{
				{ObjectID: "obj_out", Kind: "output", Lifecycle: "temporal", StoreID: req.Store, Bytes: 2 << 30, State: "packed", NewState: "packed", Source: "present", NewSource: "evicted"},
				{ObjectID: "obj_snap", Kind: "run-snapshot", Lifecycle: "durable", StoreID: req.Store, State: "packing", NewState: "abandoned", Source: "present", NewSource: "deleted"},
				{ObjectID: "obj_lost", Kind: "output", Lifecycle: "durable", StoreID: req.Store, State: "packed", NewState: "packed", Source: "kept", NewSource: "deleted", Lost: true, Note: "no copy is left anywhere"},
			},
			Records: []store.ForgottenRecords{{Record: "placement", Change: "dropped", Count: 2}}})
	}
	server := f.serve(t)
	if _, err := captureStdout(t, func() error { return run([]string{"data", "forget", "--api", server.URL}) }); err == nil || !strings.Contains(err.Error(), "--store") {
		t.Fatalf("forget without --store: %v", err)
	}
	out, err := captureStdout(t, func() error { return run([]string{"data", "forget", "--api", server.URL, "--store", "pve1"}) })
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"obj_out", "present -> evicted", "packing -> abandoned", "no copy is left anywhere", "2 placement: dropped", "3 objects to settle", "1 with no copy left", "nothing changed"} {
		if !strings.Contains(out, want) {
			t.Fatalf("dry run lacks %q:\n%s", want, out)
		}
	}
	out, err = captureStdout(t, func() error {
		return run([]string{"data", "forget", "--api", server.URL, "--store", "pve1", "--confirm"})
	})
	if err != nil || !strings.Contains(out, "store pve1 forgotten (pve1): 3 objects settled") {
		t.Fatalf("confirmed: %q %v", out, err)
	}
	out, err = captureStdout(t, func() error { return run([]string{"data", "forget", "--api", server.URL, "--store", "pve1", "--json"}) })
	if err != nil || !json.Valid([]byte(out)) {
		t.Fatalf("--json: %q %v", out, err)
	}
	if len(asked) != 3 || asked[0] != (store.ForgetRequest{Store: "pve1"}) || asked[1] != (store.ForgetRequest{Store: "pve1", Confirm: true}) {
		t.Fatalf("requests %+v", asked)
	}
}

func TestDataFetchWaitPrintsPathsWhenReady(t *testing.T) {
	clock := useFakeClock(t, time.Now())
	f := newContractAPI()
	polls := 0
	f.fallback = func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/data/fetches":
			var req store.FetchRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Project != "p" || req.Node != "n" || !slices.Equal(req.Objects, []string{"obj_a"}) || !slices.Equal(req.Data, []string{"b"}) {
				t.Errorf("fetch request: %+v %v", req, err)
			}
			writeJSONResponse(w, http.StatusCreated, map[string]any{"objects": []store.FetchedObject{{ObjectID: "obj_b"}, {ObjectID: "obj_a", Ordered: true}}})
		case "/api/data/objects/obj_a/placement":
			polls++
			if polls == 1 {
				writeJSONResponse(w, http.StatusOK, store.PlacementStatus{State: "fetching"})
			} else {
				writeJSONResponse(w, http.StatusOK, store.PlacementStatus{State: "ready", Path: "/fast/inputs/obj_a"})
			}
		case "/api/data/objects/obj_b/placement":
			writeJSONResponse(w, http.StatusOK, store.PlacementStatus{State: "ready", Path: "D:/kairo/inputs/obj_b"})
		default:
			http.NotFound(w, r)
		}
	}
	server := f.serve(t)
	args := []string{"data", "fetch", "--api", server.URL, "--project", "p", "--node", "n", "--data", "b", "obj_a"}
	out, err := captureStdout(t, func() error { return run(args) })
	if err != nil || out != "obj_b: there or on its way already\nobj_a: ordered\n" || len(f.seen()) != 1 {
		t.Fatalf("fetch without wait: %q %v; requests %v", out, err, f.seen())
	}
	start := clock.now
	out, err = captureStdout(t, func() error { return run(append(args, "--wait")) })
	if err != nil || out != "obj_b: D:/kairo/inputs/obj_b\nobj_a: /fast/inputs/obj_a\n" || clock.now.Sub(start) != 2*time.Second {
		t.Fatalf("waiting fetch: %q %v; waited %s", out, err, clock.now.Sub(start))
	}
	if got := f.seen()[2:]; !slices.Equal(got, []string{
		"GET /api/data/objects/obj_b/placement?node=n", "GET /api/data/objects/obj_a/placement?node=n", "GET /api/data/objects/obj_a/placement?node=n",
	}) {
		t.Fatalf("placement polls: %v", got)
	}
}

func TestDataFetchWaitExitCodes(t *testing.T) {
	for _, tc := range []struct {
		state, problem string
		code           int
	}{
		{"fetching", "timed out", waitTimeout},
		{"failed", "there is no pack to fetch", 1},
		{"abandoned", "the object was abandoned", 1},
	} {
		t.Run(tc.state, func(t *testing.T) {
			f := newContractAPI()
			f.fallback = func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					writeJSONResponse(w, http.StatusCreated, map[string]any{"objects": []store.FetchedObject{{ObjectID: "obj_a", Ordered: true}}})
					return
				}
				writeJSONResponse(w, http.StatusOK, store.PlacementStatus{State: tc.state, Problem: tc.problem})
			}
			server := f.serve(t)
			args := []string{"data", "fetch", "--api", server.URL, "--project", "p", "--node", "n", "obj_a", "--wait"}
			if tc.code == waitTimeout {
				args = append(args, "--timeout", "25ms")
			}
			out, err := captureStdout(t, func() error { return run(args) })
			if err == nil || exitCode(err) != tc.code || !strings.Contains(err.Error(), tc.problem) || out != "" {
				t.Fatalf("waiting fetch: %q %v (exit %d)", out, err, exitCode(err))
			}
		})
	}
}

func TestMsysRewrittenPaths(t *testing.T) {
	t.Setenv("MSYSTEM", "MINGW64")
	for p, want := range map[string]bool{
		"C:/Program Files/Git/srv/kairo-import-smoke": true,
		`C:\Program Files\Git\root\data`:              true,
		"D:/work/example-app/local/nvme-datasets":     false,
		"F:/Strata-data":                              false,
		"/srv/models":                                 false,
	} {
		if got := msysRewritten(p); got != want {
			t.Fatalf("%s: %v, want %v", p, got, want)
		}
	}
	t.Setenv("MSYSTEM", "")
	if msysRewritten("C:/Program Files/Git/srv/x") {
		t.Fatal("outside Git Bash nothing is rewritten")
	}
}

func TestTaskCheckpointWaitPrintsTheRunSnapshotAndItsFiles(t *testing.T) {
	f := newContractAPI()
	f.fallback = func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/checkpoint"):
			writeJSONResponse(w, http.StatusOK, store.CheckpointResult{Commands: []string{"cmd_1"}})
		case r.URL.Path == "/api/commands/cmd_1":
			writeJSONResponse(w, http.StatusOK, store.Command{ID: "cmd_1", State: "checkpointed", Payload: json.RawMessage(`{"continuation_ref":"/kairo/output/checkpoints/step-14848.pt"}`),
				Snapshot: &store.CheckpointSnap{CommandID: "cmd_1", ObjectID: "obj_snap", Name: "run-snapshots/exe_x~14", State: "packed"}})
		case strings.HasSuffix(r.URL.Path, "/object-files"):
			writeJSONResponse(w, http.StatusOK, map[string]any{"object_id": "obj_snap", "files": []map[string]any{{"path": "best.pt", "bytes": 1 << 30, "sha256": strings.Repeat("ab", 32)}}})
		default:
			http.NotFound(w, r)
		}
	}
	server := f.serve(t)
	out, err := captureStdout(t, func() error {
		return run([]string{"task", "checkpoint", "--api", server.URL, "ja2en-conv", "train", "--wait"})
	})
	if err != nil || !strings.Contains(out, "checkpoint cmd_1 /kairo/output/checkpoints/step-14848.pt") || !strings.Contains(out, "snapshot obj_snap run-snapshots/exe_x~14") || !strings.Contains(out, "best.pt") {
		t.Fatalf("checkpoint --wait: %q %v", out, err)
	}
}

func TestTaskCheckpointWaitEndsWhenNoSnapshotIsComing(t *testing.T) {
	zero := int64(0)
	for _, c := range []struct {
		name    string
		command store.Command
		want    string
	}{
		{"an emptied snapshot", store.Command{ID: "cmd_1", State: "checkpointed", Payload: json.RawMessage(`{}`),
			Snapshot: &store.CheckpointSnap{ObjectID: "obj_snap", Name: "run-snapshots/exe_x~15", State: "packed", Files: &zero, Dropped: true}}, "no file changed since the run's previous snapshot"},
		{"an attempt that ended first", store.Command{ID: "cmd_1", State: "checkpointed", Payload: json.RawMessage(`{}`), AttemptEnded: true}, "the attempt ended before a run snapshot was ordered"},
	} {
		f := newContractAPI()
		f.fallback = func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/checkpoint"):
				writeJSONResponse(w, http.StatusOK, store.CheckpointResult{Commands: []string{"cmd_1"}})
			case r.URL.Path == "/api/commands/cmd_1":
				writeJSONResponse(w, http.StatusOK, c.command)
			default:
				http.NotFound(w, r)
			}
		}
		server := f.serve(t)
		started := time.Now()
		out, err := captureStdout(t, func() error {
			return run([]string{"task", "checkpoint", "--api", server.URL, "p", "train", "--wait", "--timeout", "1m"})
		})
		if err != nil || !strings.Contains(out, c.want) || time.Since(started) > 10*time.Second {
			t.Fatalf("%s: %q %v after %s", c.name, out, err, time.Since(started))
		}
	}
}
