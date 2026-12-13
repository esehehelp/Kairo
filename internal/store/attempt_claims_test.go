package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func processClaim(resourceID, identity, attemptID string, ancestors ...string) ExternalClaim {
	return ExternalClaim{ID: "claim-" + resourceID + "-process-" + identity, ResourceID: resourceID, ClaimKind: "external_process", ProcessIdentity: &identity, AttemptID: attemptID, Ancestors: ancestors}
}

func processPoll(t *testing.T, store *Store, providerID, nodeID, resourceID, uuid string, claims ...ExternalClaim) {
	t.Helper()
	time.Sleep(2 * time.Millisecond)
	stamp := time.Now().UTC()
	total, free := int64(24<<30), int64(20<<30)
	resources := []ResourceInstance{{ID: resourceID, NodeID: nodeID, ProviderID: providerID, Kind: "gpu", StableIdentity: uuid, Binding: json.RawMessage(`{}`)}}
	observations := []Observation{{ResourceID: resourceID, ObservedAt: stamp.Format(time.RFC3339Nano), ValidUntil: stamp.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}}
	if err := store.ApplyObservationBatch(context.Background(), providerID, resources, observations, claims); err != nil {
		t.Fatal(err)
	}
}

func claimIdentities(t *testing.T, store *Store) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, c := range openClaims(t, store) {
		out[*c.ProcessIdentity] = c.ResourceID
	}
	return out
}

func TestClaimFirstObservedAtTracksTheCurrentEpisode(t *testing.T) {
	for _, batch := range []bool{true, false} {
		name := "ObserveClaim"
		if batch {
			name = "ApplyObservationBatch"
		}
		t.Run(name, func(t *testing.T) {
			store := openCoordinationStore(t)
			setupSchedulerInventory(t, store)
			ctx := context.Background()
			claim := ExternalClaim{ID: "claim-gpu-0-unattributed", ResourceID: "gpu-0", ClaimKind: "unattributed_activity"}
			observe := func(at, wantFirst string) {
				t.Helper()
				claim.FirstObservedAt, claim.LastObservedAt = at, at
				if batch {
					processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0", claim)
				} else if err := store.ObserveClaim(ctx, claim); err != nil {
					t.Fatal(err)
				}
				got := openClaims(t, store)
				if len(got) != 1 || got[0].ID != claim.ID || got[0].FirstObservedAt != wantFirst || got[0].LastObservedAt != at {
					t.Fatalf("claims: %+v, want first %s and last %s", got, wantFirst, at)
				}
			}
			first, again := "2026-10-25T21:26:00Z", "2026-11-21T10:00:00Z"
			observe(first, first)
			observe("2026-10-25T21:27:00Z", first)
			if batch {
				processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0")
			} else if err := store.ClearClaim(ctx, claim.ID); err != nil {
				t.Fatal(err)
			}
			if got := openClaims(t, store); len(got) != 0 {
				t.Fatalf("claim not cleared: %+v", got)
			}
			observe(again, again)
			observe("2026-11-21T10:01:00Z", again)
		})
	}
}

func TestTheLeaseHoldersProcessTreeIsNotAClaim(t *testing.T) {
	store, _, launch := startCooperativeExecution(t, "process-tree")
	processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0",
		processClaim("gpu-0", "launcher:100", ""),
		processClaim("gpu-0", "maya:101", "", "launcher:100"),
		processClaim("gpu-0", "render:102", "", "maya:101", "launcher:100"),
		processClaim("gpu-0", "daemon:103", launch.Attempt.ID, "init:1"),
		processClaim("gpu-0", "foreign:104", ""),
		processClaim("gpu-0", "foreign:105", "", "shell:9"),
	)
	got := claimIdentities(t, store)
	if len(got) != 2 || got["foreign:104"] != "gpu-0" || got["foreign:105"] != "gpu-0" {
		t.Fatalf("claims: %+v", got)
	}
	processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0", processClaim("gpu-0", "maya:101", "", "launcher:100"))
	if got = claimIdentities(t, store); len(got) != 0 {
		t.Fatalf("claims: %+v", got)
	}
	if _, err := store.testExec(`UPDATE attempts SET state='quiescing' WHERE id=$1`, launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0", processClaim("gpu-0", "maya:101", "", "launcher:100"))
	if got = claimIdentities(t, store); len(got) != 0 {
		t.Fatalf("claims of a quiescing attempt: %+v", got)
	}
}

func TestAProcessOfAnotherAttemptStaysAClaim(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-1", NodeID: "node", ProviderID: "gpu-provider", Kind: "gpu", StableIdentity: "GPU-1", Binding: json.RawMessage(`{"index":1}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO machine_gpus(uuid,node_id,declared_at) VALUES('GPU-1','node',$1)`, now()); err != nil {
		t.Fatal(err)
	}
	processPoll(t, store, "gpu-provider", "node", "gpu-1", "GPU-1")
	launches := map[string]*Launch{}
	for _, request := range []string{"first", "second"} {
		if _, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec(request)); err != nil {
			t.Fatal(err)
		}
		reservation, err := store.ReserveNext(ctx, "executor")
		if err != nil || reservation == nil || len(reservation.Resources) != 1 {
			t.Fatalf("reserve: %+v %v", reservation, err)
		}
		if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
			t.Fatal(err)
		}
		launch, err := store.AuthorizeLaunch(ctx, reservation)
		if err != nil {
			t.Fatal(err)
		}
		gpu := reservation.Resources[0].ID
		if err = store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 100, gpu+":launcher"); err != nil {
			t.Fatal(err)
		}
		launches[gpu] = launch
	}
	other := launches["gpu-1"]
	if launches["gpu-0"] == nil || other == nil {
		t.Fatalf("leases: %+v", launches)
	}
	for _, gpu := range []string{"gpu-0", "gpu-1"} {
		processPoll(t, store, "gpu-provider", "node", gpu, "GPU-"+gpu[len("gpu-"):],
			processClaim(gpu, "child:10", "", "gpu-1:launcher"),
			processClaim(gpu, "env:11", other.Attempt.ID),
		)
	}
	got := claimIdentities(t, store)
	if len(got) != 2 || got["child:10"] != "gpu-0" || got["env:11"] != "gpu-0" {
		t.Fatalf("claims: %+v", got)
	}
}

func TestADescendantOutlivingItsAttemptKeepsTheLease(t *testing.T) {
	store, _, launch := startCooperativeExecution(t, "outliving-descendant")
	ctx := context.Background()
	epoch := launch.Lease.CoordinationEpoch
	descendants := func() []ExternalClaim {
		return []ExternalClaim{processClaim("gpu-0", "maya:101", "", "launcher:100"), processClaim("gpu-0", "orphan:102", launch.Attempt.ID)}
	}
	processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0", descendants()...)
	if got := claimIdentities(t, store); len(got) != 0 {
		t.Fatalf("claims while the attempt runs: %+v", got)
	}
	if err := store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0", descendants()...)
	if got := claimIdentities(t, store); len(got) != 2 {
		t.Fatalf("claims after the attempt exited: %+v", got)
	}
	if err := store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err == nil {
		t.Fatal("lease released while a descendant of its attempt still uses the GPU")
	}
	var leaseState string
	if err := store.db.QueryRow(`SELECT state FROM leases WHERE id=$1`, launch.Lease.ID).Scan(&leaseState); err != nil || leaseState != "releasing" {
		t.Fatalf("lease state %q, %v", leaseState, err)
	}
	processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0")
	if err := store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
}

func TestActivityNoProcessExplainsDoesNotKeepTheLeaseOfAnExitedContainer(t *testing.T) {
	for _, c := range []struct {
		name     string
		image    string
		quiesces bool
	}{{"container", "ghcr.io/x/y@sha256:" + strings.Repeat("0", 64), true}, {"process", "", false}} {
		t.Run(c.name, func(t *testing.T) {
			store, execution, launch := startCooperativeExecution(t, "unattributed-"+c.name)
			ctx := context.Background()
			epoch := launch.Lease.CoordinationEpoch
			if _, err := store.testExec(`UPDATE execution_requests SET image_ref=NULLIF($1,'') WHERE id=$2`, c.image, execution.ID); err != nil {
				t.Fatal(err)
			}
			if err := store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 0, ""); err != nil {
				t.Fatal(err)
			}
			processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0", ExternalClaim{ID: "claim-gpu-0-unattributed", ResourceID: "gpu-0", ClaimKind: "unattributed_activity",
				Evidence: json.RawMessage(`{"reason":"significant_vram_without_attributed_process"}`)})
			err := store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch)
			if (err == nil) != c.quiesces {
				t.Fatalf("quiesced with VRAM no process explains: %v, want %v", err, c.quiesces)
			}
			var leaseState string
			if err := store.db.QueryRow(`SELECT state FROM leases WHERE id=$1`, launch.Lease.ID).Scan(&leaseState); err != nil || (leaseState == "released") != c.quiesces {
				t.Fatalf("lease %q, %v", leaseState, err)
			}
			if got := openClaims(t, store); len(got) != 1 {
				t.Fatalf("the claim went with the lease: %+v", got)
			}
		})
	}
}

func TestTheLeaseHoldersProcessSeenOnAnotherNodesRowIsNotAClaim(t *testing.T) {
	store := openCoordinationStore(t)
	setupSharedGPU(t, store)
	launch := startShared(t, store, "on-a", "a")
	processPoll(t, store, "b-gpu", "b", "gpu-GPU-S", "GPU-S",
		processClaim("gpu-GPU-S", "a:4321:start:1", ""),
		processClaim("gpu-GPU-S", "child:4322", "", "a:4321:start:1"),
		processClaim("gpu-GPU-S", "env:4323", launch.Attempt.ID),
		processClaim("gpu-GPU-S", "foreign:77", ""),
	)
	got := claimIdentities(t, store)
	if len(got) != 1 || got["foreign:77"] != "gpu-GPU-S@b" {
		t.Fatalf("claims: %+v", got)
	}
}

func TestAClaimIdOfAnotherResourceIsNotTakenOver(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertNode(ctx, Node{ID: "node2", Name: "node2", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertProvider(ctx, "gpu-provider-2", "node2", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	declareTestGPU(t, store, "GPU-9", "node2")
	identity := "foreign:104"
	claim := func(resourceID string) ExternalClaim {
		return ExternalClaim{ID: "clm-shared", ResourceID: resourceID, ClaimKind: "external_process", ProcessIdentity: &identity}
	}
	processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0", claim("gpu-0"))
	processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0")
	processPoll(t, store, "gpu-provider-2", "node2", "gpu-9", "GPU-9", claim("gpu-9"))
	for _, c := range openClaims(t, store) {
		if c.ID == "clm-shared" {
			t.Fatalf("another node's cleared claim brought back: %+v", c)
		}
	}
	var resource string
	var cleared *string
	if err := store.db.QueryRowContext(ctx, `SELECT resource_id,cleared_at FROM external_claims WHERE id='clm-shared'`).Scan(&resource, &cleared); err != nil || resource != "gpu-0" || cleared == nil {
		t.Fatalf("claim now on %s, cleared %v: %v", resource, cleared, err)
	}
}

func TestAnObservationWhoseProcessesWereNotReadLeavesTheClaimsAsTheyWere(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0", processClaim("gpu-0", "pid:7:start:1", ""))
	stamp := time.Now().UTC()
	total, free := int64(24<<30), int64(2<<30)
	resources := []ResourceInstance{{ID: "gpu-0", NodeID: "node", ProviderID: "gpu-provider", Kind: "gpu", StableIdentity: "GPU-0", Binding: json.RawMessage(`{}`)}}
	unread := []Observation{{ResourceID: "gpu-0", ObservedAt: stamp.Format(time.RFC3339Nano), ValidUntil: stamp.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free,
		Evidence: json.RawMessage(`{"source":"nvidia-smi","processes":"unknown","processes_error":"nvidia-smi pmon: exit status 9"}`)}}
	if err := store.ApplyObservationBatch(ctx, "gpu-provider", resources, unread, nil); err != nil {
		t.Fatal(err)
	}
	if got := openClaims(t, store); len(got) != 1 {
		t.Fatalf("a claim cleared by an observation that did not read the processes: %+v", got)
	}
	status, err := store.ListResourceStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var shown bool
	for _, r := range status {
		if r.ID == "gpu-0" {
			shown = r.ProcessesUnknown && r.DerivedState == "conflicted"
		}
	}
	if !shown {
		t.Fatalf("not shown as processes unknown: %+v", status)
	}
	processPoll(t, store, "gpu-provider", "node", "gpu-0", "GPU-0")
	if got := openClaims(t, store); len(got) != 0 {
		t.Fatalf("a claim kept once the processes were read again without it: %+v", got)
	}
	if status, err = store.ListResourceStatus(ctx); err != nil {
		t.Fatal(err)
	}
	for _, r := range status {
		if r.ID == "gpu-0" && r.ProcessesUnknown {
			t.Fatal("still shown as processes unknown once read")
		}
	}
}
