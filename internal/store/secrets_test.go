package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"kairo/internal/orchestration"
	"kairo/internal/store/selectors"
)

func TestSecretsAreNeedsSetFromTheSpec(t *testing.T) {
	spec := schedulerExecutionSpec("sec")
	spec.ExecutorSelector = json.RawMessage(`{"labels":{},"secrets":["smuggled"]}`)
	plain, _, plainDigest, err := normalizeExecutionSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(plain.ExecutorSelector), "smuggled") {
		t.Fatalf("a caller's secrets kept: %s", plain.ExecutorSelector)
	}
	spec.Secrets = []string{"kinf-router"}
	if _, _, _, err := normalizeExecutionSpec(spec); err == nil || !strings.Contains(err.Error(), "image") {
		t.Fatalf("secrets without an image: %v", err)
	}
	spec.Image = testImagePin
	in, _, inDigest, err := normalizeExecutionSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	if got := selectors.Secrets(in.ExecutorSelector); len(got) != 1 || got[0] != "kinf-router" || inDigest == plainDigest {
		t.Fatalf("selector %s", in.ExecutorSelector)
	}
	spec.Secrets = []string{"Bad"}
	if _, _, _, err := normalizeExecutionSpec(spec); err == nil {
		t.Fatal("a bad secret name accepted")
	}
}

func TestATaskNeedingASecretRunsWhereItIs(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	for _, e := range []Executor{
		{ID: "bare", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"runtime":"incus","secrets":"other"}`), Enabled: true},
		{ID: "keyed", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"runtime":"incus","secrets":"kinf-router,other"}`), Enabled: true},
	} {
		if err := store.UpsertExecutor(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	usableScratch(t, store, "node", "keyed")
	body := "schema_version = 1\n[project]\nname = \"keyed\"\n[images.py]\nref = \"python:3.12\"\n" +
		"[[tasks]]\nname = \"router\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"python\", \"-V\"]\ncwd = \"/\"\nimage = \"py\"\nsecrets = [\"kinf-router\"]\n"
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
	if r, err := store.ReserveNext(ctx, "bare"); err != nil || r != nil {
		t.Fatalf("an executor without the secret took it: %+v %v", r, err)
	}
	reservation, err := store.ReserveNext(ctx, "keyed")
	if err != nil || reservation == nil {
		t.Fatalf("reserve where the secret is: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if got := selectors.Secrets(launch.Execution.ExecutorSelector); len(got) != 1 || got[0] != "kinf-router" {
		t.Fatalf("launch selector %s", launch.Execution.ExecutorSelector)
	}
}
