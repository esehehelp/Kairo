package store

import (
	"context"
	"strings"
	"testing"
)

func TestADatabaseCheckRaisesAndClearsItsAlert(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	var path string
	if err := store.db.QueryRow(`SELECT pg_relation_filepath('nodes')`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	alerts := func() []ControlAlert {
		t.Helper()
		a, err := store.ControlAlerts(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var out []ControlAlert
		for _, x := range a {
			if x.Kind == AlertDatabaseIntegrity {
				out = append(out, x)
			}
		}
		return out
	}
	clean := DatabaseCheck{NodeID: "db-host", CheckedAt: "2026-12-03T00:00:00Z", AmcheckOK: true, Files: 10}
	if r, err := store.RecordDatabaseCheck(ctx, clean); err != nil || r.Alert != "" || len(alerts()) != 0 {
		t.Fatalf("a clean check: %+v %v %+v", r, err, alerts())
	}
	latent := clean
	latent.ZeroPages = []DatabaseZeroPages{{File: path, Pages: []int64{0}, FilePages: 1}, {File: path + ".bad", Pages: []int64{3}, FilePages: 4}}
	r, err := store.RecordDatabaseCheck(ctx, latent)
	if err != nil || len(r.Latent) != 1 || r.Latent[0].Relation != "nodes" || r.Latent[0].Page != 0 || r.Latent[0].Rows < 1 || !strings.Contains(r.Alert, "zero on disk") {
		t.Fatalf("a page with rows zero on disk: %+v %v", r, err)
	}
	if a := alerts(); len(a) != 1 || a[0].NodeID != "db-host" || !strings.Contains(a[0].Message, "nodes") {
		t.Fatalf("alerts %+v", a)
	}
	broken := clean
	broken.AmcheckOK, broken.Amcheck = false, "heap table \"kairo.public.source_snapshots\", block 8472:\n    toast value 81921 chunk 1 not found\n"
	if r, err = store.RecordDatabaseCheck(ctx, broken); err != nil || !strings.Contains(r.Alert, "toast value 81921") {
		t.Fatalf("amcheck's problems: %+v %v", r, err)
	}
	if a := alerts(); len(a) != 1 || !strings.Contains(a[0].Message, "pg_amcheck") {
		t.Fatalf("alert not replaced: %+v", a)
	}
	empty := clean
	if _, err := store.testExec(`CREATE TABLE zero_test(x int)`); err != nil {
		t.Fatal(err)
	}
	var emptyPath string
	if err := store.db.QueryRow(`SELECT pg_relation_filepath('zero_test')`).Scan(&emptyPath); err != nil {
		t.Fatal(err)
	}
	empty.ZeroPages = []DatabaseZeroPages{{File: emptyPath, Pages: []int64{5}, FilePages: 9}}
	if r, err = store.RecordDatabaseCheck(ctx, empty); err != nil || r.Alert != "" || r.EmptyZero != 1 || len(alerts()) != 0 {
		t.Fatalf("a zero page read as no rows clears it: %+v %v %+v", r, err, alerts())
	}
	var kept int
	if err := store.db.QueryRow(`SELECT count(*) FROM database_checks`).Scan(&kept); err != nil || kept != 4 {
		t.Fatalf("%d checks kept: %v", kept, err)
	}
}
