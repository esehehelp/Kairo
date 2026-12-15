package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"kairo/internal/orchestration"
	"kairo/internal/store/selectors"
)

func TestDaemonSecretsAreSealedAndScoped(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	files := map[string][]byte{"key": []byte("plain-secret-value")}
	if _, err := store.PutSecret(ctx, "kinf-router", []string{"keyed"}, files, "admin"); !errors.Is(err, ErrSecret) || !strings.Contains(err.Error(), "secrets_key_file") {
		t.Fatalf("sealed without a key: %v", err)
	}
	store.SetSecretKey(bytes.Repeat([]byte{7}, 32))
	for _, bad := range []struct {
		name     string
		projects []string
		files    map[string][]byte
	}{
		{"Bad", []string{"keyed"}, files},
		{"kinf-router", nil, files},
		{"kinf-router", []string{"keyed"}, nil},
		{"kinf-router", []string{"keyed"}, map[string][]byte{"../key": []byte("x")}},
		{"kinf-router", []string{"keyed"}, map[string][]byte{"a//key": []byte("x")}},
		{"kinf-router", []string{"keyed"}, map[string][]byte{"/key": []byte("x")}},
		{"kinf-router", []string{"keyed"}, map[string][]byte{"a/b/c/d/key": []byte("x")}},
		{"kinf-router", []string{"keyed"}, map[string][]byte{"key": make([]byte, secretBytesMax+1)}},
	} {
		if _, err := store.PutSecret(ctx, bad.name, bad.projects, bad.files, "admin"); err == nil {
			t.Fatalf("accepted %s %v %d files", bad.name, bad.projects, len(bad.files))
		}
	}
	sec, err := store.PutSecret(ctx, "kinf-router", []string{" keyed ", "other", "keyed"}, files, "admin")
	if err != nil {
		t.Fatal(err)
	}
	if sec.Files != 1 || sec.Bytes != int64(len(files["key"])) || strings.Join(sec.Projects, ",") != "keyed,other" || sec.UpdatedBy != "admin" {
		t.Fatalf("secret %+v", sec)
	}
	var sealed string
	if err := store.db.QueryRowContext(ctx, `SELECT sealed FROM secrets WHERE name='kinf-router'`).Scan(&sealed); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sealed, "plain-secret-value") || strings.Contains(sealed, "cGxhaW4tc2VjcmV0LXZhbHVl") {
		t.Fatalf("stored in the clear: %s", sealed)
	}
	list, err := store.ListSecrets(ctx)
	if err != nil || len(list) != 1 || list[0].Name != "kinf-router" {
		t.Fatalf("list %+v %v", list, err)
	}
	if body, _ := json.Marshal(list); bytes.Contains(body, []byte("plain")) || bytes.Contains(body, []byte("cGxhaW4")) {
		t.Fatalf("the list carries the content: %s", body)
	}
	got, found, err := store.openSecretTx(ctx, store.db, "kinf-router", "keyed")
	if err != nil || !found || string(got["key"]) != "plain-secret-value" {
		t.Fatalf("opened %q %v %v", got, found, err)
	}
	if _, err := store.PutSecret(ctx, "nested", []string{"keyed"}, map[string][]byte{"key": []byte("a"), "nodes/pve0.key": []byte("b")}, "admin"); err != nil {
		t.Fatalf("nested files refused: %v", err)
	}
	if _, _, err := store.openSecretTx(ctx, store.db, "kinf-router", "elsewhere"); !errors.Is(err, ErrSecret) {
		t.Fatalf("another project opened it: %v", err)
	}
	store.SetSecretKey(bytes.Repeat([]byte{8}, 32))
	if _, _, err := store.openSecretTx(ctx, store.db, "kinf-router", "keyed"); !errors.Is(err, ErrSecret) || !strings.Contains(err.Error(), "another key") {
		t.Fatalf("opened with another key: %v", err)
	}
	if err := store.RemoveSecret(ctx, "kinf-router", "admin"); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveSecret(ctx, "kinf-router", "admin"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("removed twice: %v", err)
	}
}

func TestADeliveredSecretRunsWhereItCanBeHandedOver(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	for _, e := range []Executor{
		{ID: "old", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"runtime":"incus"}`), Enabled: true},
		{ID: "takes", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"runtime":"incus","secret_delivery":"tmpfs"}`), Enabled: true},
	} {
		if err := store.UpsertExecutor(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	usableScratch(t, store, "node", "takes")
	usableScratch(t, store, "node", "old")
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
	selector := func() (string, json.RawMessage) {
		t.Helper()
		var id, s string
		if err := store.db.QueryRowContext(ctx, `SELECT id,executor_selector_json FROM execution_requests WHERE state='waiting'`).Scan(&id, &s); err != nil {
			t.Fatal(err)
		}
		return id, json.RawMessage(s)
	}
	if _, s := selector(); len(selectors.Secrets(s)) != 1 || len(selectors.Delivered(s)) != 0 {
		t.Fatalf("before the daemon holds it: %s", s)
	}
	if r, err := store.ReserveNext(ctx, "takes"); err != nil || r != nil {
		t.Fatalf("reserved without the secret anywhere: %+v %v", r, err)
	}
	store.SetSecretKey(bytes.Repeat([]byte{7}, 32))
	if _, err := store.PutSecret(ctx, "kinf-router", []string{"other"}, map[string][]byte{"key": []byte("v1")}, "admin"); err != nil {
		t.Fatal(err)
	}
	execution, s := selector()
	if strings.Join(selectors.Delivered(s), ",") != "kinf-router" || len(selectors.Secrets(s)) != 0 {
		t.Fatalf("a name the daemon holds left to copies on nodes: %s", s)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "nodecopy", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"runtime":"incus","secrets":"kinf-router"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, store, "node", "nodecopy")
	for _, ex := range []string{"nodecopy", "takes"} {
		if r, err := store.ReserveNext(ctx, ex); err != nil || r != nil {
			t.Fatalf("another project's secret reached %s: %+v %v", ex, r, err)
		}
	}
	if waits, err := store.AdmissionWaits(ctx, []string{execution}); err != nil || waits[execution].Reason != "secret_unavailable" || !strings.Contains(waits[execution].Message, "may not use") {
		t.Fatalf("waits %+v %v", waits, err)
	}
	if _, err := store.PutSecret(ctx, "kinf-router", []string{"keyed"}, map[string][]byte{"key": []byte("v2")}, "admin"); err != nil {
		t.Fatal(err)
	}
	execution, s = selector()
	if got := selectors.Delivered(s); len(got) != 1 || got[0] != "kinf-router" || len(selectors.Secrets(s)) != 0 {
		t.Fatalf("after the daemon holds it: %s", s)
	}
	store.SetSecretKey(bytes.Repeat([]byte{8}, 32))
	if r, err := store.ReserveNext(ctx, "takes"); err != nil || r != nil {
		t.Fatalf("reserved a secret the daemon cannot open: %+v %v", r, err)
	}
	waits, err := store.AdmissionWaits(ctx, []string{execution})
	if err != nil || waits[execution].Reason != "secret_unavailable" {
		t.Fatalf("waits %+v %v", waits, err)
	}
	var leases int
	if err := store.db.QueryRowContext(ctx, `SELECT count(*) FROM leases WHERE execution_id=$1 AND state!='released'`, execution).Scan(&leases); err != nil || leases != 0 {
		t.Fatalf("leases held while it waits for its secret: %d %v", leases, err)
	}
	store.SetSecretKey(bytes.Repeat([]byte{7}, 32))
	if r, err := store.ReserveNext(ctx, "old"); err != nil || r != nil {
		t.Fatalf("an executor that takes no delivered secret reserved it: %+v %v", r, err)
	}
	reservation, err := store.ReserveNext(ctx, "takes")
	if err != nil || reservation == nil {
		t.Fatalf("reserve where the secret can be handed over: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if got := launch.Secrets["kinf-router"]["key"]; string(got) != "v2" || len(launch.Secrets) != 1 {
		t.Fatalf("launch secrets %v", launch.Secrets)
	}
}

func TestRemovingASecretSendsWaitingExecutionsBackToNodes(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	store.SetSecretKey(bytes.Repeat([]byte{7}, 32))
	if _, err := store.PutSecret(ctx, "kinf-router", []string{"keyed"}, map[string][]byte{"key": []byte("v")}, "admin"); err != nil {
		t.Fatal(err)
	}
	body := "schema_version = 1\n[project]\nname = \"keyed\"\n[images.py]\nref = \"python:3.12\"\n" +
		"[[tasks]]\nname = \"router\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"python\", \"-V\"]\ncwd = \"/\"\nimage = \"py\"\nsecrets = [\"kinf-router\", \"local-only\"]\n"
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
	read := func() json.RawMessage {
		var s string
		if err := store.db.QueryRowContext(ctx, `SELECT executor_selector_json FROM execution_requests WHERE state='waiting'`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return json.RawMessage(s)
	}
	if s := read(); strings.Join(selectors.Delivered(s), ",") != "kinf-router" || strings.Join(selectors.Secrets(s), ",") != "local-only" {
		t.Fatalf("submitted: %s", s)
	}
	if err := store.RemoveSecret(ctx, "kinf-router", "admin"); err != nil {
		t.Fatal(err)
	}
	if s := read(); len(selectors.Delivered(s)) != 0 || strings.Join(selectors.Secrets(s), ",") != "kinf-router,local-only" {
		t.Fatalf("after removal: %s", s)
	}
}

func TestASecretsKeyIsRandomBytesNotText(t *testing.T) {
	raw := bytes.Repeat([]byte{0x01, 0xfe}, 16)
	if k, err := ParseSecretKey(raw); err != nil || !bytes.Equal(k, raw) {
		t.Fatalf("raw %v %v", k, err)
	}
	if k, err := ParseSecretKey([]byte(strings.Repeat("ab", 32) + "\n")); err != nil || len(k) != 32 || k[0] != 0xab {
		t.Fatalf("hex %v %v", k, err)
	}
	if k, err := ParseSecretKey([]byte("AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=\n")); err != nil || len(k) != 32 || k[0] != 1 {
		t.Fatalf("base64 %v %v", k, err)
	}
	for _, text := range []string{strings.Repeat("ab", 16), "correct horse battery staple ok!", strings.Repeat("ab", 31)} {
		if _, err := ParseSecretKey([]byte(text)); err == nil {
			t.Fatalf("text taken as a key: %q", text)
		}
	}
}

func TestAReissuedLaunchCarriesItsSecrets(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "takes", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"runtime":"incus","secret_delivery":"tmpfs"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, store, "node", "takes")
	store.SetSecretKey(bytes.Repeat([]byte{7}, 32))
	if _, err := store.PutSecret(ctx, "kinf-router", []string{"keyed"}, map[string][]byte{"key": []byte("v")}, "admin"); err != nil {
		t.Fatal(err)
	}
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
	reservation, err := store.ReserveNext(ctx, "takes")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AuthorizeLaunch(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	again, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if string(again.Secrets["kinf-router"]["key"]) != "v" {
		t.Fatalf("re-issued launch secrets %v", again.Secrets)
	}
}

func TestSecretsTooLargeForALaunchWaitBeforeAnyLease(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "takes", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"runtime":"incus","secret_delivery":"tmpfs"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, store, "node", "takes")
	store.SetSecretKey(bytes.Repeat([]byte{7}, 32))
	var names []string
	for i := range 9 {
		name := "big-" + string(rune('a'+i))
		names = append(names, `"`+name+`"`)
		if _, err := store.PutSecret(ctx, name, []string{"keyed"}, map[string][]byte{"key": make([]byte, secretBytesMax)}, "admin"); err != nil {
			t.Fatal(err)
		}
	}
	body := "schema_version = 1\n[project]\nname = \"keyed\"\n[images.py]\nref = \"python:3.12\"\n" +
		"[[tasks]]\nname = \"router\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"python\", \"-V\"]\ncwd = \"/\"\nimage = \"py\"\nsecrets = [" + strings.Join(names, ", ") + "]\n"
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
	if r, err := store.ReserveNext(ctx, "takes"); err != nil || r != nil {
		t.Fatalf("reserved secrets a launch cannot carry: %+v %v", r, err)
	}
	var execution string
	if err := store.db.QueryRowContext(ctx, `SELECT id FROM execution_requests WHERE state='waiting'`).Scan(&execution); err != nil {
		t.Fatal(err)
	}
	if waits, err := store.AdmissionWaits(ctx, []string{execution}); err != nil || waits[execution].Reason != "secret_unavailable" || !strings.Contains(waits[execution].Message, "a launch carries") {
		t.Fatalf("waits %+v %v", waits, err)
	}
}
