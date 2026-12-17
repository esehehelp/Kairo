package api

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"kairo/internal/sourcesnap"
	"kairo/internal/store"
)

func testSourcePack(t *testing.T, files map[string]string, paths ...string) ([]byte, SourceUpload) {
	t.Helper()
	return testSourcePackAt(t, 1, files, paths...)
}

func testSourcePackAt(t *testing.T, mtime int64, files map[string]string, paths ...string) ([]byte, SourceUpload) {
	t.Helper()
	var pack bytes.Buffer
	zw, err := zstd.NewWriter(&pack)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(zw)
	list := sourcesnap.ListHeader + "\n"
	var content int64
	for _, p := range paths {
		body := files[p]
		if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: p, Size: int64(len(body)), Mode: 0o644, ModTime: time.Unix(0, mtime), Format: tar.FormatPAX}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256([]byte(body))
		list += fmt.Sprintf("%s\t%d\t%s\t%d\n", p, len(body), hex.EncodeToString(sum[:]), mtime)
		content += int64(len(body))
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	id, err := sourcesnap.ID(list)
	if err != nil {
		t.Fatal(err)
	}
	packSum, listSum := sha256.Sum256(pack.Bytes()), sha256.Sum256([]byte(list))
	return pack.Bytes(), SourceUpload{ID: id, List: list, ListSHA256: hex.EncodeToString(listSum[:]), PackBytes: int64(pack.Len()), PackSHA256: hex.EncodeToString(packSum[:]),
		Files: int64(len(paths)), ContentBytes: content, Project: "neo", SourceName: "code"}
}

func (d *testDaemon) sendSource(t *testing.T, token string, meta SourceUpload, pack []byte) (int, []byte) {
	t.Helper()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	part, _ := form.CreateFormField("meta")
	_ = json.NewEncoder(part).Encode(meta)
	part, _ = form.CreateFormFile("pack", meta.ID+".tar.zst")
	_, _ = part.Write(pack)
	_ = form.Close()
	req, err := http.NewRequest(http.MethodPost, d.server.URL+"/api/sources", &body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", form.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}

func TestCodeSnapshotsAreSentCheckedAndFetched(t *testing.T) {
	d := newTestDaemon(t, false)
	files := map[string]string{"src/a.py": "print('a')\n", "pyproject.toml": "[project]\n"}
	pack, meta := testSourcePack(t, files, "pyproject.toml", "src/a.py")
	otherPack, _ := testSourcePack(t, map[string]string{"pyproject.toml": "[project]\n", "src/a.py": "print('b')\n"}, "pyproject.toml", "src/a.py")
	bad := meta
	sum := sha256.Sum256(otherPack)
	bad.PackBytes, bad.PackSHA256 = int64(len(otherPack)), hex.EncodeToString(sum[:])
	status, raw := d.sendSource(t, d.admin, bad, otherPack)
	expectError(t, "a pack not as listed", status, raw, http.StatusBadRequest, "bad_request")
	if status, raw = d.sendSource(t, d.admin, meta, pack); status != http.StatusCreated {
		t.Fatalf("send: %d %s", status, raw)
	}
	if status, raw = d.sendSource(t, d.admin, meta, pack); status != http.StatusOK || !strings.Contains(string(raw), `"stored":false`) {
		t.Fatalf("sent again: %d %s", status, raw)
	}
	var shown struct {
		Source store.SourceSnapshot `json:"source"`
	}
	status, raw = d.call(t, http.MethodGet, "/api/sources/"+meta.ID, d.admin, nil)
	if status != http.StatusOK || json.Unmarshal(raw, &shown) != nil || shown.Source.List != meta.List || shown.Source.Project != "" && shown.Source.Project != "neo" {
		t.Fatalf("show: %d %s", status, raw)
	}
	if status, raw = d.call(t, http.MethodGet, "/api/sources", d.admin, nil); status != http.StatusOK || !strings.Contains(string(raw), meta.ID) {
		t.Fatalf("list: %d %s", status, raw)
	}
	node := d.token(t, "agent", store.RoleNode, "node")
	d.reserveUsingSource(t, meta.ID)
	for file, want := range map[string][]byte{"pack": pack, "list": []byte(meta.List)} {
		req, _ := http.NewRequest(http.MethodGet, d.server.URL+"/api/agent/sources/"+meta.ID+"/"+file, nil)
		req.Header.Set("Authorization", "Bearer "+node)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !bytes.Equal(got, want) {
			t.Fatalf("agent fetch of the %s: %d, %d bytes", file, resp.StatusCode, len(got))
		}
	}
	if status, _ := d.call(t, http.MethodGet, "/api/agent/sources/"+meta.ID+"/pack", d.admin, nil); status != http.StatusForbidden {
		t.Fatalf("an operator token fetched as an agent: %d", status)
	}
}

func TestASnapshotSentTwiceAtOnceKeepsTheFilesItRecords(t *testing.T) {
	d := newTestDaemon(t, false)
	files := map[string]string{"src/a.py": "print('a')\n", "pyproject.toml": "[project]\n"}
	node := d.token(t, "agent", store.RoleNode, "node")
	for round := int64(0); round < 4; round++ {
		files["round"] = fmt.Sprint(round)
		var wg sync.WaitGroup
		var id string
		for i := int64(1); i <= 6; i++ {
			pack, meta := testSourcePackAt(t, round*10+i, files, "pyproject.toml", "round", "src/a.py")
			id = meta.ID
			wg.Add(1)
			go func() {
				defer wg.Done()
				if status, raw := d.sendSource(t, d.admin, meta, pack); status != http.StatusCreated && status != http.StatusOK {
					t.Errorf("send: %d %s", status, raw)
				}
			}()
		}
		wg.Wait()
		d.reserveUsingSource(t, id)
		var shown struct {
			Source store.SourceSnapshot `json:"source"`
		}
		status, raw := d.call(t, http.MethodGet, "/api/sources/"+id, d.admin, nil)
		if status != http.StatusOK || json.Unmarshal(raw, &shown) != nil {
			t.Fatalf("show: %d %s", status, raw)
		}
		for file, want := range map[string]string{"pack": shown.Source.PackSHA256, "list": shown.Source.ListSHA256} {
			req, _ := http.NewRequest(http.MethodGet, d.server.URL+"/api/agent/sources/"+id+"/"+file, nil)
			req.Header.Set("Authorization", "Bearer "+node)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			got, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if sum := sha256.Sum256(got); resp.StatusCode != http.StatusOK || hex.EncodeToString(sum[:]) != want {
				t.Fatalf("round %d: the %s fetched is not the one recorded (%d)", round, file, resp.StatusCode)
			}
		}
	}
}

func TestACodeSnapshotRemovedForAgeIsTakenAgainWhenSentAgain(t *testing.T) {
	d := newTestDaemon(t, false)
	pack, meta := testSourcePack(t, map[string]string{"src/a.py": "print('a')\n"}, "src/a.py")
	if status, raw := d.sendSource(t, d.admin, meta, pack); status != http.StatusCreated {
		t.Fatalf("send: %d %s", status, raw)
	}
	files := []string{filepath.Join(d.api.SourceDirectory, meta.ID+".tar.zst"), filepath.Join(d.api.SourceDirectory, meta.ID+".tar.zst.files.tsv")}
	pruned, freed, err := d.api.PruneSources(context.Background(), time.Now().Add(time.Hour))
	if err != nil || len(pruned) != 1 || pruned[0] != meta.ID || freed != meta.PackBytes {
		t.Fatalf("pruned %v (%d bytes) %v", pruned, freed, err)
	}
	for _, f := range files {
		if _, err := os.Stat(f); !os.IsNotExist(err) {
			t.Fatalf("%s left after its snapshot was removed: %v", f, err)
		}
	}
	if err := os.WriteFile(files[0], pack, 0o644); err != nil {
		t.Fatal(err)
	}
	node := d.token(t, "agent", store.RoleNode, "node")
	req, _ := http.NewRequest(http.MethodGet, d.server.URL+"/api/agent/sources/"+meta.ID+"/pack", nil)
	req.Header.Set("Authorization", "Bearer "+node)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusForbidden {
		t.Fatalf("a removed snapshot's pack left on disk served to an agent: %d", resp.StatusCode)
	}
	if again, _, err := d.api.PruneSources(context.Background(), time.Now().Add(time.Hour)); err != nil || len(again) != 0 {
		t.Fatalf("pruned again: %v %v", again, err)
	}
	if err := os.WriteFile(files[1], []byte("left alone\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if again, _, err := d.api.PruneSources(context.Background(), time.Now().Add(time.Hour)); err != nil || len(again) != 0 {
		t.Fatalf("pruned again: %v %v", again, err)
	}
	if _, err := os.Stat(files[1]); !os.IsNotExist(err) {
		t.Fatalf("a removed snapshot's file list left on disk without its pack not swept: %v", err)
	}
	if _, err := os.Stat(files[0]); !os.IsNotExist(err) {
		t.Fatalf("a removed snapshot's pack left on disk not swept: %v", err)
	}
	if status, raw := d.sendSource(t, d.admin, meta, pack); status != http.StatusCreated || !strings.Contains(string(raw), `"stored":true`) {
		t.Fatalf("a removed snapshot sent again: %d %s", status, raw)
	}
	for _, f := range files {
		if _, err := os.Stat(f); err != nil {
			t.Fatalf("%s not written again: %v", f, err)
		}
	}
	if got, err := d.store.SourceSnapshotByID(context.Background(), meta.ID); err != nil || got.PrunedAt != "" {
		t.Fatalf("taken again: pruned at %q %v", got.PrunedAt, err)
	}
}

func (d *testDaemon) reserveUsingSource(t *testing.T, id string) *store.Reservation {
	t.Helper()
	ctx := context.Background()
	if err := d.store.UpsertNode(ctx, store.Node{ID: "node", Name: "node", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := d.store.UpsertExecutor(ctx, store.Executor{ID: "executor", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.store.SubmitExecution(ctx, store.ExecutionSpec{ClientRequestID: "uses-" + id, Scope: store.ScopePath{Project: "p"}, Argv: []string{"run"}, CWD: ".",
		ExecutorSelector: json.RawMessage(`{"labels":{}}`), SourceSnapshot: id}); err != nil {
		t.Fatal(err)
	}
	reservation, err := d.store.ReserveNext(ctx, "executor")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	return reservation
}

func TestACodeSnapshotIsFetchedOnlyByANodeThatRunsIt(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	pack, meta := testSourcePack(t, map[string]string{"src/a.py": "print('a')\n"}, "src/a.py")
	if status, raw := d.sendSource(t, d.admin, meta, pack); status != http.StatusCreated {
		t.Fatalf("send: %d %s", status, raw)
	}
	if err := d.store.UpsertNode(ctx, store.Node{ID: "elsewhere", Name: "elsewhere", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	here, elsewhere := d.token(t, "agent", store.RoleNode, "node"), d.token(t, "agent-elsewhere", store.RoleNode, "elsewhere")
	fetch := func(token string) (int, string) {
		t.Helper()
		status, body := d.call(t, http.MethodGet, "/api/agent/sources/"+meta.ID+"/pack", token, nil)
		return status, string(body)
	}
	if status, body := fetch(here); status != http.StatusForbidden || !strings.Contains(body, "no reservation or attempt on node node runs code snapshot") {
		t.Fatalf("a snapshot fetched before anything on the node runs it: %d %s", status, body)
	}
	reservation := d.reserveUsingSource(t, meta.ID)
	if status, body := fetch(here); status != http.StatusOK || body != string(pack) {
		t.Fatalf("the snapshot fetched by the node reserved to run it: %d, %d bytes", status, len(body))
	}
	if status, body := fetch(elsewhere); status != http.StatusForbidden || !strings.Contains(body, "on node elsewhere") {
		t.Fatalf("the snapshot fetched by another node: %d %s", status, body)
	}
	if err := d.store.ReleaseReservation(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch, "test"); err != nil {
		t.Fatal(err)
	}
	if status, body := fetch(here); status != http.StatusForbidden {
		t.Fatalf("the snapshot fetched once its reservation was released: %d %s", status, body)
	}
}
