package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"kairo/internal/loader"
	"kairo/internal/machine"
)

func fileRequestCache(t *testing.T) (*Local, servedStore, *rawCache) {
	t.Helper()
	root, err := os.MkdirTemp("", "kq")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	fake := &fakeRaws{identities: map[string]loader.File{}, counts: map[string]int64{}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	served := servedStore{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}
	e.storeWork().stores = []servedStore{served}
	cache, err := e.storeWork().rawCacheFor(served)
	if err != nil {
		t.Fatal(err)
	}
	return e, served, cache
}

func awaitFileAnswer(t *testing.T, path string) loader.FileAnswer {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if info, err := os.Lstat(path); err == nil && info.Mode().IsRegular() {
			if body, err := os.ReadFile(path); err == nil {
				var a loader.FileAnswer
				if json.Unmarshal(body, &a) == nil {
					return a
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no answer at %s", path)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestARawRequestIsAnsweredWithoutFollowingLinksPlantedBesideIt(t *testing.T) {
	_, _, cache := fileRequestCache(t)
	defer cache.close()
	file := loader.File{Name: "a.txt", URL: "https://raw.invalid/a.txt"}
	_, requests, err := cache.attach(rawLaunch("att_00000000000000000000000000000001", file), true)
	if err != nil {
		t.Fatal(err)
	}
	if requests == "" {
		t.Fatal("no request directory for a container in a VM")
	}
	outside := t.TempDir()
	kept := filepath.Join(outside, "kept")
	if err := os.WriteFile(kept, []byte("kept"), 0o600); err != nil {
		t.Fatal(err)
	}
	asked := filepath.Join(outside, "asked.json")
	if err := os.WriteFile(asked, []byte(`{"url":"`+file.URL+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	const linked, plain = "0123456789abcdef", "fedcba9876543210"
	if err := os.Symlink(kept, filepath.Join(requests, plain+".resp.new")); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Symlink(kept, filepath.Join(requests, plain+".resp")); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(asked, filepath.Join(requests, linked+".link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(requests, linked+".link"), filepath.Join(requests, linked+".req")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(requests, plain+".tmp"), []byte(`{"url":"https://raw.invalid/elsewhere"}`), 0o666); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(requests, plain+".tmp"), filepath.Join(requests, plain+".req")); err != nil {
		t.Fatal(err)
	}
	if a := awaitFileAnswer(t, filepath.Join(requests, plain+".resp")); a.Status != http.StatusForbidden {
		t.Fatalf("answer %+v", a)
	}
	if body, err := os.ReadFile(kept); err != nil || string(body) != "kept" {
		t.Fatalf("the file a link named: %q, %v", body, err)
	}
	if info, err := os.Lstat(filepath.Join(requests, linked+".req")); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("a linked request was taken: %v, %v", info, err)
	}
	for _, name := range []string{linked + ".taken", linked + ".resp"} {
		if _, err := os.Lstat(filepath.Join(requests, name)); !os.IsNotExist(err) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestAnAttemptsRawRequestsAreTakenAFewAtATime(t *testing.T) {
	e, _, cache := fileRequestCache(t)
	defer cache.close()
	gate := make(chan struct{})
	e.Store.(*fakeRaws).gate = gate
	file := loader.File{Name: "a.txt", URL: "https://raw.invalid/a.txt"}
	_, requests, err := cache.attach(rawLaunch("att_00000000000000000000000000000003", file), true)
	if err != nil {
		t.Fatal(err)
	}
	sent := 3 * rawAnswering
	for i := range sent {
		id := fmt.Sprintf("%032x", i)
		if err := os.WriteFile(filepath.Join(requests, id+".tmp"), []byte(`{"url":"`+file.URL+`"}`), 0o666); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(requests, id+".tmp"), filepath.Join(requests, id+".req")); err != nil {
			t.Fatal(err)
		}
	}
	count := func(suffix string) int {
		matches, _ := filepath.Glob(filepath.Join(requests, "*"+suffix))
		return len(matches)
	}
	deadline := time.Now().Add(10 * time.Second)
	for count(".taken") < rawAnswering {
		if time.Now().After(deadline) {
			t.Fatalf("%d requests taken, want %d", count(".taken"), rawAnswering)
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	if taken, waiting := count(".taken"), count(".req"); taken != rawAnswering || waiting != sent-rawAnswering {
		t.Fatalf("while the answers wait: %d taken and %d waiting, want %d and %d", taken, waiting, rawAnswering, sent-rawAnswering)
	}
	close(gate)
	deadline = time.Now().Add(20 * time.Second)
	for count(".resp") < sent {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d requests answered (%d taken, %d waiting)", count(".resp"), sent, count(".taken"), count(".req"))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestARawRequestTakenByAnAgentThatEndedIsAnsweredByTheNextOne(t *testing.T) {
	e, served, cache := fileRequestCache(t)
	file := loader.File{Name: "a.txt", URL: "https://raw.invalid/a.txt"}
	_, requests, err := cache.attach(rawLaunch("att_00000000000000000000000000000002", file), true)
	cache.close()
	if err != nil {
		t.Fatal(err)
	}
	const id = "00112233445566778899aabbccddeeff"
	taken := filepath.Join(requests, id+".taken")
	if err := os.WriteFile(taken, []byte(`{"url":"https://raw.invalid/elsewhere"}`), 0o666); err != nil {
		t.Fatal(err)
	}
	e.storeWork().raws = nil
	again, err := e.storeWork().rawCacheFor(served)
	if err != nil {
		t.Fatal(err)
	}
	defer again.close()
	if a := awaitFileAnswer(t, filepath.Join(requests, id+".resp")); a.Status != http.StatusForbidden {
		t.Fatalf("answer %+v", a)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Lstat(taken); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the request stayed taken after it was answered")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestAnAttemptsOldestRawRequestIsTakenFirst(t *testing.T) {
	e, _, cache := fileRequestCache(t)
	defer cache.close()
	gate := make(chan struct{})
	defer close(gate)
	e.Store.(*fakeRaws).gate = gate
	file := loader.File{Name: "a.txt", URL: "https://raw.invalid/a.txt"}
	_, requests, err := cache.attach(rawLaunch("att_00000000000000000000000000000004", file), true)
	if err != nil {
		t.Fatal(err)
	}
	old := "ffffffffffffffffffffffffffffffff"
	ids := []string{old}
	for i := range rawAnswering {
		ids = append(ids, fmt.Sprintf("%032x", i))
	}
	for i, id := range ids {
		tmp := filepath.Join(requests, id+".tmp")
		if err := os.WriteFile(tmp, []byte(`{"url":"`+file.URL+`"}`), 0o666); err != nil {
			t.Fatal(err)
		}
		made := time.Now()
		if i == 0 {
			made = made.Add(-time.Hour)
		}
		if err := os.Chtimes(tmp, made, made); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range ids {
		if err := os.Rename(filepath.Join(requests, id+".tmp"), filepath.Join(requests, id+".req")); err != nil {
			t.Fatal(err)
		}
	}
	count := func(suffix string) int {
		matches, _ := filepath.Glob(filepath.Join(requests, "*"+suffix))
		return len(matches)
	}
	deadline := time.Now().Add(10 * time.Second)
	for count(".taken") < rawAnswering && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := os.Lstat(filepath.Join(requests, old+".taken")); err != nil || count(".req") != 1 {
		t.Fatalf("the oldest request, last by name, is not among the first taken: %v (%d taken, %d waiting)", err, count(".taken"), count(".req"))
	}
}

func TestARawRequestIsAnsweredOnceAndNotByAViewThatEnded(t *testing.T) {
	_, _, cache := fileRequestCache(t)
	defer cache.close()
	file := loader.File{Name: "a.txt", URL: "https://raw.invalid/a.txt"}
	ended := "att_00000000000000000000000000000005"
	_, requests, err := cache.attach(rawLaunch(ended, file), true)
	if err != nil {
		t.Fatal(err)
	}
	cache.mu.Lock()
	v := cache.views[ended]
	cache.mu.Unlock()
	const late, gone = "0123456789abcdef0123456789abcdef", "fedcba9876543210fedcba9876543210"
	if err := os.WriteFile(filepath.Join(requests, late+".taken"), []byte(`{"url":"`+file.URL+`"}`), 0o666); err != nil {
		t.Fatal(err)
	}
	cache.answerRequest(context.Background(), v, gone)
	if _, err := os.Lstat(filepath.Join(requests, gone+".resp")); !os.IsNotExist(err) {
		t.Fatalf("a request another watcher took and answered was answered again: %v", err)
	}
	v.close()
	cache.answerRequest(context.Background(), v, late)
	if _, err := os.Lstat(filepath.Join(requests, late+".resp")); !os.IsNotExist(err) {
		t.Fatalf("a view that ended answered a request: %v", err)
	}
}
