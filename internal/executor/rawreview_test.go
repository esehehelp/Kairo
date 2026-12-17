package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"kairo/internal/loader"
	"kairo/internal/machine"
	"kairo/internal/store"
)

func rawReviewCache(t *testing.T, handler http.HandlerFunc) (*Local, servedStore, *rawCache, string) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	root, err := os.MkdirTemp("", "kr")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	fake := &fakeRaws{identities: map[string]loader.File{}, counts: map[string]int64{}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	served := servedStore{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}
	cache, err := e.storeWork().rawCacheFor(served)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cache.close)
	cache.floor = func() int64 { return 0 }
	return e, served, cache, srv.URL
}

func TestARawFileDeclaredTwiceIsMergedOrRefused(t *testing.T) {
	_, _, cache, url := rawReviewCache(t, func(w http.ResponseWriter, r *http.Request) {})
	sha := strings.Repeat("a", 64)
	launch := func(id string, a, b loader.File) *store.Launch {
		return &store.Launch{Attempt: store.Attempt{ID: id}, Streams: []store.LaunchStream{{Name: "s", Spec: loader.Spec{Sources: []loader.SourceSpec{
			{Name: "one", Format: "text", Files: []loader.File{a}}, {Name: "two", Format: "text", Files: []loader.File{b}}}}}}}
	}
	plain := loader.File{Name: "f.txt", URL: url + "/f.txt"}
	pinned := loader.File{Name: "f.txt", URL: url + "/f.txt", SHA256: sha, PublishedSHA256: sha}
	other := loader.File{Name: "f.txt", URL: url + "/f.txt", SHA256: strings.Repeat("b", 64), PublishedSHA256: strings.Repeat("b", 64)}
	const merged, refused = "att_000000000000000000000000000000b1", "att_000000000000000000000000000000b2"
	if _, _, err := cache.attach(launch(merged, pinned, plain), false); err != nil {
		t.Fatal(err)
	}
	cache.mu.Lock()
	v := cache.views[merged]
	cache.mu.Unlock()
	if w := v.wants[plain.URL]; w.File.PublishedSHA256 != sha || len(w.Readings) != 2 {
		t.Fatalf("a pin dropped by a later declaration without one: %+v", w)
	}
	if _, _, err := cache.attach(launch(refused, pinned, other), false); err == nil || !strings.Contains(err.Error(), "different pins") {
		t.Fatalf("two pins of one URL: %v", err)
	}
}

func TestRawCachesStartedTogetherKeepOneSetOfViews(t *testing.T) {
	content := bytes.Repeat([]byte("a line\n"), 1000)
	e, served, cache, url := rawReviewCache(t, func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "f.txt", time.Time{}, bytes.NewReader(content))
	})
	file := loader.File{Name: "f.txt", URL: url + "/f.txt"}
	view, _, err := cache.attach(rawLaunch("att_000000000000000000000000000000c1", file), false)
	if err != nil {
		t.Fatal(err)
	}
	cache.close()
	e.storeWork().raws = nil
	var wg sync.WaitGroup
	caches := make([]*rawCache, 8)
	for i := range caches {
		wg.Add(1)
		go func() {
			defer wg.Done()
			caches[i], _ = e.storeWork().rawCacheFor(served)
		}()
	}
	wg.Wait()
	for _, c := range caches {
		if c == nil || c != caches[0] {
			t.Fatalf("caches started together: %v", caches)
		}
	}
	defer caches[0].close()
	caches[0].floor = func() int64 { return 0 }
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if got, _, err := loader.NewAgent(view, loader.HTTPOrigin{}).Resolve(ctx, file); err != nil || got.Size != int64(len(content)) {
		t.Fatalf("the view after caches started together: %+v %v", got, err)
	}
}

func TestARawViewLinkThatIsNotTheKeptFileIsLinkedAgain(t *testing.T) {
	content := bytes.Repeat([]byte("a line\n"), 1000)
	sum := sha256.Sum256(content)
	sha := hex.EncodeToString(sum[:])
	_, _, cache, url := rawReviewCache(t, func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "f.txt", time.Time{}, bytes.NewReader(content))
	})
	file := loader.File{Name: "f.txt", URL: url + "/f.txt"}
	view, _, err := cache.attach(rawLaunch("att_000000000000000000000000000000d1", file), false)
	if err != nil {
		t.Fatal(err)
	}
	agent := loader.NewAgent(view, loader.HTTPOrigin{})
	ctx := context.Background()
	if _, _, err := agent.Resolve(ctx, file); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(view, sha)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		err := os.Remove(link)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(link, bytes.Repeat([]byte("x"), len(content)), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := agent.Resolve(ctx, file); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(link); err != nil || !bytes.Equal(got, content) {
		t.Fatalf("a link of the size but not the file kept was handed as it was: %v", err)
	}
}

func TestEachAskerOfOneRawFlightGetsItsOwnName(t *testing.T) {
	content := bytes.Repeat([]byte("a line\n"), 1000)
	asked, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	_, _, cache, url := rawReviewCache(t, func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(asked) })
		<-release
		http.ServeContent(w, r, "f.txt", time.Time{}, bytes.NewReader(content))
	})
	ctx := context.Background()
	names := make([]string, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	ask := func(i int, name string) {
		defer wg.Done()
		identity, _, done, err := cache.ready(ctx, loader.File{Name: name, URL: url + "/f.txt", Size: int64(len(content))})
		done()
		names[i], errs[i] = identity.Name, err
	}
	wg.Add(1)
	go ask(0, "a.txt")
	<-asked
	wg.Add(1)
	go ask(1, "b.txt")
	time.Sleep(200 * time.Millisecond)
	close(release)
	wg.Wait()
	if errs[0] != nil || errs[1] != nil || names[0] != "a.txt" || names[1] != "b.txt" {
		t.Fatalf("names %v, errors %v", names, errs)
	}
}
