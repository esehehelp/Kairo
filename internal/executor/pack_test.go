package executor

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func unpack(t *testing.T, packPath string) map[string]string {
	t.Helper()
	f, err := os.Open(packPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := zstd.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	tr := tar.NewReader(zr)
	out := map[string]string{}
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeSymlink {
			out[h.Name] = "-> " + h.Linkname
			continue
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		out[h.Name] = string(body)
	}
}

func sha256File(t *testing.T, p string) string {
	t.Helper()
	body, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func TestPackPacksADirectoryWithItsFileList(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "store")
	fs := localStoreFS{}
	dir, err := fs.CreateKind(ctx, root, kindOutput, "exe_1")
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{"metrics.json": `{"loss": 0.5}`, "ckpt/step-5.pt": strings.Repeat("w", 100000), "ckpt/empty": ""}
	for name, body := range files {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	outside := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(outside, []byte("outside"), 0o644); err != nil {
		t.Fatal(err)
	}
	linked := false
	if err := os.Symlink(outside, filepath.Join(dir, "link")); err == nil {
		linked = true
	}
	res, err := fs.Pack(ctx, root, kindOutput, "exe_1", "obj_1")
	if err != nil {
		t.Fatal(err)
	}
	wantPack := filepath.Join(root, packsDirName, "obj_1.tar.zst")
	if res.packPath != wantPack || res.manifestPath != wantPack+manifestSuffix {
		t.Fatalf("paths %s %s", res.packPath, res.manifestPath)
	}
	if res.files != 3 || res.contentBytes != int64(len(files["metrics.json"])+100000) {
		t.Fatalf("files %d, bytes %d", res.files, res.contentBytes)
	}
	if want := int64(0); linked {
		want = 1
		if res.links != want || res.skipped != 0 {
			t.Fatalf("links %d, skipped %d, want the link packed", res.links, res.skipped)
		}
	} else if res.skipped != want || res.links != 0 {
		t.Fatalf("skipped %d, links %d", res.skipped, res.links)
	}
	if info, err := os.Stat(res.packPath); err != nil || info.Size() != res.packBytes {
		t.Fatalf("pack size: %v %v, recorded %d", info, err, res.packBytes)
	}
	if got := sha256File(t, res.packPath); got != res.packSHA256 {
		t.Fatalf("pack sha256 %s, recorded %s", got, res.packSHA256)
	}
	if got := sha256File(t, res.manifestPath); got != res.manifestHash {
		t.Fatalf("file list sha256 %s, recorded %s", got, res.manifestHash)
	}
	entries := unpack(t, res.packPath)
	var names []string
	for name := range entries {
		names = append(names, name)
	}
	sort.Strings(names)
	want := "ckpt/,ckpt/empty,ckpt/step-5.pt,metrics.json"
	if linked {
		want = "ckpt/,ckpt/empty,ckpt/step-5.pt,link,metrics.json"
		if entries["link"] != "-> "+outside {
			t.Fatalf("link packed as %q", entries["link"])
		}
	}
	if strings.Join(names, ",") != want {
		t.Fatalf("entries %v, want %s (no marker)", names, want)
	}
	for name, body := range files {
		if entries[name] != body {
			t.Fatalf("%s: %d bytes packed", name, len(entries[name]))
		}
	}
	list, err := os.ReadFile(res.manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(list), "\n"), "\n")
	if lines[0] != manifestHeader || len(lines) != 4 || !strings.HasPrefix(lines[3], "metrics.json\t13\t") ||
		!strings.HasPrefix(lines[2], "ckpt/step-5.pt\t100000\t"+sha256Hex(strings.Repeat("w", 100000))+"\t") {
		t.Fatalf("file list:\n%s", list)
	}
	if leftovers, _ := filepath.Glob(filepath.Join(root, packsDirName, "*"+partialSuffix)); len(leftovers) != 0 {
		t.Fatalf("partial files left: %v", leftovers)
	}
	if body, _ := os.ReadFile(outside); string(body) != "outside" {
		t.Fatal("the file a link points at was touched")
	}

	again, err := fs.Pack(ctx, root, kindOutput, "exe_1", "obj_1")
	if err != nil || again.manifestHash != res.manifestHash || again.files != res.files || again.packSHA256 != sha256File(t, again.packPath) {
		t.Fatalf("packed again: %+v %v", again, err)
	}
	if err := os.WriteFile(filepath.Join(root, packsDirName, "obj_1.tar.zst"+partialSuffix), []byte("junk"), 0o644); err != nil {
		t.Fatal(err)
	}
	if again, err = fs.Pack(ctx, root, kindOutput, "exe_1", "obj_1"); err != nil || again.manifestHash != res.manifestHash || again.packSHA256 != sha256File(t, again.packPath) {
		t.Fatalf("packed over a partial: %v", err)
	}

	if err := os.WriteFile(filepath.Join(root, outputDirName, outerMarkerName(kindOutput, "exe_1")), []byte("exe_2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Pack(ctx, root, kindOutput, "exe_1", "obj_2"); !errors.Is(err, errScratchMarker) {
		t.Fatalf("a directory whose marker names another: %v", err)
	}
	if _, err := fs.Pack(ctx, root, kindScratch, "exe_1", "obj_3"); err == nil {
		t.Fatal("an output directory packed as a scratch")
	}
	if _, err := fs.Pack(ctx, root, kindOutput, "../x", "obj_4"); !errors.Is(err, errOutsideRoot) {
		t.Fatalf("a path as id: %v", err)
	}
}

func TestPackAndUnpackReservedWindowsNames(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	fs := localStoreFS{}
	dir, err := fs.CreateKind(ctx, root, kindScratch, "att_1")
	if err != nil {
		t.Fatal(err)
	}
	literal := dir
	if runtime.GOOS == "windows" {
		literal = `\\?\` + dir
	}
	files := map[string]string{
		"pytest/aux/nested/data": "aux contents",
		"pytest/aux.txt":         "extension",
		"pytest/CoM¹":            "superscript",
		"pytest/LPT9":            "digit",
		"ordinary":               "ordinary contents",
	}
	for name, body := range files {
		p := filepath.Join(literal, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	res, err := fs.Pack(ctx, root, kindScratch, "att_1", "obj_1")
	if err != nil {
		t.Fatal(err)
	}
	var reserved []string
	if runtime.GOOS == "windows" {
		reserved = []string{"pytest/aux", "pytest/aux/nested", "pytest/aux/nested/data", "pytest/CoM¹", "pytest/LPT9"}
		if !filepath.IsLocal("aux.txt") {
			reserved = append(reserved, "pytest/aux.txt")
		}
	}
	t.Setenv("GODEBUG", "tarinsecurepath=1")
	entries := unpack(t, res.packPath)
	if _, ok := entries["pytest/aux/"]; !ok || res.files != int64(len(files)) || res.skipped != 0 {
		t.Fatalf("entries %v, files %d, skipped %d", entries, res.files, res.skipped)
	}
	for name, body := range files {
		if entries[name] != body || !strings.Contains(res.listBody, "\n"+name+"\t") {
			t.Fatalf("%q missing from pack or file list: %v\n%s", name, entries, res.listBody)
		}
	}
	packs, err := os.OpenRoot(filepath.Dir(res.packPath))
	if err != nil {
		t.Fatal(err)
	}
	defer packs.Close()
	dest := t.TempDir()
	into, err := os.OpenRoot(dest)
	if err != nil {
		t.Fatal(err)
	}
	defer into.Close()
	t.Setenv("GODEBUG", "tarinsecurepath=0")
	var skipped []string
	n, err := unpackChecked(ctx, packs, filepath.Base(res.packPath), filepath.Base(res.manifestPath), into, false, false, &skipped)
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(skipped)
	sort.Strings(reserved)
	if !slices.Equal(skipped, reserved) {
		t.Fatalf("skipped %q, want %q", skipped, reserved)
	}
	for _, name := range skipped {
		if _, err := os.Lstat(`\\?\` + filepath.Join(dest, filepath.FromSlash(name))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("skipped entry %q on disk: %v", name, err)
		}
		delete(files, name)
	}
	var wantBytes int64
	for name, want := range files {
		got, err := into.ReadFile(filepath.FromSlash(name))
		if err != nil || string(got) != want {
			t.Fatalf("%s: %q %v, want %q", name, got, err, want)
		}
		wantBytes += int64(len(want))
	}
	if n != wantBytes {
		t.Fatalf("unpacked %d bytes, want %d", n, wantBytes)
	}
	if runtime.GOOS == "windows" {
		badList := strings.Replace(res.listBody, sha256Hex("aux contents"), sha256Hex("wrong"), 1)
		if err := writeNew(packs, "bad.tsv", []byte(badList)); err != nil {
			t.Fatal(err)
		}
		other, err := os.OpenRoot(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer other.Close()
		if _, err := unpackChecked(ctx, packs, filepath.Base(res.packPath), "bad.tsv", other, false, false, &skipped); !errors.Is(err, errInputMismatch) {
			t.Fatalf("unpacked a skipped file with the wrong hash: %v", err)
		}
	}
	if err := checkPacked(ctx, root, kindScratch, "att_1", "obj_1"); err != nil {
		t.Fatal(err)
	}
	if err := fs.RemoveKind(ctx, root, kindScratch, dir, "att_1", false); err != nil {
		t.Fatal(err)
	}
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestFileListEscapesWhatWouldBreakALine(t *testing.T) {
	if got := escapeListPath("a\tb\nc\\d\re"); got != `a\tb\nc\\d\re` {
		t.Fatalf("escaped %q", got)
	}
	if got := escapeListPath("plain/name.txt"); got != "plain/name.txt" {
		t.Fatalf("escaped %q", got)
	}
}

type fakePacks struct {
	*fakeOutputs
	pmu       sync.Mutex
	orders    []store.PackOrder
	made      []store.PackMade
	abandoned []string
	problems  map[string]string
}

func (f *fakePacks) RecordPackProblem(_ context.Context, _, objectID, problem string) error {
	f.pmu.Lock()
	defer f.pmu.Unlock()
	if f.problems == nil {
		f.problems = map[string]string{}
	}
	f.problems[objectID] = problem
	return nil
}

func (f *fakePacks) AbandonPack(_ context.Context, _, objectID, _ string) error {
	f.pmu.Lock()
	defer f.pmu.Unlock()
	f.abandoned = append(f.abandoned, objectID)
	return nil
}

func (f *fakePacks) PacksToMake(context.Context, string) ([]store.PackOrder, error) {
	f.pmu.Lock()
	defer f.pmu.Unlock()
	return append([]store.PackOrder(nil), f.orders...), nil
}

func (f *fakePacks) RecordPack(_ context.Context, made store.PackMade) error {
	f.pmu.Lock()
	defer f.pmu.Unlock()
	f.made = append(f.made, made)
	return nil
}

func TestPackRoundPacksWhatIsOrdered(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "volatile")
	fake := &fakePacks{fakeOutputs: &fakeOutputs{fakeScratch: &fakeScratch{fakeStores: &fakeStores{}}}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true},
	}
	if _, err := (localStoreFS{}).CreateKind(ctx, root, kindOutput, "exe_1"); err != nil {
		t.Fatal(err)
	}
	scratch, err := (localStoreFS{}).Create(ctx, root, "att_1")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scratch, "core"), []byte("dump"), 0o644); err != nil {
		t.Fatal(err)
	}
	fake.orders = []store.PackOrder{
		{ObjectID: "obj_out", Kind: store.ObjectOutput, SourceID: "exe_1", StoreID: "c-scratch", Root: root},
		{ObjectID: "obj_scr", Kind: store.ObjectScratch, SourceID: "att_1", StoreID: "c-scratch", Root: root},
		{ObjectID: "obj_moved", Kind: store.ObjectOutput, SourceID: "exe_1", StoreID: "c-scratch", Root: root + "-elsewhere"},
	}
	e.storeWork().packDue(ctx)
	if len(fake.made) != 2 || fake.made[0].ObjectID != "obj_out" || fake.made[1].ObjectID != "obj_scr" {
		t.Fatalf("made: %+v", fake.made)
	}
	scr := fake.made[1]
	if scr.ExecutorID != "exec" || scr.Files != 1 || scr.ContentBytes != 4 || scr.PackPath != filepath.Join(root, packsDirName, "obj_scr.tar.zst") ||
		scr.PackSHA256 != sha256File(t, scr.PackPath) || scr.ManifestPath != scr.PackPath+manifestSuffix {
		t.Fatalf("scratch pack: %+v", scr)
	}
	if entries := unpack(t, scr.PackPath); len(entries) != 1 || entries["core"] != "dump" {
		t.Fatalf("scratch packed: %v", entries)
	}
	if _, err := (localStoreFS{}).CreateKind(ctx, root, kindOutput, "exe_2"); err != nil {
		t.Fatal(err)
	}
	one := int64(1)
	fake.orders = []store.PackOrder{{ObjectID: "obj_room", Kind: store.ObjectOutput, SourceID: "exe_2", StoreID: "c-scratch", Root: root, Bytes: &one, LeaveFree: math.MaxInt64 / 2}}
	e.storeWork().packDue(ctx)
	if p := fake.problems["obj_room"]; !strings.Contains(p, "to leave free") {
		t.Fatalf("problem told: %q", p)
	}
	fake.orders[0].LeaveFree = 0
	e.storeWork().packDue(ctx)
	if p, told := fake.problems["obj_room"]; !told || p != "" {
		t.Fatalf("problem once packed: %q %v", p, told)
	}
}

func TestTemporalDataIsPackedForAMoveAndThePackRemovedAfter(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "volatile")
	fake := &fakePacks{fakeOutputs: &fakeOutputs{fakeScratch: &fakeScratch{fakeStores: &fakeStores{}}}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}}
	dir, err := (localStoreFS{}).CreateKind(ctx, root, kindOutput, "exe_1")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "shard-0.bin"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	identity, err := (localStoreFS{}).Identify(ctx, root, kindOutput, "exe_1", "obj_t")
	if err != nil {
		t.Fatal(err)
	}
	order := store.PackOrder{ObjectID: "obj_t", Kind: store.ObjectOutput, SourceID: "exe_1", StoreID: "c-scratch", Root: root, Transfer: true, ManifestSHA256: identity.manifestHash}
	stale := order
	stale.ManifestSHA256 = strings.Repeat("ef", 32)
	fake.orders = []store.PackOrder{stale}
	e.storeWork().packDue(ctx)
	pack := filepath.Join(root, packsDirName, "obj_t"+packSuffix)
	if len(fake.made) != 0 || exists(pack) || !strings.Contains(logs.String(), "changed since it was identified") {
		t.Fatalf("a pack listing other files: made %+v, pack there %v\n%s", fake.made, exists(pack), logs.String())
	}
	e.storeWork().packs.retryAt = nil
	fake.orders = []store.PackOrder{order}
	e.storeWork().packDue(ctx)
	if len(fake.made) != 1 || !fake.made[0].Transfer || fake.made[0].PackSHA256 != sha256File(t, pack) || fake.made[0].ManifestSHA256 != identity.manifestHash {
		t.Fatalf("made: %+v", fake.made)
	}
	if entries := unpack(t, pack); entries["shard-0.bin"] != "data" {
		t.Fatalf("packed: %v", entries)
	}
	fake.orders = []store.PackOrder{{ObjectID: "obj_t", Kind: store.ObjectOutput, SourceID: "exe_1", StoreID: "c-scratch", Root: root, Drop: true}}
	e.storeWork().packDue(ctx)
	if len(fake.made) != 2 || !fake.made[1].Dropped || exists(pack) || !exists(pack+manifestSuffix) {
		t.Fatalf("dropped: %+v, pack there %v, list there %v", fake.made, exists(pack), exists(pack+manifestSuffix))
	}
}

func TestAMarkerTheWorkRemovedIsWrittenBackWhenItsDirectoryIsPacked(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	var fs localStoreFS
	for _, c := range []struct {
		kind dirKind
		id   string
	}{{kindOutput, "exe_1"}, {kindScratch, "att_1"}} {
		dir, err := fs.CreateKind(ctx, root, c.kind, c.id)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "corpus.sh"), []byte("echo\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		outer := filepath.Join(root, c.kind.dir, outerMarkerName(c.kind, c.id))
		if err := os.Remove(filepath.Join(dir, c.kind.marker)); err != nil {
			t.Fatal(err)
		}
		if res, err := fs.Pack(ctx, root, c.kind, c.id, "obj_inner_"+c.id); err != nil || res.markerRestored || res.files != 1 {
			t.Fatalf("%s: the inner marker removed, the outer kept: %+v %v", c.id, res, err)
		}
		if err := os.Remove(outer); err != nil {
			t.Fatal(err)
		}
		res, err := fs.Pack(ctx, root, c.kind, c.id, "obj_"+c.id)
		if err != nil || !res.markerRestored || res.files != 1 {
			t.Fatalf("%s: %+v %v", c.id, res, err)
		}
		for _, p := range []string{filepath.Join(dir, c.kind.marker), outer} {
			if body, err := os.ReadFile(p); err != nil || strings.TrimSpace(string(body)) != c.id {
				t.Fatalf("%s: marker %s %q %v", c.id, p, body, err)
			}
		}
		if made := packMade("exec", store.PackOrder{ObjectID: "obj_" + c.id}, res); !made.MarkerRestored {
			t.Fatalf("%s: not told the daemon", c.id)
		}
		if res, err := fs.Pack(ctx, root, c.kind, c.id, "obj_again_"+c.id); err != nil || res.markerRestored {
			t.Fatalf("%s: written back again: %+v %v", c.id, res, err)
		}
		if err := os.Remove(outer); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(outer, 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := fs.Pack(ctx, root, c.kind, c.id, "obj_dir_"+c.id); !errors.Is(err, errScratchMarker) {
			t.Fatalf("%s: a marker that is a directory: %v", c.id, err)
		}
	}
}
