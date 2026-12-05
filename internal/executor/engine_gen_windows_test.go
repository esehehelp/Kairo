package executor

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"kairo/internal/machine"
)

func engineAt(t *testing.T) (*wslcEngine, string) {
	t.Helper()
	home := filepath.Join(t.TempDir(), "home")
	base := filepath.Join(t.TempDir(), "store", engineDirName)
	g := &wslcEngine{settings: filepath.Join(home, "wslc", "settings.yaml"), home: home}
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeEngineSettings(g.settings, map[string]string{engineSettingsKey: base, engineMaxKey: "100GB"}); err != nil {
		t.Fatal(err)
	}
	return g, base
}

func TestAHeldSessionDirectoryMovesWslcsSessionsToANewPlaceLinkingTheOthers(t *testing.T) {
	g, base := engineAt(t)
	disk(t, sessionDir(base, "mine"), "storage.vhdx", 300)
	disk(t, sessionDir(base, "theirs"), "storage.vhdx", 70)
	if err := writeEngineSession(base, "mine"); err != nil {
		t.Fatal(err)
	}
	held, err := os.Open(filepath.Join(sessionDir(base, "mine"), "storage.vhdx"))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	said, err := g.layOut(base, "mine", false)
	if err != nil || !strings.Contains(said, "is held") {
		t.Fatalf("%q %v", said, err)
	}
	place := filepath.Join(base, "r1")
	if v := g.placeOf(base); !samePlace(v, place) || !samePlace(readEnginePlace(base), place) {
		t.Fatalf("its place %q, want %s", v, place)
	}
	if v, _ := readEngineSetting(g.settings, engineMaxKey); v != "100GB" {
		t.Fatalf("maxStorageSize %q", v)
	}
	if target, ok := linkTarget(sessionDir(place, "mine")); !ok || !samePlace(target, genDir(base, 1)) {
		t.Fatalf("its session links to %q (%v)", target, ok)
	}
	if target, ok := linkTarget(sessionDir(place, "theirs")); !ok || !samePlace(target, sessionDir(base, "theirs")) {
		t.Fatalf("the other session links to %q (%v)", target, ok)
	}
	if size, err := fileSize(filepath.Join(sessionDir(place, "theirs"), "storage.vhdx")); err != nil || size != 70 {
		t.Fatalf("the other session's disk through its link: %d %v", size, err)
	}
	if !g.linked(base, "mine") {
		t.Fatal("its session not taken as linked")
	}
	if done, _ := g.sweep(base); len(done) != 0 || !exists(filepath.Join(sessionDir(base, "mine"), "storage.vhdx")) {
		t.Fatalf("a held disk removed: %v", done)
	}
	if b := engineBytes(base); b < 370 || b > 370+1024 {
		t.Fatalf("engine bytes %d, want the held and the other session's", engineBytes(base))
	}
	held.Close()
	g.swept = g.swept.AddDate(0, 0, -1)
	if done, freed := g.sweep(base); len(done) != 1 || freed != 300 || exists(sessionDir(base, "mine")) {
		t.Fatalf("the held disk not removed once let go: %v %d", done, freed)
	}
	if len(readRetired(base)) != 0 || !exists(genDir(base, 1)) || !exists(filepath.Join(sessionDir(base, "theirs"), "storage.vhdx")) {
		t.Fatal("swept too much or too little")
	}
}

func TestANewGenerationIsLinkedAndTheOldOneSweptOnlyWhenLetGo(t *testing.T) {
	g, base := engineAt(t)
	if said, err := g.layOut(base, "mine", false); err != nil || !strings.Contains(said, "linked from") {
		t.Fatalf("%q %v", said, err)
	}
	disk(t, sessionDir(base, "mine"), "storage.vhdx", 50)
	held, err := os.Open(filepath.Join(genDir(base, 1), "storage.vhdx"))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if said, err := g.layOut(base, "mine", true); err != nil || !strings.Contains(said, genDir(base, 2)) {
		t.Fatalf("%q %v", said, err)
	}
	if target, ok := linkTarget(sessionDir(base, "mine")); !ok || !samePlace(target, genDir(base, 2)) || readGeneration(base) != 2 {
		t.Fatalf("links to %q (%v), generation %d", target, ok, readGeneration(base))
	}
	if exists(filepath.Join(sessionDir(base, "mine"), "storage.vhdx")) {
		t.Fatal("the new generation is not empty")
	}
	if _, err := removeEngineDisks(sessionDir(base, "mine")); err != nil || !exists(genDir(base, 2)) {
		t.Fatalf("removing disks through the link: %v", err)
	}
	if done, _ := g.sweep(base); len(done) != 0 || !exists(genDir(base, 1)) {
		t.Fatalf("a held generation removed: %v", done)
	}
	held.Close()
	g.swept = g.swept.AddDate(0, 0, -1)
	if done, _ := g.sweep(base); len(done) != 1 || exists(genDir(base, 1)) || !exists(genDir(base, 2)) {
		t.Fatalf("sweep: %v", done)
	}
}

func TestAWedgedSessionIsMovedToANewGenerationWithItsOwnProcessesStopped(t *testing.T) {
	f := &fakeRuntime{probeErr: "wslc volume: exit status 1: ERROR_SHARING_VIOLATION"}
	old := runtimeFor
	runtimeFor = func(kind string) (ociRuntime, bool) { return f, kind == "wslc" }
	t.Cleanup(func() { runtimeFor = old })
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	e.Kind = "wslc"
	root := filepath.Join(t.TempDir(), "store")
	base := engineBase(root)
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root, Containers: true}, fs: localStoreFS{}, usable: true}}
	g, _ := engineAt(t)
	if err := writeEngineSettings(g.settings, map[string]string{engineSettingsKey: base}); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := g.layOut(base, "mine", false); err != nil {
		t.Fatal(err)
	}
	if err := writeEngineSession(base, "mine"); err != nil {
		t.Fatal(err)
	}
	ours, owners := sessionProc{pid: 11, identity: "a", elevated: true}, sessionProc{pid: 12, identity: "b"}
	running := []sessionProc{ours, owners}
	var killed []int
	var calls []string
	g.procs = func() ([]sessionProc, error) { return append([]sessionProc(nil), running...), nil }
	g.kill = func(p sessionProc) error {
		killed = append(killed, p.pid)
		return nil
	}
	fresh := sessionProc{pid: 13, identity: "c", elevated: true}
	g.run = func(_ context.Context, args ...string) ([]byte, error) {
		calls = append(calls, strings.Join(args, " "))
		running = []sessionProc{owners, fresh}
		return nil, nil
	}
	e.engine = g
	e.checkEngine(context.Background())
	if len(killed) != 1 || killed[0] != 11 {
		t.Fatalf("killed %v, want only its own elevated session", killed)
	}
	if readGeneration(base) != 2 || len(calls) != 1 || calls[0] != "list --all --format json" {
		t.Fatalf("generation %d, calls %v", readGeneration(base), calls)
	}
	if procs := readSessionProcs(base); len(procs) != 1 || procs[0].pid != 13 {
		t.Fatalf("its new session's processes %v", procs)
	}
	if !strings.Contains(logs.String(), "moved to new disks") {
		t.Fatalf("logs:\n%s", logs.String())
	}
	killed, calls = nil, nil
	e.engineCheckSoon()
	e.checkEngine(context.Background())
	if len(killed) != 0 || len(calls) != 0 {
		t.Fatalf("moved again within its pause: %v %v", killed, calls)
	}
	e.health.recoveredAt = e.health.recoveredAt.AddDate(0, 0, -1)
	e.engineCheckSoon()
	e.checkEngine(context.Background())
	if len(killed) != 1 || killed[0] != 13 || readGeneration(base) != 3 {
		t.Fatalf("killed %v, generation %d: the recorded process is stopped", killed, readGeneration(base))
	}
	e.running["att"] = 1
	e.health.recoveredAt = e.health.recoveredAt.AddDate(0, 0, -1)
	killed = nil
	e.engineCheckSoon()
	e.checkEngine(context.Background())
	if len(killed) != 0 || readGeneration(base) != 3 {
		t.Fatalf("moved while work runs: %v %d", killed, readGeneration(base))
	}
}
