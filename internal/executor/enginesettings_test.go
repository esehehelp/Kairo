package executor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestACallWithItsSessionGoneStartsItUnderTheStoreAndGivesTheSettingsBack(t *testing.T) {
	ctx := context.Background()
	home := filepath.Join(t.TempDir(), "home")
	base := filepath.Join(t.TempDir(), "store", engineDirName)
	settings := filepath.Join(home, "wslc", "settings.yaml")
	if err := writeEngineSettings(settings, map[string]string{engineSettingsKey: `D:\owner`}); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeEngineSession(base, "mine"); err != nil {
		t.Fatal(err)
	}
	f := &fakeWslc{t: t, base: base, ours: "mine", next: 2, running: map[string]string{"2": "theirs"}, settings: settings}
	g := &wslcEngine{settings: settings, home: home, run: f.run}
	g.settled(base, 4000e9)
	ensure := g.ensure
	wslcGuard.Store(&ensure)
	t.Cleanup(func() { wslcGuard.Store(nil) })
	if err := guardWslc(ctx, []string{"images", "--format", "json"}); err != nil {
		t.Fatal(err)
	}
	if len(f.madeUnder) != 1 || f.madeUnder[0] != base {
		t.Fatalf("its session made under %v: %v", f.madeUnder, f.calls)
	}
	if v, _ := readEngineSetting(settings, engineSettingsKey); v != `D:\owner` {
		t.Fatalf("the owner's storagePath not given back: %q", v)
	}
	if v, _ := readEngineSetting(settings, engineMaxKey); v != "" {
		t.Fatalf("a maxStorageSize the owner had not left behind: %q", v)
	}
	f.calls = nil
	if err := guardWslc(ctx, []string{"stats", "x"}); err != nil || len(f.calls) != 0 {
		t.Fatalf("checked again within %s: %v %v", engineSeenFresh, err, f.calls)
	}
	g.mu.Lock()
	g.seenAt = g.seenAt.Add(-2 * engineSeenFresh)
	g.mu.Unlock()
	if err := guardWslc(ctx, []string{"stats", "x"}); err != nil || len(f.madeUnder) != 1 || strings.Join(f.calls, ";") != "system session list" {
		t.Fatalf("a session that is up made again: %v %v", err, f.calls)
	}
	if err := guardWslc(ctx, []string{"system", "session", "list"}); err != nil {
		t.Fatal(err)
	}
}

func TestSettingsAnOlderAgentLeftAreGivenBackFromTheOwnersCopy(t *testing.T) {
	ctx := context.Background()
	home := filepath.Join(t.TempDir(), "home")
	base := filepath.Join(t.TempDir(), "store", engineDirName)
	settings := filepath.Join(home, "wslc", "settings.yaml")
	if err := writeEngineSettings(settings, map[string]string{engineSettingsKey: base, engineMaxKey: "1000GB"}); err != nil {
		t.Fatal(err)
	}
	if err := writeEngineSettings(settings+engineOwnerBackup, map[string]string{engineMaxKey: "64GB"}); err != nil {
		t.Fatal(err)
	}
	f := &fakeWslc{t: t, base: base, ours: "s", next: 1, running: map[string]string{"1": "s"}, settings: settings}
	g := &wslcEngine{settings: settings, home: home, run: f.run}
	done, err := g.keep(ctx, base, 0, func() bool { return false })
	if err != nil || len(done) == 0 || !strings.Contains(done[0], "given back to their owner") {
		t.Fatalf("%v %v", done, err)
	}
	if v, _ := readEngineSetting(settings, engineSettingsKey); v != "" {
		t.Fatalf("storagePath %q left", v)
	}
	if v, _ := readEngineSetting(settings, engineMaxKey); v != "64GB" {
		t.Fatalf("maxStorageSize %q, the owner's copy says 64GB", v)
	}
	if !samePlace(g.placeOf(base), base) || readEnginePlace(base) == "" {
		t.Fatalf("its own place not kept: %q", readEnginePlace(base))
	}
	owner, err := g.ownerSettings(base)
	if err != nil || owner[engineMaxKey] == nil || *owner[engineMaxKey] != "64GB" || owner[engineSettingsKey] != nil {
		t.Fatalf("owner %v %v", owner, err)
	}
}
