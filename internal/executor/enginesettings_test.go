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

func TestSettingsPointingAtAStoresEngineAreTheAgentsAndGiveTheOwnerTheDefault(t *testing.T) {
	ctx := context.Background()
	home := filepath.Join(t.TempDir(), "home")
	base := filepath.Join(t.TempDir(), "store", engineDirName)
	old := filepath.Join(t.TempDir(), "old-store", engineDirName)
	settings := filepath.Join(home, "wslc", "settings.yaml")
	if err := writeEngineSettings(settings, map[string]string{engineSettingsKey: filepath.Join(old, "r1"), engineMaxKey: "1000GB"}); err != nil {
		t.Fatal(err)
	}
	if err := writeEngineSettings(settings+".before-230a0a6", map[string]string{engineSettingsKey: old, engineMaxKey: "1000GB"}); err != nil {
		t.Fatal(err)
	}
	f := &fakeWslc{t: t, base: base, ours: "s", next: 1, running: map[string]string{"1": "s"}, settings: settings}
	g := &wslcEngine{settings: settings, home: home, run: f.run}
	g.servedBases([]string{base, old})
	if _, err := g.keep(ctx, base, 0, func() bool { return false }); err != nil {
		t.Fatal(err)
	}
	for _, key := range engineSettingKeys {
		if v, _ := readEngineSetting(settings, key); v != "" {
			t.Fatalf("%s %q left: an agent's engine taken as the owner's", key, v)
		}
	}
	owner, err := g.ownerSettings(base)
	if err != nil || len(owner) != 0 {
		t.Fatalf("owner %v %v, want wslc's default", owner, err)
	}
	if !within(filepath.Join(old, "agent-g3", "x"), old) || within(filepath.Join(filepath.Dir(old), "engine2"), old) {
		t.Fatal("within")
	}
}
