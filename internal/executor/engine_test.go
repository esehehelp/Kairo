package executor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestTheEnginesSettingsAreWrittenKeepingTheRest(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wslc", "settings.yaml")
	if v, err := readEngineSetting(path, engineSettingsKey); err != nil || v != "" {
		t.Fatalf("no file: %q %v", v, err)
	}
	if err := writeEngineSettings(path, map[string]string{engineSettingsKey: `F:\_kairo-volatile\engine`, engineMaxKey: "500GB"}); err != nil {
		t.Fatal(err)
	}
	body, _ := os.ReadFile(path)
	if string(body) != "session:\n  maxStorageSize: '500GB'\n  storagePath: 'F:\\_kairo-volatile\\engine'\n" {
		t.Fatalf("written:\n%s", body)
	}
	if v, err := readEngineSetting(path, engineSettingsKey); err != nil || v != `F:\_kairo-volatile\engine` {
		t.Fatalf("read back: %q %v", v, err)
	}
	template := "# wslc user settings\r\nsession:\r\n    # cpuCount: default\r\n    memorySize: 16GB # the owner's\r\n    storagePath: default\r\n\r\n# credentialStore: wincred\r\ncredentialStore: file\r\n"
	if err := os.WriteFile(path, []byte(template), 0o644); err != nil {
		t.Fatal(err)
	}
	if v, err := readEngineSetting(path, engineSettingsKey); err != nil || v != "" {
		t.Fatalf("default: %q %v", v, err)
	}
	if v, err := readEngineSetting(path, "memorySize"); err != nil || v != "16GB" {
		t.Fatalf("memorySize: %q %v", v, err)
	}
	if err := writeEngineSettings(path, map[string]string{engineSettingsKey: `D:\it's`, engineMaxKey: "20GB"}); err != nil {
		t.Fatal(err)
	}
	body, _ = os.ReadFile(path)
	want := "# wslc user settings\r\nsession:\r\n    # cpuCount: default\r\n    memorySize: 16GB # the owner's\r\n    storagePath: 'D:\\it''s'\r\n    maxStorageSize: '20GB'\r\n\r\n# credentialStore: wincred\r\ncredentialStore: file\r\n"
	if string(body) != want {
		t.Fatalf("rewritten:\n%q\nwant\n%q", body, want)
	}
	if v, err := readEngineSetting(path, engineSettingsKey); err != nil || v != `D:\it's` {
		t.Fatalf("quoted: %q %v", v, err)
	}
	if err := os.WriteFile(path, []byte("credentialStore: file\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeEngineSettings(path, map[string]string{engineSettingsKey: `E:\x`}); err != nil {
		t.Fatal(err)
	}
	if body, _ = os.ReadFile(path); string(body) != "credentialStore: file\nsession:\n  storagePath: 'E:\\x'\n" {
		t.Fatalf("no session block:\n%s", body)
	}
}

func TestSessionsAreReadFromWslcsTable(t *testing.T) {
	out := "[wslc] Found 2 sessions\nID   作成者 PID   表示名\n1    14060     wslc-cli-admin-admin\n2    9212      wslc-cli-admin\n"
	got := parseSessions([]byte(out))
	if len(got) != 2 || got["1"] != "wslc-cli-admin-admin" || got["2"] != "wslc-cli-admin" {
		t.Fatalf("%v", got)
	}
}

type fakeWslc struct {
	t             *testing.T
	base          string
	ours          string
	next          int
	running       map[string]string
	calls         []string
	images        string
	failTerminate bool
	settings      string
	madeUnder     []string
}

func (f *fakeWslc) run(_ context.Context, args ...string) ([]byte, error) {
	call := strings.Join(args, " ")
	f.calls = append(f.calls, call)
	switch {
	case call == "system session list":
		var b strings.Builder
		b.WriteString("ID   作成者 PID   表示名\n")
		ids := make([]string, 0, len(f.running))
		for id := range f.running {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			fmt.Fprintf(&b, "%s    100     %s\n", id, f.running[id])
		}
		return []byte(b.String()), nil
	case call == "system session terminate":
		if f.failTerminate {
			return nil, errors.New("E_FAIL")
		}
		for id, name := range f.running {
			if name == f.ours {
				delete(f.running, id)
				return nil, nil
			}
		}
		return nil, errors.New("no session")
	case strings.HasPrefix(call, "list"):
		for _, name := range f.running {
			if name == f.ours {
				return nil, nil
			}
		}
		f.next++
		f.running[fmt.Sprint(f.next)] = f.ours
		if f.settings != "" {
			under, _ := readEngineSetting(f.settings, engineSettingsKey)
			f.madeUnder = append(f.madeUnder, under)
		}
		dir := sessionDir(f.base, f.ours)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			f.t.Fatal(err)
		}
		if !exists(filepath.Join(dir, "storage.vhdx")) {
			if err := os.WriteFile(filepath.Join(dir, "storage.vhdx"), make([]byte, 10), 0o644); err != nil {
				f.t.Fatal(err)
			}
		}
		return nil, nil
	case call == "images --format json":
		if f.images == "" {
			return nil, errors.New("wslc images: session not answering")
		}
		return []byte(f.images), nil
	}
	return nil, fmt.Errorf("unexpected wslc %s", call)
}

func (f *fakeWslc) restarts() int {
	n := 0
	for _, c := range f.calls {
		if c == "system session terminate" {
			n++
		}
	}
	return n
}

func disk(t *testing.T, dir, name string, size int) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), make([]byte, size), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestTheEnginesSessionMovesToItsStoreWhenNothingRuns(t *testing.T) {
	ctx := context.Background()
	home := filepath.Join(t.TempDir(), "home")
	base := filepath.Join(t.TempDir(), "store", engineDirName)
	disk(t, sessionDir(home, "wslc-cli-admin-admin"), "storage.vhdx", 300)
	disk(t, sessionDir(home, "wslc-cli-admin-admin"), "swap.vhdx", 200)
	disk(t, sessionDir(home, "wslc-cli-admin"), "storage.vhdx", 100)
	settings := filepath.Join(home, "wslc", "settings.yaml")
	f := &fakeWslc{t: t, base: base, ours: "wslc-cli-admin-admin", next: 2, running: map[string]string{"1": "wslc-cli-admin-admin", "2": "wslc-cli-admin"}, settings: settings}
	g := &wslcEngine{settings: settings, home: home, run: f.run}
	idle := false
	done, err := g.keep(ctx, base, 4000e9, func() bool { return idle })
	if err != nil || len(done) != 0 {
		t.Fatalf("busy: %v %v", done, err)
	}
	if v, _ := readEngineSetting(g.settings, engineSettingsKey); v != "" {
		t.Fatalf("the owner's storagePath changed while nothing was started: %q", v)
	}
	if f.restarts() != 0 || !exists(filepath.Join(sessionDir(home, "wslc-cli-admin-admin"), "storage.vhdx")) {
		t.Fatalf("restarted while busy: %v", f.calls)
	}
	idle = true
	done, err = g.keep(ctx, base, 4000e9, func() bool { return idle })
	if err != nil || len(done) != 2 || !strings.Contains(done[0], "linked from") || !strings.Contains(done[1], "moved under "+base) || !strings.Contains(done[1], "500 B") {
		t.Fatalf("idle: %v %v", done, err)
	}
	if target, ok := linkTarget(sessionDir(base, "wslc-cli-admin-admin")); !ok || !samePlace(target, genDir(base, 1)) || readGeneration(base) != 1 {
		t.Fatalf("its session's directory links to %q (%v), generation %d", target, ok, readGeneration(base))
	}
	if exists(sessionDir(home, "wslc-cli-admin-admin")) {
		t.Fatal("its old disks kept")
	}
	if !exists(filepath.Join(sessionDir(home, "wslc-cli-admin"), "storage.vhdx")) {
		t.Fatal("another session's disk removed")
	}
	if readEngineSession(base) != "wslc-cli-admin-admin" || !exists(filepath.Join(sessionDir(base, "wslc-cli-admin-admin"), "storage.vhdx")) {
		t.Fatalf("session not recorded or not started under the store: %v", f.calls)
	}
	if len(f.madeUnder) != 1 || f.madeUnder[0] != base {
		t.Fatalf("its session made under %v", f.madeUnder)
	}
	for _, key := range engineSettingKeys {
		if v, _ := readEngineSetting(g.settings, key); v != "" {
			t.Fatalf("%s left %q once its session started", key, v)
		}
	}
	f.calls = nil
	if done, err = g.keep(ctx, base, 4000e9, func() bool { return idle }); err != nil || len(done) != 0 || f.restarts() != 0 {
		t.Fatalf("again: %v %v %v", done, err, f.calls)
	}
}

func TestTheEnginesOldDisksGoWithoutARestartOnceItRunsOnItsStore(t *testing.T) {
	ctx := context.Background()
	home := filepath.Join(t.TempDir(), "home")
	base := filepath.Join(t.TempDir(), "store", engineDirName)
	disk(t, sessionDir(home, "s"), "storage.vhdx", 30)
	disk(t, sessionDir(base, "s"), "storage.vhdx", 10)
	if err := writeEngineSession(base, "s"); err != nil {
		t.Fatal(err)
	}
	f := &fakeWslc{t: t, base: base, ours: "s", next: 1, running: map[string]string{"1": "s"}}
	g := &wslcEngine{settings: filepath.Join(home, "wslc", "settings.yaml"), home: home, run: f.run}
	done, err := g.keep(ctx, base, 0, func() bool { return false })
	if err != nil || len(done) != 1 || !strings.Contains(done[0], "old session disks") || exists(sessionDir(home, "s")) || f.restarts() != 0 {
		t.Fatalf("%v %v %v", done, err, f.calls)
	}
}

func TestTheEnginesSessionIsMadeAgainWhenItsDisksGrewPastItsImages(t *testing.T) {
	ctx := context.Background()
	slack, swap := engineDiskSlack, engineSwapMost
	engineDiskSlack, engineSwapMost = 100, 1000
	t.Cleanup(func() { engineDiskSlack, engineSwapMost = slack, swap })
	home := filepath.Join(t.TempDir(), "home")
	base := filepath.Join(t.TempDir(), "store", engineDirName)
	disk(t, sessionDir(base, "s"), "storage.vhdx", 500)
	if err := writeEngineSession(base, "s"); err != nil {
		t.Fatal(err)
	}
	f := &fakeWslc{t: t, base: base, ours: "s", next: 1, running: map[string]string{"1": "s", "2": "other"}, images: `{"Size":"450B"}` + "\n"}
	g := &wslcEngine{settings: filepath.Join(home, "wslc", "settings.yaml"), home: home, run: f.run}
	done, err := g.keep(ctx, base, 0, func() bool { return true })
	if err != nil || len(done) != 2 || !strings.Contains(done[0], "linked from") || f.restarts() != 1 {
		t.Fatalf("its session's directory made a link: %v %v %v", done, err, f.calls)
	}
	if size, _ := fileSize(filepath.Join(genDir(base, 1), "storage.vhdx")); size != 500 {
		t.Fatalf("its disk not kept when its directory became a link: %d", size)
	}
	f.calls = nil
	if done, err := g.keep(ctx, base, 0, func() bool { return true }); err != nil || len(done) != 0 || f.restarts() != 0 {
		t.Fatalf("within its images and slack: %v %v %v", done, err, f.calls)
	}
	f.images = `{"Size":"300B"}` + "\n" + `{"Size":"50B"}` + "\n"
	if done, err := g.keep(ctx, base, 0, func() bool { return false }); err != nil || len(done) != 0 || f.restarts() != 0 {
		t.Fatalf("made again while busy: %v %v %v", done, err, f.calls)
	}
	done, err = g.keep(ctx, base, 0, func() bool { return true })
	if err != nil || len(done) != 2 || !strings.Contains(done[1], "made again") || !strings.Contains(done[1], "its images 350 B") || readGeneration(base) != 2 {
		t.Fatalf("%v %v %v", done, err, f.calls)
	}
	if size, _ := fileSize(filepath.Join(genDir(base, 1), "storage.vhdx")); size != 500 {
		t.Fatalf("the old generation's disk removed before its sweep: %d", size)
	}
	if size, _ := fileSize(filepath.Join(sessionDir(base, "s"), "storage.vhdx")); size != 10 {
		t.Fatalf("its disk is %d bytes", size)
	}
	disk(t, sessionDir(base, "s"), "storage.vhdx", 500)
	f.images, f.calls = "", nil
	if done, err = g.keep(ctx, base, 0, func() bool { return true }); err == nil || !strings.Contains(err.Error(), "not compared with its images") || f.restarts() != 0 {
		t.Fatalf("images not read: %v %v %v", done, err, f.calls)
	}
	disk(t, sessionDir(base, "s"), "storage.vhdx", 10)
	disk(t, sessionDir(base, "s"), "swap.vhdx", 2000)
	f.images = `{"Size":"1GB"}` + "\n"
	if done, err = g.keep(ctx, base, 0, func() bool { return true }); err != nil || len(done) != 2 || !strings.Contains(done[1], "swap disk") || exists(filepath.Join(sessionDir(base, "s"), "swap.vhdx")) {
		t.Fatalf("swap: %v %v", done, err)
	}
}

func TestTheEnginesSessionIsNotTouchedWhenItCannotBeToldApart(t *testing.T) {
	ctx := context.Background()
	home := filepath.Join(t.TempDir(), "home")
	base := filepath.Join(t.TempDir(), "store", engineDirName)
	disk(t, sessionDir(home, "mine"), "storage.vhdx", 30)
	disk(t, sessionDir(home, "theirs"), "storage.vhdx", 30)
	f := &fakeWslc{t: t, base: base, ours: "mine", next: 2, running: map[string]string{"1": "mine", "2": "theirs"}, failTerminate: true}
	g := &wslcEngine{settings: filepath.Join(home, "wslc", "settings.yaml"), home: home, run: f.run}
	done, err := g.keep(ctx, base, 0, func() bool { return true })
	if err == nil || !strings.Contains(err.Error(), "not terminated") || !strings.Contains(err.Error(), "E_FAIL") {
		t.Fatalf("%v %v", done, err)
	}
	if !exists(sessionDir(home, "mine")) || !exists(sessionDir(home, "theirs")) {
		t.Fatal("a disk removed though no session ended")
	}
	f.failTerminate = false
	if _, err := g.keep(ctx, base, 0, func() bool { return true }); err != nil {
		t.Fatal(err)
	}
	if !exists(sessionDir(home, "theirs")) {
		t.Fatal("another session's disks removed")
	}
	if exists(sessionDir(home, "mine")) {
		t.Fatal("its own old disks kept")
	}
}

func TestRemovingAnEnginesDisksStaysInItsSessionsDirectory(t *testing.T) {
	dir := t.TempDir()
	for _, bad := range []string{filepath.Join(dir, "a:b"), filepath.Join(dir, "a*b")} {
		if _, err := removeEngineDisks(bad); !errors.Is(err, errOutsideRoot) {
			t.Fatalf("%s: %v", bad, err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "s", "storage.vhdx"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := removeEngineDisks(filepath.Join(dir, "s")); !errors.Is(err, errScratchLink) {
		t.Fatalf("a directory named as a disk: %v", err)
	}
}

func TestTheEnginesMaxSizeIsHalfItsDisk(t *testing.T) {
	for total, want := range map[int64]string{0: "1000GB", 4000e9: "1000GB", 1000e9: "500GB", 1e9: "1GB"} {
		if got := engineMaxSize(total); got != want {
			t.Fatalf("%d: %s, want %s", total, got, want)
		}
	}
}

func TestTheEnginesBytesAreItsSessionsDisks(t *testing.T) {
	base := filepath.Join(t.TempDir(), engineDirName)
	if engineBytes(base) != 0 {
		t.Fatal("bytes with no engine directory")
	}
	disk(t, sessionDir(base, "a"), "storage.vhdx", 300)
	disk(t, sessionDir(base, "b"), "swap.vhdx", 20)
	if err := writeEngineSession(base, "a"); err != nil {
		t.Fatal(err)
	}
	var want int64
	for _, p := range []string{filepath.Join(sessionDir(base, "a"), "storage.vhdx"), filepath.Join(sessionDir(base, "b"), "swap.vhdx"), filepath.Join(base, engineSessionFile)} {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		want += allocatedBytes(fi)
	}
	if got := engineBytes(base); got != want || want < 322 {
		t.Fatalf("%d, want %d", got, want)
	}
}

func TestAWedgedEngineIsToldByItsSharingViolation(t *testing.T) {
	for problem, want := range map[string]bool{
		"wslc volume: exit status 1: ERROR_SHARING_VIOLATION":                             true,
		"The process cannot access the file because it is being used by another process.": true,
		"HRESULT 0x80070020":         true,
		"wslc volume: exit status 1": false,
	} {
		if got := engineWedged(problem); got != want {
			t.Errorf("%q: %v", problem, got)
		}
	}
	base := t.TempDir()
	for dir, want := range map[string]bool{
		genDir(base, 1):                                true,
		genDir(base, 2):                                false,
		filepath.Join(base, "retired-4"):               true,
		sessionDir(base, "s"):                          true,
		sessionDir(filepath.Join(base, "r3"), "s"):     true,
		filepath.Join(base, "wslc"):                    false,
		filepath.Join(filepath.Dir(base), "elsewhere"): false,
		sessionDir(filepath.Join(base, "x"), "s"):      false,
	} {
		if got := retirable(base, dir, 2, "s"); got != want {
			t.Errorf("%s retirable %v", dir, got)
		}
	}
	for _, dir := range []string{sessionDir(base, "theirs"), sessionDir(filepath.Join(base, "r3"), "theirs")} {
		if retirable(base, dir, 2, "s") || retirable(base, dir, 2, "") {
			t.Errorf("another session's %s retirable", dir)
		}
	}
	if retirable(base, sessionDir(base, "s"), 2, "") {
		t.Error("a session directory retirable with its own session unknown")
	}
}

func TestAnotherSessionsDirectoryIsNeverSweptEvenWhenRetired(t *testing.T) {
	base := filepath.Join(t.TempDir(), engineDirName)
	disk(t, sessionDir(base, "theirs"), "storage.vhdx", 40)
	disk(t, sessionDir(filepath.Join(base, "r1"), "theirs"), "storage.vhdx", 40)
	disk(t, sessionDir(base, "mine"), "storage.vhdx", 30)
	if err := writeEngineSession(base, "mine"); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{sessionDir(base, "theirs"), sessionDir(filepath.Join(base, "r1"), "theirs"), sessionDir(base, "mine")} {
		if err := retire(base, dir); err != nil {
			t.Fatal(err)
		}
	}
	g := &wslcEngine{}
	g.sweep(base)
	if !exists(filepath.Join(sessionDir(base, "theirs"), "storage.vhdx")) || !exists(filepath.Join(sessionDir(filepath.Join(base, "r1"), "theirs"), "storage.vhdx")) {
		t.Fatal("another session's disks swept")
	}
	if exists(sessionDir(base, "mine")) {
		t.Fatal("its own retired directory not swept")
	}
}

func TestAnIdleEnginesSessionIsStartedAgainWhenItsVMHoldsRAMTheHostIsShortOf(t *testing.T) {
	ctx := context.Background()
	home := filepath.Join(t.TempDir(), "home")
	base := filepath.Join(t.TempDir(), "store", engineDirName)
	disk(t, sessionDir(base, "s"), "storage.vhdx", 500)
	if err := writeEngineSession(base, "s"); err != nil {
		t.Fatal(err)
	}
	f := &fakeWslc{t: t, base: base, ours: "s", next: 1, running: map[string]string{"1": "s", "2": "other"}, images: `{"Size":"450B"}` + "\n"}
	total, free, resident := int64(32<<30), int64(16<<30), int64(12<<30)
	g := &wslcEngine{settings: filepath.Join(home, "wslc", "settings.yaml"), home: home, run: f.run,
		ram: func(session string) (int64, int64, int64, bool) { return total, free, resident, session == "s" }}
	if _, err := g.keep(ctx, base, 0, func() bool { return true }); err != nil || f.restarts() != 1 {
		t.Fatalf("its session's directory made a link: %v %v", err, f.calls)
	}
	generation := readGeneration(base)
	f.calls = nil
	if done, err := g.keep(ctx, base, 0, func() bool { return true }); err != nil || len(done) != 0 || f.restarts() != 0 {
		t.Fatalf("started again while the host has RAM: %v %v %v", done, err, f.calls)
	}
	free = 2 << 30
	disk(t, genDir(base, generation+5), "storage.vhdx", 70)
	g.swept = time.Time{}
	if done, err := g.keep(ctx, base, 0, func() bool { return false }); err != nil || len(done) != 1 || !strings.Contains(done[0], "old session disks") || f.restarts() != 0 {
		t.Fatalf("started again, or not swept, while busy: %v %v %v", done, err, f.calls)
	}
	if exists(genDir(base, generation+5)) {
		t.Fatal("an old generation not swept while its VM held RAM the host was short of and work ran")
	}
	done, err := g.keep(ctx, base, 0, func() bool { return true })
	if err != nil || len(done) != 1 || !strings.Contains(done[0], "started again with nothing running, its disks kept: its VM held 12.0 GiB of RAM while the host had 2.0 GiB of 32.0 GiB free") || f.restarts() != 1 {
		t.Fatalf("not started again for the RAM its VM holds: %v %v %v", done, err, f.calls)
	}
	if size, _ := fileSize(filepath.Join(sessionDir(base, "s"), "storage.vhdx")); size != 500 || readGeneration(base) != generation {
		t.Fatalf("its disk is %d bytes in generation %d (was %d)", size, readGeneration(base), generation)
	}
	f.calls = nil
	if done, err := g.keep(ctx, base, 0, func() bool { return true }); err != nil || len(done) != 0 || f.restarts() != 0 {
		t.Fatalf("started again within %s of the last: %v %v %v", engineRAMRestartIn, done, err, f.calls)
	}
	g.ramAt = time.Now().Add(-engineRAMRestartIn)
	resident = engineVMOverhead + engineVMSlackMost - 1
	if done, err := g.keep(ctx, base, 0, func() bool { return true }); err != nil || len(done) != 0 || f.restarts() != 0 {
		t.Fatalf("started again for a VM holding little: %v %v %v", done, err, f.calls)
	}
}
