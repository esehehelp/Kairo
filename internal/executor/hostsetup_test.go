package executor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"kairo/internal/machine"
)

type fakePoolHost struct {
	units, mounts  string
	ran            []string
	pools          map[string]bool
	mounted        map[string]bool
	timer, service string
}

func (f *fakePoolHost) making() []string {
	var out []string
	for _, line := range f.ran {
		if !strings.HasPrefix(line, "systemctl is-") {
			out = append(out, line)
		}
	}
	return out
}

func newFakePoolHost(t *testing.T, privileged bool) (*fakePoolHost, *incusEngine) {
	f := &fakePoolHost{units: t.TempDir(), mounts: t.TempDir(), pools: map[string]bool{}, mounted: map[string]bool{}, timer: "active", service: "inactive"}
	g := &incusEngine{
		run: func(_ context.Context, args ...string) ([]byte, error) {
			switch {
			case args[0] == "query":
				if f.pools[strings.TrimPrefix(args[1], "/1.0/storage-pools/")] {
					return []byte("{}"), nil
				}
				return nil, errors.New("incus query: exit status 1: Error: Storage pool not found")
			case args[0] == "storage" && args[1] == "create":
				f.pools[args[2]] = true
				return nil, nil
			}
			return nil, errors.New("unexpected incus " + strings.Join(args, " "))
		},
		sh: func(_ context.Context, name string, args ...string) ([]byte, error) {
			f.ran = append(f.ran, name+" "+strings.Join(args, " "))
			switch name {
			case "systemd-escape":
				if args[len(args)-1] == secretsRoot {
					return []byte("run-kairo-secrets.mount\n"), nil
				}
				return []byte("var-lib-kairo-engine-kairo\\x2dv.mount\n"), nil
			case "systemctl":
				switch {
				case args[0] == "is-active":
					return []byte(f.timer + "\n"), nil
				case args[0] == "is-failed":
					return []byte(f.service + "\n"), nil
				case args[0] == "enable" && strings.HasSuffix(args[len(args)-1], "x2dv.mount"):
					f.mounted[filepath.Join(f.mounts, "kairo-v")] = true
				}
			case "btrfs":
				if args[1] == "create" {
					return nil, os.MkdirAll(args[2], 0o755)
				}
			}
			return nil, nil
		},
		mounted:    func(dir string) bool { return f.mounted[dir] },
		privileged: func() bool { return privileged },
		units:      f.units,
		mounts:     f.mounts,
	}
	return f, g
}

func (f *fakePoolHost) unit(t *testing.T, name string) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(f.units, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func TestAnAgentThatIsNotRootNamesWhatItsPoolLacksAndRunsNothingToMakeIt(t *testing.T) {
	f, g := newFakePoolHost(t, false)
	root := filepath.Join(t.TempDir(), "store")
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	e.Kind = "incus"
	e.incus = g
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root, Containers: true}, fs: localStoreFS{}, usable: true}}
	keep := func() {
		g.at = g.at.AddDate(0, 0, -1)
		e.keepEngine(context.Background())
	}
	keep()
	if e.incusPool() != "" || len(f.ran) != 0 {
		t.Fatalf("pool %q, ran %q", e.incusPool(), f.ran)
	}
	if n := strings.Count(logs.String(), "is not set up"); n != 3 {
		t.Fatalf("%d lines name what the pool lacks, want 3 (its file, its mount, incus's pool):\n%s", n, logs.String())
	}
	for _, missing := range []string{incusImageName, "its file mounted on ", "incus's storage pool kairo-v"} {
		if !strings.Contains(logs.String(), missing) {
			t.Fatalf("%q not said:\n%s", missing, logs.String())
		}
	}
	keep()
	if n := strings.Count(logs.String(), "is not set up"); n != 3 {
		t.Fatalf("the same lack said again:\n%s", logs.String())
	}

	if err := os.MkdirAll(engineBase(root), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(engineBase(root), incusImageName), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(f.mounts, "kairo-v")
	if err := os.MkdirAll(filepath.Join(dir, "pool"), 0o755); err != nil {
		t.Fatal(err)
	}
	f.mounted[dir], f.pools["kairo-v"] = true, true
	logs.Reset()
	keep()
	keep()
	if e.incusPool() != "kairo-v" || len(f.ran) != 0 || strings.Count(logs.String(), "give their space back to no one") != 1 {
		t.Fatalf("a pool set up without its timer: pool %q, ran %q\n%s", e.incusPool(), f.ran, logs.String())
	}
	if err := os.WriteFile(filepath.Join(f.units, "kairo-trim-kairo-v.timer"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	logs.Reset()
	keep()
	if e.incusPool() != "kairo-v" || len(f.making()) != 0 || strings.Contains(logs.String(), "level=WARN") {
		t.Fatalf("a pool set up with its timer: pool %q, ran %q\n%s", e.incusPool(), f.ran, logs.String())
	}
	f.timer = "inactive"
	keep()
	keep()
	if e.incusPool() != "kairo-v" || strings.Count(logs.String(), "kairo-trim-kairo-v.timer is inactive") != 1 {
		t.Fatalf("a timer that does not run is not said once:\n%s", logs.String())
	}
	f.timer, f.service = "active", "failed"
	keep()
	if !strings.Contains(logs.String(), "kairo-trim-kairo-v.service failed when it last ran") || len(f.making()) != 0 {
		t.Fatalf("a trim that failed is not said, or the agent trimmed: ran %q\n%s", f.ran, logs.String())
	}
}

func TestARootAgentWhosePoolsTimerDoesNotRunTrimsItselfAndSaysWhy(t *testing.T) {
	f, g := newFakePoolHost(t, true)
	root := filepath.Join(t.TempDir(), "store")
	if err := os.MkdirAll(engineBase(root), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(engineBase(root), incusImageName), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(f.mounts, "kairo-v")
	if err := os.MkdirAll(filepath.Join(dir, "pool"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.units, "kairo-trim-kairo-v.timer"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	f.mounted[dir], f.pools["kairo-v"] = true, true
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	e.Kind = "incus"
	e.incus = g
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root, Containers: true}, fs: localStoreFS{}, usable: true}}
	e.keepEngine(context.Background())
	if e.incusPool() != "kairo-v" || len(f.making()) != 0 {
		t.Fatalf("a pool whose timer runs: pool %q, ran %q", e.incusPool(), f.ran)
	}
	f.timer = "inactive"
	g.at = g.at.AddDate(0, 0, -1)
	e.keepEngine(context.Background())
	if e.incusPool() != "kairo-v" || strings.Join(f.making(), ",") != "btrfs subvolume sync "+dir+",fstrim "+dir ||
		!strings.Contains(logs.String(), "kairo-trim-kairo-v.timer is inactive") {
		t.Fatalf("a root agent whose timer does not run: pool %q, ran %q\n%s", e.incusPool(), f.ran, logs.String())
	}
}

func TestSetupForAnAgentThatIsNotRootPutsHostHealthInAServiceRunningACopyRootOwns(t *testing.T) {
	previous := secretsRoot
	t.Cleanup(func() { secretsRoot = previous })
	secretsRoot = "/run/kairo/secrets"
	f, g := newFakePoolHost(t, true)
	lib := t.TempDir()
	self := filepath.Join(t.TempDir(), "kairo")
	if err := os.WriteFile(self, []byte("build one"), 0o755); err != nil {
		t.Fatal(err)
	}
	h := &hostSetter{engine: g, total: func(string) int64 { return 0 }, noswap: true,
		mountinfo: func() (string, error) {
			return "36 25 0:32 / /run/kairo/secrets rw,relatime shared:5 - tmpfs tmpfs rw,mode=700\n", nil
		},
		owner: func(string) (int, int, error) { return 999, 998, nil },
		inUse: func(string) (bool, error) { return false, nil },
		lock:  func(bool) (func(), error) { return func() {}, nil },
		lib:   lib, self: func() (string, error) { return self, nil }, trusted: func(string) error { return nil }}
	setup := HostSetup{OwnerUID: 999, OwnerGID: 998}
	lines, err := h.setUp(context.Background(), setup)
	if err != nil {
		t.Fatalf("%v %q", err, lines)
	}
	exe := filepath.Join(lib, "kairo")
	if body, err := os.ReadFile(exe); err != nil || string(body) != "build one" {
		t.Fatalf("the copy %q %v", body, err)
	}
	unit := f.unit(t, "kairo-host-health.service")
	for _, want := range []string{"Type=notify\n", "RuntimeDirectoryPreserve=restart\n", "ExecStart=" + exe + " host-health --group 998\n", "ExecStartPre=+mkdir -p -m 0700 /run/lock/lvm /run/lvm\n", "RuntimeDirectory=kairo-host-health\n", "ProtectSystem=strict\n", "PrivateNetwork=yes\n", "NoNewPrivileges=yes\n", "Restart=always\n", "Before=kairo-agent.service\n"} {
		if !strings.Contains(unit, want) {
			t.Fatalf("%q not in the unit:\n%s", want, unit)
		}
	}
	tail := strings.Join(f.ran[len(f.ran)-3:], ",")
	if tail != "systemctl daemon-reload,systemctl enable kairo-host-health.service,systemctl restart kairo-host-health.service" ||
		!strings.Contains(lines[len(lines)-1], "a copy root owns") {
		t.Fatalf("ran %q, said %q", f.ran, lines)
	}

	f.ran = nil
	if lines, err = h.setUp(context.Background(), setup); err != nil {
		t.Fatal(err)
	}
	for _, line := range f.ran {
		if strings.Contains(line, "restart") || line == "systemctl daemon-reload" {
			t.Fatalf("a second setup restarted or reloaded: %q", f.ran)
		}
	}
	if f.ran[len(f.ran)-1] != "systemctl start kairo-host-health.service" {
		t.Fatalf("a second setup did not see to it that the service runs: %q", f.ran)
	}
	if !strings.Contains(lines[len(lines)-1], "in place") {
		t.Fatalf("a second setup said %q", lines)
	}

	if err := os.WriteFile(self, []byte("build two"), 0o755); err != nil {
		t.Fatal(err)
	}
	f.ran = nil
	if _, err = h.setUp(context.Background(), setup); err != nil {
		t.Fatal(err)
	}
	if body, _ := os.ReadFile(exe); string(body) != "build two" || f.ran[len(f.ran)-1] != "systemctl restart kairo-host-health.service" {
		t.Fatalf("a new build not copied and restarted: %q, ran %q", body, f.ran)
	}

	untrusted := 1
	h.trusted = func(path string) error {
		if path == exe && untrusted > 0 {
			untrusted--
			return errors.New("owned by 1000")
		}
		return nil
	}
	f.ran = nil
	if _, err = h.setUp(context.Background(), setup); err != nil || f.ran[len(f.ran)-1] != "systemctl restart kairo-host-health.service" {
		t.Fatalf("a copy another could change was not put in place again: %v %q", err, f.ran)
	}
	h.trusted = func(path string) error {
		if path == lib {
			return errors.New("it is 1000's")
		}
		return nil
	}
	f.ran = nil
	if _, err = h.setUp(context.Background(), setup); err == nil || !strings.Contains(err.Error(), "would run as root from "+lib+", but it is 1000's") || strings.Contains(strings.Join(f.ran, ","), "kairo-host-health") {
		t.Fatalf("a directory another than root can change: %v %q", err, f.ran)
	}
	h.trusted = func(string) error { return nil }

	f.ran = nil
	h.owner = func(string) (int, int, error) { return 0, 0, nil }
	if lines, err = h.setUp(context.Background(), HostSetup{}); err != nil {
		t.Fatal(err)
	}
	for _, line := range append(f.ran, lines...) {
		if strings.Contains(line, "host-health") {
			t.Fatalf("host-health set up for a root agent: ran %q, said %q", f.ran, lines)
		}
	}
}
