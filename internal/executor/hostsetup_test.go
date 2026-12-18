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
