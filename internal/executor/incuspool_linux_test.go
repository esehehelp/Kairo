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

func TestAnIncusExecutorsContainersGoInAPoolOnItsContainersStore(t *testing.T) {
	root := filepath.Join(t.TempDir(), "store")
	units, mounts := t.TempDir(), t.TempDir()
	var calls, ran []string
	pools := map[string]bool{}
	mounted := map[string]bool{}
	g := &incusEngine{
		run: func(_ context.Context, args ...string) ([]byte, error) {
			call := strings.Join(args, " ")
			calls = append(calls, call)
			switch {
			case args[0] == "query":
				if pools[strings.TrimPrefix(args[1], "/1.0/storage-pools/")] {
					return []byte("{}"), nil
				}
				return nil, errors.New("incus query: exit status 1: Error: Storage pool not found")
			case args[0] == "storage" && args[1] == "create":
				pools[args[2]] = true
				return nil, nil
			}
			return nil, errors.New("unexpected incus " + call)
		},
		sh: func(_ context.Context, name string, args ...string) ([]byte, error) {
			ran = append(ran, name+" "+strings.Join(args, " "))
			switch name {
			case "systemd-escape":
				return []byte("var-lib-kairo-engine-kairo\\x2dv.mount\n"), nil
			case "systemctl":
				if args[0] == "enable" {
					mounted[filepath.Join(mounts, "kairo-v")] = true
				}
			case "btrfs":
				if args[1] == "create" {
					return nil, os.MkdirAll(args[2], 0o755)
				}
			}
			return nil, nil
		},
		mounted: func(dir string) bool { return mounted[dir] },
		units:   units,
		mounts:  mounts,
	}
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	e.Kind = "incus"
	e.incus = g
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root, Containers: true}, fs: localStoreFS{}, usable: true}}
	e.keepEngine(context.Background())
	image := filepath.Join(engineBase(root), incusImageName)
	dir := filepath.Join(mounts, "kairo-v")
	if e.incusPool() != "kairo-v" {
		t.Fatalf("pool %q, ran %v, calls %v\n%s", e.incusPool(), ran, calls, logs.String())
	}
	want := []string{
		"mkfs.btrfs -q -f " + image,
		"systemd-escape --path --suffix=mount " + dir,
		"systemctl daemon-reload",
		"systemctl enable --now var-lib-kairo-engine-kairo\\x2dv.mount",
		"btrfs subvolume create " + filepath.Join(dir, "pool"),
		"btrfs subvolume sync " + dir,
		"fstrim " + dir,
	}
	if strings.Join(ran, "\n") != strings.Join(want, "\n") {
		t.Fatalf("ran\n%s\nwant\n%s", strings.Join(ran, "\n"), strings.Join(want, "\n"))
	}
	if calls[len(calls)-1] != "storage create kairo-v btrfs source="+filepath.Join(dir, "pool") {
		t.Fatalf("calls %v", calls)
	}
	unit, err := os.ReadFile(filepath.Join(units, "var-lib-kairo-engine-kairo\\x2dv.mount"))
	if err != nil || !strings.Contains(string(unit), "What="+image) || !strings.Contains(string(unit), "Where="+dir) ||
		!strings.Contains(string(unit), "Options=loop,discard=async,noatime") || !strings.Contains(string(unit), "RequiresMountsFor="+engineBase(root)) ||
		!strings.Contains(string(unit), "Before=incus.service") || !strings.Contains(string(unit), "WantedBy=incus.service") {
		t.Fatalf("unit %v:\n%s", err, unit)
	}
	if fi, err := os.Stat(image); err != nil || fi.Size() < 1e9 || allocatedBytes(fi) > 1<<20 || engineBytes(engineBase(root)) > 1<<20 {
		t.Fatalf("its file is not sparse or counted at its size: %v %v %d", fi, err, engineBytes(engineBase(root)))
	}
	ran, calls = nil, nil
	g.at = g.at.AddDate(0, 0, -1)
	e.keepEngine(context.Background())
	if len(ran) != 0 || len(calls) != 1 || e.incusPool() != "kairo-v" {
		t.Fatalf("made again: %v %v", ran, calls)
	}
	g.at, g.trimmed = g.at.AddDate(0, 0, -1), g.trimmed.AddDate(0, 0, -1)
	ran = nil
	e.keepEngine(context.Background())
	if strings.Join(ran, ",") != "btrfs subvolume sync "+dir+",fstrim "+dir {
		t.Fatalf("not trimmed again: %v", ran)
	}
	mounted[dir] = false
	g.at = g.at.AddDate(0, 0, -1)
	ran = nil
	e.keepEngine(context.Background())
	if len(ran) < 2 || ran[1] != "systemctl enable --now var-lib-kairo-engine-kairo\\x2dv.mount" {
		t.Fatalf("not mounted again: %v", ran)
	}
	e.storeWork().stores = nil
	g.at = g.at.AddDate(0, 0, -1)
	e.keepEngine(context.Background())
	if e.incusPool() != "" {
		t.Fatalf("a pool with no containers store: %q", e.incusPool())
	}
}
