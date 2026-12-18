package executor

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"kairo/internal/machine"
)

const secretsTmpfsLine = "36 25 0:32 / /run/kairo/secrets rw,nosuid,nodev,noexec,relatime shared:5 - tmpfs tmpfs rw,mode=700,noswap\n"

func TestHostSetupMakesThePoolItsTrimTimerAndTheSecretsTmpfsAndThenChangesNothing(t *testing.T) {
	f, g := newFakePoolHost(t, true)
	root := filepath.Join(t.TempDir(), "store")
	info := ""
	busy := false
	var locked []string
	h := &hostSetter{engine: g, total: func(string) int64 { return 200e9 }, mountinfo: func() (string, error) { return info, nil }, noswap: true,
		owner: func(string) (int, int, error) { return 0, 0, nil },
		inUse: func(string) (bool, error) {
			locked = append(locked, "in-use")
			return busy, nil
		},
		lock: func(exclusive bool) (func(), error) {
			if !exclusive {
				t.Fatal("the secrets' lock taken shared to mount them again")
			}
			locked = append(locked, "lock")
			f.ran = append(f.ran, "lock")
			return func() {
				locked = append(locked, "unlock")
				f.ran = append(f.ran, "unlock")
			}, nil
		}}
	setup := HostSetup{Stores: []machine.Store{{ID: "v", Class: machine.StoreVolatile, Root: root, Containers: true}}, Incus: true}
	lines, err := h.setUp(context.Background(), setup)
	if err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(lines, "\n"))
	}
	dir := filepath.Join(f.mounts, "kairo-v")
	want := []string{
		"mkfs.btrfs -q -f " + filepath.Join(engineBase(root), incusImageName),
		"systemd-escape --path --suffix=mount " + dir,
		"systemctl daemon-reload",
		"systemctl enable --now var-lib-kairo-engine-kairo\\x2dv.mount",
		"btrfs subvolume create " + filepath.Join(dir, "pool"),
		"systemctl daemon-reload",
		"systemctl enable --now kairo-trim-kairo-v.timer",
		"systemd-escape --path --suffix=mount " + secretsRoot,
		"systemctl daemon-reload",
		"systemctl enable --now run-kairo-secrets.mount",
	}
	if strings.Join(f.ran, "\n") != strings.Join(want, "\n") {
		t.Fatalf("ran\n%s\nwant\n%s", strings.Join(f.ran, "\n"), strings.Join(want, "\n"))
	}
	if !f.pools["kairo-v"] || len(lines) != 3 {
		t.Fatalf("pools %v, said %q", f.pools, lines)
	}
	if s := f.unit(t, "kairo-trim-kairo-v.service"); !strings.Contains(s, "ExecStart=btrfs subvolume sync "+dir+"\n") || !strings.Contains(s, "ExecStart=fstrim "+dir+"\n") ||
		!strings.Contains(s, "Type=oneshot") || !strings.Contains(s, "RequiresMountsFor="+dir) {
		t.Fatalf("trim service:\n%s", s)
	}
	if s := f.unit(t, "kairo-trim-kairo-v.timer"); !strings.Contains(s, "OnUnitActiveSec=30min") || !strings.Contains(s, "WantedBy=timers.target") {
		t.Fatalf("trim timer:\n%s", s)
	}
	if s := f.unit(t, "run-kairo-secrets.mount"); !strings.Contains(s, "Where=/run/kairo/secrets\n") || !strings.Contains(s, "Type=tmpfs\n") ||
		!strings.Contains(s, "Options=mode=0700,uid=0,gid=0,nosuid,nodev,noexec,noswap\n") {
		t.Fatalf("secrets mount:\n%s", s)
	}
	for _, line := range f.ran {
		if strings.HasPrefix(line, "fstrim") {
			t.Fatalf("the setup trimmed the pool itself: %q", f.ran)
		}
	}

	f.ran, info = nil, secretsTmpfsLine
	if lines, err = h.setUp(context.Background(), setup); err != nil {
		t.Fatal(err)
	}
	want = []string{"systemctl enable --now kairo-trim-kairo-v.timer", "systemd-escape --path --suffix=mount " + secretsRoot, "systemctl enable run-kairo-secrets.mount"}
	if strings.Join(f.ran, "\n") != strings.Join(want, "\n") || !strings.Contains(strings.Join(lines, "\n"), "in place") {
		t.Fatalf("a second setup ran\n%s\nand said %q", strings.Join(f.ran, "\n"), lines)
	}

	f.ran, busy = nil, true
	setup.OwnerUID, setup.OwnerGID = 999, 998
	if _, err = h.setUp(context.Background(), setup); err == nil || !strings.Contains(err.Error(), "holds the secrets of attempts that run") {
		t.Fatalf("a tmpfs of another owner holding secrets: %v", err)
	}
	if strings.Join(locked, ",") != "lock,in-use,unlock" {
		t.Fatalf("whether the secrets are in use was not asked under their lock: %q", locked)
	}
	for _, line := range f.ran {
		if strings.HasPrefix(line, "umount") {
			t.Fatalf("a tmpfs holding secrets was unmounted: %q", f.ran)
		}
	}
	f.ran, busy = nil, false
	if lines, err = h.setUp(context.Background(), setup); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.unit(t, "run-kairo-secrets.mount"), "uid=999,gid=998") || strings.Join(f.ran[len(f.ran)-4:], ",") != "lock,umount "+secretsRoot+",systemctl start run-kairo-secrets.mount,unlock" ||
		!strings.Contains(lines[len(lines)-1], "mounted again") {
		t.Fatalf("another owner: the tmpfs not mounted again under the secrets' lock: ran %q, said %q", f.ran, lines)
	}

	f.ran = nil
	setup.Stores = []machine.Store{{ID: "d", Class: machine.StoreDurable, Root: root}}
	if lines, err = h.setUp(context.Background(), setup); err != nil || !strings.Contains(lines[0], "no pool of its own") {
		t.Fatalf("no store for containers: %v %q", err, lines)
	}
	for _, line := range f.ran {
		if strings.Contains(line, "x2dv") || strings.Contains(line, "kairo-trim") {
			t.Fatalf("a pool was kept with no store for containers: %q", f.ran)
		}
	}
}
