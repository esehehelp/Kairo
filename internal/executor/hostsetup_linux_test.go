package executor

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"kairo/internal/machine"
)

type fakeSecretsMount struct {
	fstype   string
	uid, gid int
	starts   bool
}

func (m *fakeSecretsMount) info() string {
	if m.fstype == "" {
		return ""
	}
	return fmt.Sprintf("36 25 0:32 / /run/kairo/secrets rw,relatime shared:5 - %s %s rw\n", m.fstype, m.fstype)
}

var unitOwner = regexp.MustCompile(`uid=(\d+),gid=(\d+)`)

func TestHostSetupMakesThePoolItsTrimTimerAndTheSecretsTmpfsAndThenChangesNothing(t *testing.T) {
	f, g := newFakePoolHost(t, true)
	root := filepath.Join(t.TempDir(), "store")
	secrets := &fakeSecretsMount{starts: true}
	inner := g.sh
	g.sh = func(ctx context.Context, name string, args ...string) ([]byte, error) {
		out, err := inner(ctx, name, args...)
		call := name + " " + strings.Join(args, " ")
		switch {
		case call == "umount "+secretsRoot:
			secrets.fstype = ""
		case secrets.starts && (call == "systemctl enable --now run-kairo-secrets.mount" || call == "systemctl start run-kairo-secrets.mount"):
			m := unitOwner.FindStringSubmatch(f.unit(t, "run-kairo-secrets.mount"))
			secrets.fstype = "tmpfs"
			secrets.uid, _ = strconv.Atoi(m[1])
			secrets.gid, _ = strconv.Atoi(m[2])
		}
		return out, err
	}
	busy := false
	var locked []string
	self := filepath.Join(t.TempDir(), "kairo")
	if err := os.WriteFile(self, []byte("a build"), 0o755); err != nil {
		t.Fatal(err)
	}
	h := &hostSetter{engine: g, total: func(string) int64 { return 200e9 }, mountinfo: func() (string, error) { return secrets.info(), nil }, noswap: true,
		lib: t.TempDir(), self: func() (string, error) { return self, nil }, trusted: func(string) error { return nil },
		owner: func(string) (int, int, error) { return secrets.uid, secrets.gid, nil },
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

	f.ran = nil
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
	if strings.Join(locked, ",") != "lock,in-use,unlock" || !strings.Contains(f.unit(t, "run-kairo-secrets.mount"), "uid=0,gid=0") {
		t.Fatalf("a refused setup asked outside the lock (%q) or changed the unit:\n%s", locked, f.unit(t, "run-kairo-secrets.mount"))
	}
	for _, line := range f.ran {
		if strings.HasPrefix(line, "umount") || line == "systemctl daemon-reload" {
			t.Fatalf("a refused setup changed something: %q", f.ran)
		}
	}

	f.ran, busy = nil, false
	if lines, err = h.setUp(context.Background(), setup); err != nil {
		t.Fatal(err)
	}
	underLock := []string{"lock", "systemctl daemon-reload", "systemctl enable run-kairo-secrets.mount", "umount " + secretsRoot, "systemctl start run-kairo-secrets.mount", "unlock"}
	from := slices.Index(f.ran, "lock")
	if !strings.Contains(f.unit(t, "run-kairo-secrets.mount"), "uid=999,gid=998") || from < 0 || len(f.ran) < from+len(underLock) ||
		strings.Join(f.ran[from:from+len(underLock)], ",") != strings.Join(underLock, ",") || !strings.Contains(strings.Join(lines, "\n"), "mounted again") || secrets.uid != 999 {
		t.Fatalf("another owner: the tmpfs not mounted again under the secrets' lock: ran %q, said %q", f.ran, lines)
	}
	if !strings.Contains(lines[len(lines)-1], "host-health") {
		t.Fatalf("an agent that is not root got no host-health: %q", lines)
	}

	f.ran = nil
	secrets.fstype = "ext4"
	if _, err = h.setUp(context.Background(), setup); err == nil || !strings.Contains(err.Error(), "not a tmpfs") {
		t.Fatalf("an ext4 on the secrets' directory: %v", err)
	}
	secrets.fstype, secrets.starts = "", false
	if _, err = h.setUp(context.Background(), setup); err == nil || !strings.Contains(err.Error(), "no tmpfs is mounted") {
		t.Fatalf("a unit that came up without a tmpfs: %v", err)
	}
	secrets.starts = true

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

func TestSetupRunsOnlyFromABuildRootAloneCanChange(t *testing.T) {
	if err := rootOnly("/bin/sh"); err != nil {
		t.Fatalf("/bin/sh: %v", err)
	}
	dir := t.TempDir()
	if os.Geteuid() == 0 {
		if err := os.Chown(dir, 1, 1); err != nil {
			t.Fatal(err)
		}
	}
	exe := filepath.Join(dir, "kairo")
	if err := os.WriteFile(exe, []byte("a build"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := rootOnly(exe); err == nil || !strings.Contains(err.Error(), "another than root can change it") {
		t.Fatalf("a build in a directory another user owns: %v", err)
	}
}
