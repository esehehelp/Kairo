package executor

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"kairo/internal/machine"
)

type HostSetup struct {
	Stores   []machine.Store
	Incus    bool
	OwnerUID int
	OwnerGID int
}

type hostSetter struct {
	engine    *incusEngine
	total     func(path string) int64
	mountinfo func() (string, error)
	noswap    bool
	owner     func(path string) (uid, gid int, err error)
	inUse     func(path string) (bool, error)
	lock      func(exclusive bool) (func(), error)
	lib       string
	self      func() (string, error)
	trusted   func(path string) error
}

func containersStoresOf(stores []machine.Store) []machine.Store {
	var out []machine.Store
	for _, s := range stores {
		if s.Containers && s.Class == machine.StoreVolatile && (s.Backend == "" || s.Backend == machine.StoreBackendLocalFS) && s.MovedFrom == "" {
			out = append(out, s)
		}
	}
	return out
}

func (h *hostSetter) setUp(ctx context.Context, s HostSetup) ([]string, error) {
	var done []string
	if s.Incus {
		stores := containersStoresOf(s.Stores)
		if len(stores) == 0 {
			done = append(done, "no store of this node holds containers, so it has no pool of its own")
		}
		for _, st := range stores {
			name, made, err := h.engine.makePool(ctx, st.ID, engineBase(st.Root), h.total(st.Root))
			if err != nil {
				return done, err
			}
			if made == "" {
				made = "in place"
			}
			done = append(done, "pool "+name+": "+made)
			line, err := h.trimTimer(ctx, name)
			if err != nil {
				return done, err
			}
			done = append(done, line)
		}
	}
	line, err := h.secretsMount(ctx, s.OwnerUID, s.OwnerGID)
	if err != nil {
		return done, err
	}
	done = append(done, line)
	if s.OwnerUID != 0 {
		line, err := h.hostHealth(ctx, s.OwnerGID)
		if err != nil {
			return done, err
		}
		done = append(done, line)
	}
	return done, nil
}

func hostHealthUnit(exe string, gid int) string {
	return fmt.Sprintf(`[Unit]
Description=Kairo's host health: what root reads of this host for an agent that is not root
Before=kairo-agent.service

[Service]
Type=notify
NotifyAccess=main
ExecStartPre=+mkdir -p -m 0700 /run/lock/lvm /run/lvm
ExecStart=%s host-health --group %d
Restart=always
RestartSec=10
RuntimeDirectory=kairo-host-health
RuntimeDirectoryMode=0755
RuntimeDirectoryPreserve=restart
PrivateNetwork=yes
ProtectSystem=strict
ProtectHome=yes
NoNewPrivileges=yes
ReadWritePaths=-/run/lock/lvm -/run/lvm

[Install]
WantedBy=multi-user.target
`, exe, gid)
}

func copyIfDifferent(src, dst string, keep func(string) bool) (bool, error) {
	body, err := os.ReadFile(src)
	if err != nil {
		return false, err
	}
	if st, err := os.Lstat(dst); err == nil && st.Mode().IsRegular() && keep(dst) {
		if have, err := os.ReadFile(dst); err == nil && bytes.Equal(have, body) {
			return false, nil
		}
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return false, err
	}
	f, err := os.CreateTemp(filepath.Dir(dst), "."+filepath.Base(dst)+"-*")
	if err != nil {
		return false, err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err := f.Write(body); err != nil {
		f.Close()
		return false, err
	}
	if err := f.Chmod(0o755); err != nil {
		f.Close()
		return false, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return false, err
	}
	if err := f.Close(); err != nil {
		return false, err
	}
	return true, os.Rename(tmp, dst)
}

func (h *hostSetter) hostHealth(ctx context.Context, gid int) (string, error) {
	self, err := h.self()
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(h.lib, 0o755); err != nil {
		return "", err
	}
	if err := h.trusted(h.lib); err != nil {
		return "", fmt.Errorf("host-health's binary would run as root from %s, but %w", h.lib, err)
	}
	exe := filepath.Join(h.lib, "kairo")
	copied, err := copyIfDifferent(self, exe, func(path string) bool { return h.trusted(path) == nil })
	if err != nil {
		return "", fmt.Errorf("host-health's binary %s: %w", exe, err)
	}
	if err := h.trusted(exe); err != nil {
		return "", fmt.Errorf("host-health's binary %s would run as root, but %w", exe, err)
	}
	changed, err := h.writeUnit("kairo-host-health.service", hostHealthUnit(exe, gid))
	if err != nil {
		return "", err
	}
	if changed {
		if _, err := h.engine.sh(ctx, "systemctl", "daemon-reload"); err != nil {
			return "", err
		}
	}
	if _, err := h.engine.sh(ctx, "systemctl", "enable", "kairo-host-health.service"); err != nil {
		return "", err
	}
	if !copied && !changed {
		if _, err := h.engine.sh(ctx, "systemctl", "start", "kairo-host-health.service"); err != nil {
			return "", fmt.Errorf("kairo-host-health.service not started: %w", err)
		}
		return "host-health: kairo-host-health.service in place", nil
	}
	if _, err := h.engine.sh(ctx, "systemctl", "restart", "kairo-host-health.service"); err != nil {
		return "", fmt.Errorf("kairo-host-health.service not started: %w", err)
	}
	return fmt.Sprintf("host-health: kairo-host-health.service runs %s, a copy root owns, writing what root reads of this host for the agent's group %d", exe, gid), nil
}

func (h *hostSetter) writeUnit(name, body string) (bool, error) {
	path := filepath.Join(h.engine.units, name)
	if have, err := os.ReadFile(path); err == nil && string(have) == body {
		return false, nil
	}
	return true, os.WriteFile(path, []byte(body), 0o644)
}

func (h *hostSetter) trimTimer(ctx context.Context, pool string) (string, error) {
	service, timer := trimUnits(pool, filepath.Join(h.engine.mounts, pool))
	unit := trimUnit(pool)
	serviceChanged, err := h.writeUnit(unit+".service", service)
	if err != nil {
		return "", err
	}
	timerChanged, err := h.writeUnit(unit+".timer", timer)
	if err != nil {
		return "", err
	}
	if serviceChanged || timerChanged {
		if _, err := h.engine.sh(ctx, "systemctl", "daemon-reload"); err != nil {
			return "", err
		}
	}
	if _, err := h.engine.sh(ctx, "systemctl", "enable", "--now", unit+".timer"); err != nil {
		return "", fmt.Errorf("%s.timer not started: %w", unit, err)
	}
	if serviceChanged || timerChanged {
		return fmt.Sprintf("pool %s: %s.timer gives back the space of its removed volumes every %s", pool, unit, systemdSpan(incusTrimEvery)), nil
	}
	return fmt.Sprintf("pool %s: %s.timer in place", pool, unit), nil
}

func secretsMountUnit(uid, gid int, noswap bool) string {
	options := fmt.Sprintf("mode=0700,uid=%d,gid=%d,nosuid,nodev,noexec", uid, gid)
	if noswap {
		options += ",noswap"
	}
	return fmt.Sprintf(`[Unit]
Description=Kairo's delivered secrets, kept in memory
Before=kairo-agent.service

[Mount]
What=tmpfs
Where=%s
Type=tmpfs
Options=%s

[Install]
WantedBy=local-fs.target
`, secretsRoot, options)
}

func (h *hostSetter) secretsMount(ctx context.Context, uid, gid int) (string, error) {
	out, err := h.engine.sh(ctx, "systemd-escape", "--path", "--suffix=mount", secretsRoot)
	if err != nil {
		return "", err
	}
	unit := strings.TrimSpace(string(out))
	info, err := h.mountinfo()
	if err != nil {
		return "", err
	}
	m, mounted := mountAt(parseMountinfo(info), secretsRoot)
	if mounted && m.fstype != "tmpfs" {
		return "", fmt.Errorf("a %s is mounted on %s, not a tmpfs, and the secrets would be kept on it: unmount it and run kairo agent setup again", m.fstype, secretsRoot)
	}
	again := false
	haveUID, haveGID := uid, gid
	if mounted {
		if haveUID, haveGID, err = h.owner(secretsRoot); err != nil {
			return "", err
		}
		if haveUID != uid || haveGID != gid {
			unlock, err := h.lock(true)
			if err != nil {
				return "", err
			}
			defer unlock()
			busy, err := h.inUse(secretsRoot)
			if err != nil {
				return "", err
			}
			if busy {
				return "", fmt.Errorf("the tmpfs on %s belongs to %d:%d, not %d:%d, and holds the secrets of attempts that run; nothing changed: run kairo agent setup again once none runs", secretsRoot, haveUID, haveGID, uid, gid)
			}
			again = true
		}
	}
	changed, err := h.writeUnit(unit, secretsMountUnit(uid, gid, h.noswap))
	if err != nil {
		return "", err
	}
	if changed {
		if _, err := h.engine.sh(ctx, "systemctl", "daemon-reload"); err != nil {
			return "", err
		}
	}
	var line string
	switch {
	case again:
		if _, err := h.engine.sh(ctx, "systemctl", "enable", unit); err != nil {
			return "", err
		}
		if _, err := h.engine.sh(ctx, "umount", secretsRoot); err != nil {
			return "", err
		}
		if _, err := h.engine.sh(ctx, "systemctl", "start", unit); err != nil {
			return "", fmt.Errorf("%s not mounted again: %w", unit, err)
		}
		line = fmt.Sprintf("secrets: the tmpfs on %s mounted again by %s for %d:%d (it was %d:%d's, holding no secrets)", secretsRoot, unit, uid, gid, haveUID, haveGID)
	case mounted:
		if _, err := h.engine.sh(ctx, "systemctl", "enable", unit); err != nil {
			return "", err
		}
		line = fmt.Sprintf("secrets: %s in place", unit)
		if changed {
			line = fmt.Sprintf("secrets: the tmpfs on %s is left as it is; %s mounts it from the next boot", secretsRoot, unit)
		}
	default:
		if _, err := h.engine.sh(ctx, "systemctl", "enable", "--now", unit); err != nil {
			return "", fmt.Errorf("%s not mounted: %w", unit, err)
		}
		line = fmt.Sprintf("secrets: a tmpfs mounted on %s by %s", secretsRoot, unit)
	}
	if info, err = h.mountinfo(); err != nil {
		return "", err
	}
	if m, ok := mountAt(parseMountinfo(info), secretsRoot); !ok || m.fstype != "tmpfs" {
		return "", fmt.Errorf("%s is up, but no tmpfs is mounted on %s", unit, secretsRoot)
	}
	if haveUID, haveGID, err = h.owner(secretsRoot); err != nil {
		return "", err
	}
	if haveUID != uid || haveGID != gid {
		return "", fmt.Errorf("the tmpfs on %s belongs to %d:%d, not %d:%d", secretsRoot, haveUID, haveGID, uid, gid)
	}
	return line, nil
}
