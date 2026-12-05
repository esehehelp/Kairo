package executor

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	incusImageName = "incus.img"
	incusTrimEvery = 30 * time.Minute
)

var incusPoolChars = regexp.MustCompile(`[^A-Za-z0-9-]+`)

type incusEngine struct {
	run     func(ctx context.Context, args ...string) ([]byte, error)
	sh      func(ctx context.Context, name string, args ...string) ([]byte, error)
	mounted func(dir string) bool
	units   string
	mounts  string
	at      time.Time
	trimmed time.Time
	pool    string
	problem string
}

func incusPoolName(storeID string) string {
	return "kairo-" + strings.Trim(incusPoolChars.ReplaceAllString(storeID, "-"), "-")
}

func (g *incusEngine) mountUnit(image, dir string) string {
	return fmt.Sprintf(`[Unit]
Description=Kairo's incus pool on %s
RequiresMountsFor=%s
Before=incus.service

[Mount]
What=%s
Where=%s
Type=btrfs
Options=loop,discard=async,noatime

[Install]
WantedBy=incus.service
`, image, filepath.Dir(image), image, dir)
}

func (g *incusEngine) keep(ctx context.Context, storeID, base string, total int64) (string, string, error) {
	name := incusPoolName(storeID)
	image := filepath.Join(base, incusImageName)
	dir := filepath.Join(g.mounts, name)
	var done []string
	if err := os.MkdirAll(base, 0o755); err != nil {
		return "", "", err
	}
	_, statErr := os.Lstat(image)
	switch {
	case errors.Is(statErr, fs.ErrNotExist):
		f, err := os.OpenFile(image, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return "", "", err
		}
		err = f.Truncate(engineMaxBytes(total))
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err == nil {
			_, err = g.sh(ctx, "mkfs.btrfs", "-q", "-f", image)
		}
		if err != nil {
			_ = os.Remove(image)
			return "", "", fmt.Errorf("pool %s's file %s: %w", name, image, err)
		}
		done = append(done, fmt.Sprintf("its pool's file %s made (%s at most)", image, formatBytes(engineMaxBytes(total))))
	case statErr != nil:
		return "", "", statErr
	}
	if !g.mounted(dir) {
		out, err := g.sh(ctx, "systemd-escape", "--path", "--suffix=mount", dir)
		if err != nil {
			return "", "", err
		}
		unit := strings.TrimSpace(string(out))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return "", "", err
		}
		body := g.mountUnit(image, dir)
		path := filepath.Join(g.units, unit)
		if have, err := os.ReadFile(path); err != nil || string(have) != body {
			if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
				return "", "", err
			}
			if _, err := g.sh(ctx, "systemctl", "daemon-reload"); err != nil {
				return "", "", err
			}
		}
		if _, err := g.sh(ctx, "systemctl", "enable", "--now", unit); err != nil {
			return "", "", fmt.Errorf("pool %s's file not mounted on %s: %w", name, dir, err)
		}
		if !g.mounted(dir) {
			return "", "", fmt.Errorf("pool %s's file not mounted on %s", name, dir)
		}
		done = append(done, fmt.Sprintf("its pool's file mounted on %s (%s)", dir, unit))
	}
	volume := filepath.Join(dir, "pool")
	if _, err := os.Stat(volume); errors.Is(err, fs.ErrNotExist) {
		if _, err := g.sh(ctx, "btrfs", "subvolume", "create", volume); err != nil {
			return "", "", err
		}
	} else if err != nil {
		return "", "", err
	}
	if _, err := g.run(ctx, "query", "/1.0/storage-pools/"+name); err != nil {
		if !strings.Contains(strings.ToLower(err.Error()), "not found") {
			return "", "", fmt.Errorf("pool %s: %w", name, err)
		}
		if _, err := g.run(ctx, "storage", "create", name, "btrfs", "source="+volume); err != nil {
			return "", "", fmt.Errorf("pool %s on %s: %w", name, volume, err)
		}
		done = append(done, fmt.Sprintf("its containers' pool %s made on %s", name, volume))
	}
	if g.trimmed.IsZero() || time.Since(g.trimmed) >= incusTrimEvery {
		g.trimmed = time.Now()
		if _, err := g.sh(ctx, "btrfs", "subvolume", "sync", dir); err != nil {
			return name, strings.Join(done, "; "), fmt.Errorf("pool %s's removed volumes not waited for: %w", name, err)
		}
		if _, err := g.sh(ctx, "fstrim", dir); err != nil {
			return name, strings.Join(done, "; "), fmt.Errorf("pool %s's free space not given back: %w", name, err)
		}
	}
	return name, strings.Join(done, "; "), nil
}

func (e *Local) keepIncusEngine(ctx context.Context) {
	e.mu.Lock()
	if e.incus == nil {
		e.incus = newIncusEngine()
	}
	g := e.incus
	e.mu.Unlock()
	if g == nil || !g.at.IsZero() && time.Since(g.at) < engineCheckInterval {
		return
	}
	g.at = time.Now()
	s, ok := e.storeWork().containersStore()
	if !ok {
		e.setIncusPool(g, "")
		return
	}
	ctx, cancel := context.WithTimeout(ctx, engineRoundTimeout)
	defer cancel()
	var total int64
	if t, _, err := s.fs.Usage(ctx, s.decl.Root); err == nil {
		total = t
	}
	pool, done, err := g.keep(ctx, s.decl.ID, engineBase(s.decl.Root), total)
	if err != nil && pool != "" {
		e.Logger.Warn("container engine: its pool kept with a problem", "executor_id", e.ID, "store_id", s.decl.ID, "error", err)
		err = nil
	}
	if err != nil {
		g.at = time.Now().Add(engineRetryAfter - engineCheckInterval)
		if err.Error() != g.problem {
			e.Logger.Warn("container engine: its pool on its store not made; containers go on the default profile's pool", "executor_id", e.ID, "store_id", s.decl.ID, "error", err)
		}
		g.problem = err.Error()
		e.setIncusPool(g, "")
		return
	}
	g.problem = ""
	if done != "" {
		e.Logger.Info("container engine: "+done, "executor_id", e.ID, "store_id", s.decl.ID)
	}
	e.setIncusPool(g, pool)
}

func (e *Local) setIncusPool(g *incusEngine, pool string) {
	e.mu.Lock()
	g.pool = pool
	e.mu.Unlock()
}

func (e *Local) incusPool() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.incus == nil {
		return ""
	}
	return e.incus.pool
}

func poolTooSmall(err error) error {
	if err == nil {
		return nil
	}
	low := strings.ToLower(err.Error())
	if strings.Contains(low, "run out of disk space") || strings.Contains(low, "volume.size") {
		return fmt.Errorf("the image does not fit in a volume of its incus pool (the pool's volume.size is too small for it): %w", err)
	}
	return err
}
