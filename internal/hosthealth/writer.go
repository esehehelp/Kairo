package hosthealth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"kairo/internal/buildinfo"
)

type Writer struct {
	Path        string
	LVSEvery    time.Duration
	SmartEvery  time.Duration
	KernelEvery time.Duration
	Run         func(ctx context.Context, name string, args ...string) ([]byte, error)
	LVSArgs     []string
	Disks       func() []string
	Smart       func(ctx context.Context, disk string) ([]byte, error)
	Kernel      func(ctx context.Context, now time.Time) (json.RawMessage, error)
	Now         func() time.Time
	Owner       func() (gid int, ok bool)
	Ready       func()
	Logger      *slog.Logger

	report   Report
	lvsAt    time.Time
	smartAt  map[string]time.Time
	kernelAt time.Time
	said     string
}

func (w *Writer) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

func due(at, now time.Time, every time.Duration) bool { return at.IsZero() || now.Sub(at) >= every }

func (w *Writer) Once(ctx context.Context) error {
	now := w.now()
	stamp := now.UTC().Format(time.RFC3339Nano)
	changed := false
	if due(w.lvsAt, now, w.LVSEvery) {
		w.lvsAt, changed = now, true
		r := &Reading{At: stamp}
		out, err := w.Run(ctx, "lvs", w.LVSArgs...)
		switch {
		case errors.Is(err, exec.ErrNotFound):
			r.Output = json.RawMessage(`{"report":[]}`)
		case err != nil:
			r.Error = err.Error()
		case !json.Valid(out):
			r.Error = fmt.Sprintf("lvs answered no JSON: %.200q", out)
		default:
			r.Output = json.RawMessage(out)
		}
		w.report.LVS = r
	}
	if w.Disks != nil && w.Smart != nil {
		present := map[string]bool{}
		for _, disk := range w.Disks() {
			present[disk] = true
			if !due(w.smartAt[disk], now, w.SmartEvery) {
				continue
			}
			if w.smartAt == nil {
				w.smartAt = map[string]time.Time{}
			}
			if w.report.Disks == nil {
				w.report.Disks = map[string]*Reading{}
			}
			w.smartAt[disk], changed = now, true
			r := &Reading{At: stamp}
			out, err := w.Smart(ctx, disk)
			if len(out) != 0 && json.Valid(out) {
				r.Output = json.RawMessage(out)
			}
			if err != nil {
				r.Error = err.Error()
			}
			w.report.Disks[disk] = r
		}
		for disk := range w.report.Disks {
			if !present[disk] {
				delete(w.report.Disks, disk)
				delete(w.smartAt, disk)
				changed = true
			}
		}
	}
	if w.Kernel != nil && due(w.kernelAt, now, w.KernelEvery) {
		w.kernelAt, changed = now, true
		r := &Reading{At: stamp}
		if out, err := w.Kernel(ctx, now); err != nil {
			r.Error = err.Error()
		} else {
			r.Output = out
		}
		w.report.Kernel = r
	}
	if !changed {
		return nil
	}
	return w.write(now)
}

func (w *Writer) write(now time.Time) error {
	w.report.Format, w.report.Build, w.report.WrittenAt = Format, buildinfo.Version(), now.UTC().Format(time.RFC3339Nano)
	body, err := json.Marshal(w.report)
	if err != nil {
		return err
	}
	dir := filepath.Dir(w.Path)
	f, err := os.CreateTemp(dir, ".host-health-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	mode := os.FileMode(0o644)
	if w.Owner != nil {
		if gid, ok := w.Owner(); ok {
			mode = 0o640
			if err := f.Chown(0, gid); err != nil {
				f.Close()
				return err
			}
		}
	}
	if err := f.Chmod(mode); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(body); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, w.Path)
}

func (w *Writer) Keep(ctx context.Context) error {
	logger := w.Logger
	if logger == nil {
		logger = slog.Default()
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	ready := false
	for {
		if err := w.Once(ctx); err != nil && err.Error() != w.said {
			logger.Warn("host-health not written", "path", w.Path, "error", err)
			w.said = err.Error()
		} else if err == nil {
			w.said = ""
			if !ready && w.Ready != nil {
				w.Ready()
			}
			ready = true
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}
