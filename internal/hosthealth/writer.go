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
	Path     string
	LVSEvery time.Duration
	Run      func(ctx context.Context, name string, args ...string) ([]byte, error)
	LVSArgs  []string
	Now      func() time.Time
	Owner    func() (gid int, ok bool)
	Ready    func()
	Logger   *slog.Logger

	report Report
	lvsAt  time.Time
	said   string
}

func (w *Writer) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

func (w *Writer) Once(ctx context.Context) error {
	now := w.now()
	if !w.lvsAt.IsZero() && now.Sub(w.lvsAt) < w.LVSEvery {
		return nil
	}
	w.lvsAt = now
	r := &Reading{At: now.UTC().Format(time.RFC3339Nano)}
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
