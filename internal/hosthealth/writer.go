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
	"sync"
	"time"

	"kairo/internal/buildinfo"
)

type Writer struct {
	Path        string
	LVSEvery    time.Duration
	SmartEvery  time.Duration
	KernelEvery time.Duration
	Tick        time.Duration
	Run         func(ctx context.Context, name string, args ...string) ([]byte, error)
	LVSArgs     []string
	Disks       func() []string
	Smart       func(ctx context.Context, disk string) ([]byte, error)
	Kernel      func(ctx context.Context, now time.Time) (json.RawMessage, error)
	Now         func() time.Time
	Owner       func() (gid int, ok bool)
	Ready       func()
	Logger      *slog.Logger

	mu       sync.Mutex
	report   Report
	lvsAt    time.Time
	smartAt  map[string]time.Time
	kernelAt time.Time
}

func (w *Writer) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

func due(at, now time.Time, every time.Duration) bool { return at.IsZero() || now.Sub(at) >= every }

func (w *Writer) update(change func(*Report)) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	change(&w.report)
	return w.write(w.now())
}

func (w *Writer) lvsOnce(ctx context.Context) (bool, error) {
	now := w.now()
	if !due(w.lvsAt, now, w.LVSEvery) {
		return false, nil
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
	return true, w.update(func(rep *Report) { rep.LVS = r })
}

func (w *Writer) smartOnce(ctx context.Context) error {
	if w.Disks != nil && w.Smart != nil {
		present := map[string]bool{}
		for _, disk := range w.Disks() {
			present[disk] = true
			now := w.now()
			if !due(w.smartAt[disk], now, w.SmartEvery) {
				continue
			}
			if w.smartAt == nil {
				w.smartAt = map[string]time.Time{}
			}
			w.smartAt[disk] = now
			r := &Reading{At: now.UTC().Format(time.RFC3339Nano)}
			out, err := w.Smart(ctx, disk)
			if len(out) != 0 && json.Valid(out) {
				r.Output = json.RawMessage(out)
			}
			if err != nil {
				r.Error = err.Error()
			}
			if err := w.update(func(rep *Report) {
				if rep.Disks == nil {
					rep.Disks = map[string]*Reading{}
				}
				rep.Disks[disk] = r
			}); err != nil {
				return err
			}
		}
		gone := false
		w.mu.Lock()
		for disk := range w.report.Disks {
			if !present[disk] {
				delete(w.report.Disks, disk)
				delete(w.smartAt, disk)
				gone = true
			}
		}
		w.mu.Unlock()
		if gone {
			if err := w.update(func(*Report) {}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *Writer) kernelOnce(ctx context.Context) error {
	if now := w.now(); w.Kernel != nil && due(w.kernelAt, now, w.KernelEvery) {
		w.kernelAt = now
		r := &Reading{At: now.UTC().Format(time.RFC3339Nano)}
		if out, err := w.Kernel(ctx, now); err != nil {
			r.Error = err.Error()
		} else {
			r.Output = out
		}
		return w.update(func(rep *Report) { rep.Kernel = r })
	}
	return nil
}

func (w *Writer) Once(ctx context.Context) error {
	if _, err := w.lvsOnce(ctx); err != nil {
		return err
	}
	if err := w.smartOnce(ctx); err != nil {
		return err
	}
	return w.kernelOnce(ctx)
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
	mode := os.FileMode(0o600)
	if w.Owner != nil {
		if gid, ok := w.Owner(); ok {
			mode = 0o640
			if err := f.Chown(-1, gid); err != nil {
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
	every := w.Tick
	if every <= 0 {
		every = time.Second
	}
	loop := func(what string, once func(context.Context) error) {
		said := ""
		tick := time.NewTicker(every)
		defer tick.Stop()
		for {
			if err := once(ctx); err != nil && err.Error() != said {
				logger.Warn("host-health not written", "reading", what, "path", w.Path, "error", err)
				said = err.Error()
			} else if err == nil {
				said = ""
			}
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}
	var ready sync.Once
	var others sync.WaitGroup
	for what, once := range map[string]func(context.Context) error{"smartctl": w.smartOnce, "the kernel's log": w.kernelOnce} {
		others.Add(1)
		go func() {
			defer others.Done()
			loop(what, once)
		}()
	}
	loop("lvs", func(ctx context.Context) error {
		wrote, err := w.lvsOnce(ctx)
		if wrote && err == nil && w.Ready != nil {
			ready.Do(w.Ready)
		}
		return err
	})
	others.Wait()
	return nil
}
