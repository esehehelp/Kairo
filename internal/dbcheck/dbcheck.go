package dbcheck

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"kairo/internal/store"
)

const PageSize = 8192

type Config struct {
	Container     int
	DataDirectory string
	Database      string
	Bin           string
}

func (c Config) Enabled() bool { return c.Container > 0 && c.DataDirectory != "" }

var RecheckAfter = 10 * time.Minute

func Check(ctx context.Context, c Config, nodeID string) store.DatabaseCheck {
	out := store.DatabaseCheck{NodeID: nodeID, CheckedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	root, err := containerRoot(ctx, c.Container)
	if err != nil {
		out.ScanError = err.Error()
	} else {
		dir := filepath.Join(root, c.DataDirectory)
		out.ZeroPages, out.Files, err = ScanZeroPages(dir)
		if err != nil {
			out.ScanError = err.Error()
		} else if len(out.ZeroPages) > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(RecheckAfter):
			}
			again, err := rescanZeroPages(dir, out.ZeroPages)
			if err != nil {
				out.ScanError = err.Error()
			} else {
				out.ZeroPages = StillZero(out.ZeroPages, again)
			}
		}
	}
	out.AmcheckOK, out.Amcheck = amcheck(ctx, c)
	return out
}

func containerRoot(ctx context.Context, container int) (string, error) {
	cmd := exec.CommandContext(ctx, "lxc-info", "-n", strconv.Itoa(container), "-p", "-H")
	body, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("container %d's init: %w", container, err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(body)))
	if err != nil || pid <= 1 {
		return "", fmt.Errorf("container %d is not running (lxc-info: %q)", container, strings.TrimSpace(string(body)))
	}
	return fmt.Sprintf("/proc/%d/root", pid), nil
}

const maxAmcheckOutput = 64 << 10

func amcheck(ctx context.Context, c Config) (bool, string) {
	database := c.Database
	if database == "" {
		database = "kairo"
	}
	program := "pg_amcheck"
	if c.Bin != "" {
		program = shellQuote(strings.TrimRight(c.Bin, "/") + "/pg_amcheck")
	}
	script := program + " --install-missing --heapallindexed -d " + shellQuote(database)
	cmd := exec.CommandContext(ctx, "pct", "exec", strconv.Itoa(c.Container), "--", "su", "postgres", "-c", script)
	var buf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &buf, &buf
	err := cmd.Run()
	text := buf.String()
	if len(text) > maxAmcheckOutput {
		text = text[:maxAmcheckOutput] + "\n(cut)"
	}
	if err != nil {
		if text == "" {
			text = err.Error()
		}
		return false, text
	}
	return true, text
}

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func ScanZeroPages(dataDir string) ([]store.DatabaseZeroPages, int, error) {
	var files []string
	for _, sub := range []string{"base", "global"} {
		err := filepath.WalkDir(filepath.Join(dataDir, sub), func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !relationFile(d.Name()) {
				return nil
			}
			files = append(files, p)
			return nil
		})
		if err != nil {
			return nil, 0, err
		}
	}
	sort.Strings(files)
	var out []store.DatabaseZeroPages
	for _, p := range files {
		zeros, pages, err := zeroPagesOf(p)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, 0, fmt.Errorf("%s: %w", p, err)
		}
		inside := insidePages(zeros, pages)
		if len(inside) == 0 {
			continue
		}
		rel, _ := filepath.Rel(dataDir, p)
		out = append(out, store.DatabaseZeroPages{File: filepath.ToSlash(rel), Pages: inside, FilePages: pages})
	}
	return out, len(files), nil
}

func rescanZeroPages(dataDir string, first []store.DatabaseZeroPages) ([]store.DatabaseZeroPages, error) {
	var out []store.DatabaseZeroPages
	for _, f := range first {
		zeros, pages, err := zeroPagesOf(filepath.Join(dataDir, filepath.FromSlash(f.File)))
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("%s: %w", f.File, err)
		}
		if inside := insidePages(zeros, pages); len(inside) > 0 {
			out = append(out, store.DatabaseZeroPages{File: f.File, Pages: inside, FilePages: pages})
		}
	}
	return out, nil
}

func StillZero(first, again []store.DatabaseZeroPages) []store.DatabaseZeroPages {
	later := map[string]map[int64]bool{}
	pages := map[string]int64{}
	for _, f := range again {
		later[f.File] = map[int64]bool{}
		for _, p := range f.Pages {
			later[f.File][p] = true
		}
		pages[f.File] = f.FilePages
	}
	var out []store.DatabaseZeroPages
	for _, f := range first {
		var kept []int64
		for _, p := range f.Pages {
			if later[f.File][p] {
				kept = append(kept, p)
			}
		}
		if len(kept) > 0 {
			out = append(out, store.DatabaseZeroPages{File: f.File, Pages: kept, FilePages: pages[f.File]})
		}
	}
	return out
}

func relationFile(name string) bool {
	base, segment, _ := strings.Cut(name, ".")
	if _, err := strconv.ParseUint(base, 10, 64); err != nil {
		return false
	}
	if segment == "" {
		return true
	}
	_, err := strconv.ParseUint(segment, 10, 32)
	return err == nil
}

func insidePages(zeros []int64, pages int64) []int64 {
	end := pages
	for i := len(zeros) - 1; i >= 0 && zeros[i] == end-1; i-- {
		end--
	}
	var inside []int64
	for _, z := range zeros {
		if z < end {
			inside = append(inside, z)
		}
	}
	return inside
}
