package executor

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	engineGenFile     = "kairo-generation"
	engineGenPrefix   = "agent-g"
	engineRetiredFile = "kairo-retired"
	engineSweepEvery  = 10 * time.Minute
)

var (
	engineRootName = regexp.MustCompile(`^r[0-9]+$`)
	engineGenName  = regexp.MustCompile(`^agent-g([0-9]+)$`)
)

type sessionProc struct {
	pid      int
	identity string
	elevated bool
}

func genDir(base string, n int) string {
	return filepath.Join(base, engineGenPrefix+strconv.Itoa(n))
}

func readGeneration(base string) int {
	body, err := os.ReadFile(filepath.Join(base, engineGenFile))
	if err != nil {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(body)))
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func writeGeneration(base string, n int) error {
	return os.WriteFile(filepath.Join(base, engineGenFile), []byte(strconv.Itoa(n)+"\n"), 0o644)
}

func enginePlace(place, base string) bool {
	return samePlace(place, base) || samePlace(filepath.Dir(filepath.Clean(place)), base) && engineRootName.MatchString(filepath.Base(place))
}

func linkTarget(p string) (string, bool) {
	target, err := os.Readlink(p)
	if err != nil {
		return "", false
	}
	return filepath.Clean(strings.TrimPrefix(target, `\??\`)), true
}

func nextGeneration(base string) int {
	n := readGeneration(base)
	if entries, err := os.ReadDir(base); err == nil {
		for _, e := range entries {
			if m := engineGenName.FindStringSubmatch(e.Name()); m != nil {
				if k, err := strconv.Atoi(m[1]); err == nil && k > n {
					n = k
				}
			}
		}
	}
	return n + 1
}

func freshGeneration(base string) (int, error) {
	n := nextGeneration(base)
	if err := os.MkdirAll(genDir(base, n), 0o755); err != nil {
		return 0, err
	}
	return n, nil
}

func retire(base, dir string) error {
	f, err := os.OpenFile(filepath.Join(base, engineRetiredFile), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, werr := fmt.Fprintln(f, filepath.Clean(dir))
	return errors.Join(werr, f.Close())
}

func readRetired(base string) []string {
	body, err := os.ReadFile(filepath.Join(base, engineRetiredFile))
	if err != nil {
		return nil
	}
	var out []string
	for line := range strings.SplitSeq(strings.ReplaceAll(string(body), "\r\n", "\n"), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			out = append(out, line)
		}
	}
	return out
}

func writeRetired(base string, dirs []string) error {
	p := filepath.Join(base, engineRetiredFile)
	if len(dirs) == 0 {
		if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return nil
	}
	return os.WriteFile(p, []byte(strings.Join(dirs, "\n")+"\n"), 0o644)
}

func sessionsOf(place string) string {
	return filepath.Join(place, "wslc", "sessions")
}

func (g *wslcEngine) placeOf(base string) string {
	if place := readEnginePlace(base); place != "" {
		return place
	}
	current, err := readEngineSetting(g.settings, engineSettingsKey)
	if err == nil && current != "" && enginePlace(current, base) {
		return filepath.Clean(current)
	}
	return base
}

func (g *wslcEngine) linked(base, name string) bool {
	target, ok := linkTarget(sessionDir(g.placeOf(base), name))
	return ok && samePlace(target, genDir(base, readGeneration(base)))
}

func (g *wslcEngine) layOut(base, name string, fresh bool) (string, error) {
	place := g.placeOf(base)
	dir := sessionDir(place, name)
	if target, ok := linkTarget(dir); ok {
		if !fresh && samePlace(target, genDir(base, readGeneration(base))) {
			return "", nil
		}
		n, err := freshGeneration(base)
		if err != nil {
			return "", err
		}
		if err := os.Remove(dir); err != nil {
			return "", fmt.Errorf("its session's link %s not removed: %w", dir, err)
		}
		if err := makeDirLink(dir, genDir(base, n)); err != nil {
			return "", err
		}
		if err := writeGeneration(base, n); err != nil {
			return "", err
		}
		if !samePlace(target, genDir(base, n)) {
			if err := retire(base, target); err != nil {
				return "", err
			}
		}
		return fmt.Sprintf("its session's disks are made in %s from now on (they were in %s)", genDir(base, n), target), nil
	}
	n := nextGeneration(base)
	_, statErr := os.Lstat(dir)
	switch {
	case errors.Is(statErr, fs.ErrNotExist):
		if err := os.MkdirAll(genDir(base, n), 0o755); err != nil {
			return "", err
		}
	case statErr != nil:
		return "", statErr
	case !fresh && os.Rename(dir, genDir(base, n)) == nil:
	default:
		if fresh {
			old := filepath.Join(base, fmt.Sprintf("retired-%d", n))
			if os.Rename(dir, old) == nil {
				if err := retire(base, old); err != nil {
					return "", err
				}
				if err := os.MkdirAll(genDir(base, n), 0o755); err != nil {
					return "", err
				}
				break
			}
		}
		return g.newPlace(base, name, place)
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		return "", err
	}
	if err := makeDirLink(dir, genDir(base, n)); err != nil {
		return "", err
	}
	if err := writeGeneration(base, n); err != nil {
		return "", err
	}
	return fmt.Sprintf("its session's disks are in %s, linked from %s", genDir(base, n), dir), nil
}

func (g *wslcEngine) newPlace(base, name, from string) (string, error) {
	m := 1
	if entries, err := os.ReadDir(base); err == nil {
		for _, e := range entries {
			if engineRootName.MatchString(e.Name()) {
				if k, err := strconv.Atoi(e.Name()[1:]); err == nil && k >= m {
					m = k + 1
				}
			}
		}
	}
	place := filepath.Join(base, "r"+strconv.Itoa(m))
	sessions := sessionsOf(place)
	if err := os.MkdirAll(sessions, 0o755); err != nil {
		return "", err
	}
	held := sessionDir(from, name)
	if entries, err := os.ReadDir(sessionsOf(from)); err == nil {
		for _, e := range entries {
			if e.Name() == name || !validSessionName(e.Name()) {
				continue
			}
			target := filepath.Join(sessionsOf(from), e.Name())
			if resolved, ok := linkTarget(target); ok {
				target = resolved
			} else if !e.IsDir() {
				continue
			}
			if err := makeDirLink(filepath.Join(sessions, e.Name()), target); err != nil {
				return "", err
			}
		}
	}
	n, err := freshGeneration(base)
	if err != nil {
		return "", err
	}
	if err := makeDirLink(filepath.Join(sessions, name), genDir(base, n)); err != nil {
		return "", err
	}
	if err := writeGeneration(base, n); err != nil {
		return "", err
	}
	if target, ok := linkTarget(held); ok {
		held = target
	}
	if err := retire(base, held); err != nil {
		return "", err
	}
	if err := writeEnginePlace(base, place); err != nil {
		return "", fmt.Errorf("its session's place %s not recorded: %w", place, err)
	}
	return fmt.Sprintf("its session's directory %s is held, so wslc's sessions are under %s from now on (the others' linked to where they were) and its disks are made in %s", held, place, genDir(base, n)), nil
}

func (g *wslcEngine) sweep(base string) ([]string, int64) {
	if !g.swept.IsZero() && time.Since(g.swept) < engineSweepEvery {
		return nil, 0
	}
	g.swept = time.Now()
	current := readGeneration(base)
	var done []string
	var freed int64
	drop := func(dir string) bool {
		if _, ok := linkTarget(dir); ok {
			return false
		}
		size := engineBytes(dir)
		if err := os.RemoveAll(dir); err != nil {
			return false
		}
		freed += size
		done = append(done, fmt.Sprintf("its old session disks in %s removed (%s)", dir, formatBytes(size)))
		return true
	}
	if entries, err := os.ReadDir(base); err == nil {
		for _, e := range entries {
			m := engineGenName.FindStringSubmatch(e.Name())
			if m == nil || !e.IsDir() {
				continue
			}
			if k, err := strconv.Atoi(m[1]); err == nil && k != current {
				drop(filepath.Join(base, e.Name()))
			}
		}
	}
	var left []string
	ours := readEngineSession(base)
	for _, dir := range readRetired(base) {
		if !retirable(base, dir, current, ours) {
			continue
		}
		if _, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if !drop(dir) {
			left = append(left, dir)
		}
	}
	_ = writeRetired(base, left)
	return done, freed
}

func retirable(base, dir string, current int, ours string) bool {
	dir = filepath.Clean(dir)
	if samePlace(dir, genDir(base, current)) {
		return false
	}
	rel, err := filepath.Rel(base, dir)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		return false
	}
	parts := strings.Split(filepath.ToSlash(rel), "/")
	switch {
	case len(parts) == 1:
		return engineGenName.MatchString(parts[0]) || strings.HasPrefix(parts[0], "retired-")
	case len(parts) == 3 && parts[0] == "wslc" && parts[1] == "sessions":
		return ours != "" && strings.EqualFold(parts[2], ours)
	case len(parts) == 4 && engineRootName.MatchString(parts[0]) && parts[1] == "wslc" && parts[2] == "sessions":
		return ours != "" && strings.EqualFold(parts[3], ours)
	}
	return false
}

func engineWedged(problem string) bool {
	low := strings.ToLower(problem)
	for _, mark := range []string{"sharing_violation", "sharing violation", "0x80070020", "being used by another process"} {
		if strings.Contains(low, mark) {
			return true
		}
	}
	return false
}

const engineProcsFile = "kairo-session-procs"

func writeSessionProcs(base string, procs []sessionProc) error {
	var b strings.Builder
	for _, p := range procs {
		fmt.Fprintf(&b, "%d %s\n", p.pid, p.identity)
	}
	return os.WriteFile(filepath.Join(base, engineProcsFile), []byte(b.String()), 0o644)
}

func readSessionProcs(base string) []sessionProc {
	body, err := os.ReadFile(filepath.Join(base, engineProcsFile))
	if err != nil {
		return nil
	}
	var out []sessionProc
	for line := range strings.SplitSeq(strings.ReplaceAll(string(body), "\r\n", "\n"), "\n") {
		pid, identity, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok {
			continue
		}
		if n, err := strconv.Atoi(pid); err == nil && n > 0 && identity != "" {
			out = append(out, sessionProc{pid: n, identity: identity, elevated: true})
		}
	}
	return out
}

func (g *wslcEngine) tracked(base string, start func() error) error {
	if g.procs == nil {
		return start()
	}
	before, _ := g.procs()
	err := start()
	after, perr := g.procs()
	if perr != nil || base == "" {
		return err
	}
	was := map[sessionProc]bool{}
	for _, p := range before {
		was[p] = true
	}
	var ours []sessionProc
	for _, p := range after {
		if !was[p] && p.elevated {
			ours = append(ours, p)
		}
	}
	if len(ours) > 0 {
		if werr := writeSessionProcs(base, ours); werr != nil && err == nil {
			err = werr
		}
	}
	return err
}

func (g *wslcEngine) killOurs(base string) int {
	if g.kill == nil {
		return 0
	}
	targets := readSessionProcs(base)
	if len(targets) == 0 && g.procs != nil {
		all, _ := g.procs()
		for _, p := range all {
			if p.elevated {
				targets = append(targets, p)
			}
		}
	}
	killed := 0
	for _, p := range targets {
		if g.kill(p) == nil {
			killed++
		}
	}
	return killed
}
