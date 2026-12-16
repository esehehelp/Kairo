package executor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"kairo/internal/config"
	"kairo/internal/machine"
	"kairo/internal/provider"
)

const (
	engineDirName       = "engine"
	engineSessionFile   = "kairo-session"
	engineCheckInterval = time.Minute
	engineRetryAfter    = 10 * time.Minute
	engineRoundTimeout  = 5 * time.Minute
	engineRemoveTries   = 10
	engineRemoveWait    = 3 * time.Second
	engineMaxStorage    = 1000
	engineSettingsKey   = "storagePath"
	engineMaxKey        = "maxStorageSize"
)

var engineDisks = []string{"storage.vhdx", "swap.vhdx"}

var (
	engineDiskSlack int64 = 16 << 30
	engineSwapMost  int64 = 8 << 30

	engineVMOverhead   int64 = 1 << 30
	engineVMSlackMost  int64 = 2 << 30
	engineHostShortOf  int64 = 5
	engineRAMRestartIn       = 30 * time.Minute
)

type wslcEngine struct {
	settings string
	home     string
	run      func(ctx context.Context, args ...string) ([]byte, error)
	procs    func() ([]sessionProc, error)
	kill     func(sessionProc) error
	ram      func(session string) (int64, int64, int64, bool)
	at       time.Time
	ramAt    time.Time
	swept    time.Time
	problem  string

	mu     sync.Mutex
	making sync.Mutex
	base   string
	bases  []string
	total  int64
	seenAt time.Time

	memMu      sync.Mutex
	memTotal   int64
	memAt      time.Time
	memReading bool
}

func newWslcEngine() *wslcEngine {
	home := os.Getenv("LOCALAPPDATA")
	if home == "" {
		home, _ = os.UserCacheDir()
	}
	return &wslcEngine{settings: filepath.Join(home, "wslc", "settings.yaml"), home: home,
		run:   func(ctx context.Context, args ...string) ([]byte, error) { return wslcRaw(ctx, args...) },
		procs: wslcSessionProcs, kill: killSessionProc, ram: provider.SessionVMRAM}
}

func (e *Local) wslcEngine() *wslcEngine {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.engine == nil {
		e.engine = newWslcEngine()
		if e.Kind == config.KindWSLC {
			ensure := e.engine.ensure
			wslcGuard.Store(&ensure)
		}
	}
	return e.engine
}

func (e *storeWorker) containersStore() (servedStore, bool) {
	for _, s := range e.servedStores() {
		if _, local := s.fs.(localStoreFS); local && s.usable && s.decl.Containers && s.decl.Class == machine.StoreVolatile && s.movedFrom == "" {
			return s, true
		}
	}
	return servedStore{}, false
}

func engineBase(root string) string {
	return filepath.Join(filepath.FromSlash(root), engineDirName)
}

func (e *Local) keepEngine(ctx context.Context) {
	if e.Kind == config.KindIncus && !e.ObserveOnly {
		e.keepIncusEngine(ctx)
		return
	}
	if e.Kind != config.KindWSLC || e.ObserveOnly {
		return
	}
	g := e.wslcEngine()
	if !g.at.IsZero() && time.Since(g.at) < engineCheckInterval {
		return
	}
	g.at = time.Now()
	s, ok := e.storeWork().containersStore()
	if !ok {
		return
	}
	var bases []string
	for _, served := range e.storeWork().servedStores() {
		bases = append(bases, engineBase(served.decl.Root))
	}
	g.servedBases(bases)
	ctx, cancel := context.WithTimeout(ctx, engineRoundTimeout)
	defer cancel()
	var total int64
	if t, _, err := s.fs.Usage(ctx, s.decl.Root); err == nil {
		total = t
	}
	locked := false
	idle := func() bool {
		if !locked {
			e.engineMu.Lock()
			locked = true
		}
		return e.engineIdle()
	}
	done, err := g.keep(ctx, engineBase(s.decl.Root), total, idle)
	if locked {
		e.engineMu.Unlock()
	}
	if err != nil {
		g.at = time.Now().Add(engineRetryAfter - engineCheckInterval)
	}
	for _, d := range done {
		e.Logger.Info("container engine: "+d, "executor_id", e.ID, "store_id", s.decl.ID)
	}
	problem := ""
	if err != nil {
		problem = err.Error()
	}
	if problem != g.problem && problem != "" {
		e.Logger.Warn("container engine: its disks not kept on their store", "executor_id", e.ID, "store_id", s.decl.ID, "error", err)
	}
	g.problem = problem
}

func (e *Local) engineIdle() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.pendingGang) != 0 {
		return false
	}
	for id := range e.running {
		if since, ok := e.terminating[id]; ok && time.Since(since) >= terminationGrace {
			continue
		}
		if l, ok := e.exitedLeftovers[id]; ok && l.killed {
			continue
		}
		return false
	}
	for _, l := range e.exitedLeftovers {
		if !l.killed {
			return false
		}
	}
	return true
}

func (g *wslcEngine) keep(ctx context.Context, base string, total int64, idle func() bool) ([]string, error) {
	var done []string
	g.settled(base, total)
	current, err := readEngineSetting(g.settings, engineSettingsKey)
	if err != nil {
		return nil, fmt.Errorf("wslc settings %s: %w", g.settings, err)
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		return nil, err
	}
	owner, err := g.ownerSettings(base)
	if err != nil {
		return nil, err
	}
	ownerPath := ""
	if v := owner[engineSettingsKey]; v != nil {
		ownerPath = *v
	}
	olds := []string{}
	for _, p := range []string{g.home, ownerPath, current} {
		if p != "" && !enginePlace(p, base) && !slicesContainsPlace(olds, p) {
			olds = append(olds, p)
		}
	}
	if current != "" && g.agentsPlace(current, base) {
		if readEnginePlace(base) == "" && enginePlace(current, base) {
			if err := writeEnginePlace(base, filepath.Clean(current)); err != nil {
				return nil, err
			}
		}
		if err := g.giveBack(owner); err != nil {
			return nil, fmt.Errorf("wslc settings %s not given back to their owner: %w", g.settings, err)
		}
		was := ownerPath
		if was == "" {
			was = "wslc's default"
		}
		done = append(done, fmt.Sprintf("wslc's settings given back to their owner (storagePath %s); its own session is made under %s only while it starts", was, g.placeOf(base)))
	}
	place := g.placeOf(base)
	name := readEngineSession(base)
	if name != "" {
		for _, old := range olds {
			freed, err := removeEngineDisks(sessionDir(old, name))
			if freed > 0 {
				done = append(done, fmt.Sprintf("its old session disks under %s removed (%s)", sessionDir(old, name), formatBytes(freed)))
			}
			if err != nil && !lockedErr(err) {
				return done, err
			}
		}
	}
	moving := false
	for _, old := range olds {
		if name != "" && hasEngineDisk(sessionDir(old, name)) || name == "" && anySessionDisk(old) {
			moving = true
		}
	}
	reclaim, why := false, ""
	if name != "" && !moving {
		var err error
		if reclaim, why, err = g.grown(ctx, sessionDir(place, name)); err != nil {
			return done, err
		}
	}
	giveRAM := ""
	if name != "" && !moving && !reclaim && g.ram != nil && (g.ramAt.IsZero() || time.Since(g.ramAt) >= engineRAMRestartIn) {
		if total, free, resident, ok := g.ram(name); ok && resident-engineVMOverhead >= engineVMSlackMost && free < total/engineHostShortOf {
			giveRAM = fmt.Sprintf("its VM held %s of RAM while the host had %s of %s free", formatBytes(resident), formatBytes(free), formatBytes(total))
		}
	}
	unlinked := name != "" && !g.linked(base, name)
	if !moving && !reclaim && !unlinked && name != "" && (giveRAM == "" || !idle()) {
		swept, _ := g.sweep(base)
		return append(done, swept...), nil
	}
	if !idle() {
		return done, nil
	}
	var laid string
	restarted, err := g.restart(ctx, func(ours string) (string, error) {
		var freed int64
		for _, old := range olds {
			n, err := removeEngineDisks(sessionDir(old, ours))
			for try := 1; err != nil && lockedErr(err) && try < engineRemoveTries; try++ {
				freed += n
				select {
				case <-ctx.Done():
					return "", ctx.Err()
				case <-time.After(engineRemoveWait):
				}
				n, err = removeEngineDisks(sessionDir(old, ours))
			}
			freed += n
			if err != nil {
				return "", err
			}
		}
		var err error
		if laid, err = g.layOut(base, ours, reclaim); err != nil {
			return "", err
		}
		if freed == 0 {
			return "", nil
		}
		return formatBytes(freed), nil
	}, name, base)
	if err != nil {
		return done, err
	}
	if giveRAM != "" {
		g.ramAt = time.Now()
	}
	if restarted.name != "" && restarted.name != name {
		if err := writeEngineSession(base, restarted.name); err != nil {
			return done, err
		}
	}
	if laid != "" {
		done = append(done, laid)
	}
	switch {
	case reclaim:
		done = append(done, fmt.Sprintf("its session (%s) made again on new disks: %s", restarted.name, why))
	case giveRAM != "" && !unlinked && restarted.removed == "":
		done = append(done, fmt.Sprintf("its session (%s) started again with nothing running, its disks kept: %s", restarted.name, giveRAM))
	case restarted.removed != "":
		done = append(done, fmt.Sprintf("its session (%s) moved under %s, its old disks removed (%s)", restarted.name, base, restarted.removed))
	default:
		done = append(done, fmt.Sprintf("its session (%s) started under %s", restarted.name, g.placeOf(base)))
	}
	return done, nil
}

func (g *wslcEngine) recover(ctx context.Context, base string) (string, error) {
	name := readEngineSession(base)
	if name == "" {
		return "", errors.New("its session is not known yet: nothing to move off")
	}
	killed := g.killOurs(base)
	laid, err := g.layOut(base, name, true)
	if err != nil {
		return "", err
	}
	g.making.Lock()
	err = g.withOurs(base, func() error {
		return g.tracked(base, func() error {
			_, err := g.run(ctx, "list", "--all", "--format", "json")
			return err
		})
	})
	g.making.Unlock()
	why := fmt.Sprintf("%d of its session's processes stopped; %s", killed, laid)
	if err != nil {
		return why, fmt.Errorf("its session not started again: %w", err)
	}
	return why, nil
}

type engineRestart struct {
	name    string
	removed string
}

func (g *wslcEngine) restart(ctx context.Context, remove func(name string) (string, error), known, base string) (engineRestart, error) {
	before, err := g.sessions(ctx)
	if err != nil {
		return engineRestart{}, err
	}
	_, termErr := g.run(ctx, "system", "session", "terminate")
	mid, err := g.sessions(ctx)
	if err != nil {
		return engineRestart{}, err
	}
	gone := map[string]bool{}
	for id, name := range before {
		if _, still := mid[id]; !still {
			gone[name] = true
		}
	}
	var r engineRestart
	switch len(gone) {
	case 0:
		if termErr != nil && len(before) != 0 {
			return r, fmt.Errorf("its session not terminated: %w", termErr)
		}
		if len(before) != 0 {
			return r, errors.New("its session was terminated, yet no session ended")
		}
	case 1:
		for name := range gone {
			r.name = name
		}
		if known != "" && r.name != known {
			return r, fmt.Errorf("the session that ended is %s, not %s as recorded: nothing removed", r.name, known)
		}
	default:
		return r, fmt.Errorf("%d sessions ended at once (%s): nothing removed", len(gone), strings.Join(sortedKeys(gone), ", "))
	}
	if r.name == "" {
		r.name = known
	}
	if r.name != "" {
		if r.removed, err = remove(r.name); err != nil {
			return r, err
		}
	}
	start := func() error {
		return g.tracked(base, func() error {
			_, err := g.run(ctx, "list", "--all", "--format", "json")
			return err
		})
	}
	if base == "" {
		g.mu.Lock()
		base = g.base
		g.mu.Unlock()
	}
	g.making.Lock()
	if base != "" {
		err = g.withOurs(base, start)
	} else {
		err = start()
	}
	g.making.Unlock()
	if err != nil {
		return r, fmt.Errorf("its session not started again: %w", err)
	}
	after, err := g.sessions(ctx)
	if err != nil {
		return r, err
	}
	came := map[string]bool{}
	for id, name := range after {
		if _, was := mid[id]; !was {
			came[name] = true
		}
	}
	if r.name == "" {
		if len(came) != 1 {
			return r, fmt.Errorf("its session not told apart: %d sessions started (%s)", len(came), strings.Join(sortedKeys(came), ", "))
		}
		for name := range came {
			r.name = name
		}
	}
	return r, nil
}

func (g *wslcEngine) sessions(ctx context.Context) (map[string]string, error) {
	out, err := g.run(ctx, "system", "session", "list")
	if err != nil {
		return nil, err
	}
	return parseSessions(out), nil
}

func parseSessions(out []byte) map[string]string {
	found := map[string]string{}
	s := bufio.NewScanner(bytes.NewReader(out))
	for s.Scan() {
		fields := strings.Fields(s.Text())
		if len(fields) < 2 || strings.Trim(fields[0], "0123456789") != "" {
			continue
		}
		found[fields[0]] = fields[len(fields)-1]
	}
	return found
}

func (g *wslcEngine) grown(ctx context.Context, dir string) (bool, string, error) {
	disk, _ := fileSize(filepath.Join(dir, engineDisks[0]))
	swap, _ := fileSize(filepath.Join(dir, engineDisks[1]))
	if swap > engineSwapMost {
		return true, fmt.Sprintf("its swap disk is %s, over %s", formatBytes(swap), formatBytes(engineSwapMost)), nil
	}
	if disk <= engineDiskSlack {
		return false, "", nil
	}
	images, err := g.imageBytes(ctx)
	if err != nil {
		return false, "", fmt.Errorf("its disk (%s) not compared with its images: %w", formatBytes(disk), err)
	}
	if disk > images+engineDiskSlack {
		return true, fmt.Sprintf("its disk is %s, its images %s", formatBytes(disk), formatBytes(images)), nil
	}
	return false, "", nil
}

func (g *wslcEngine) imageBytes(ctx context.Context) (int64, error) {
	out, err := g.run(ctx, "images", "--format", "json")
	if err != nil {
		return 0, err
	}
	var total int64
	s := bufio.NewScanner(bytes.NewReader(out))
	s.Buffer(make([]byte, 1<<20), 16<<20)
	for s.Scan() {
		line := bytes.TrimSpace(s.Bytes())
		if len(line) == 0 {
			continue
		}
		var img struct {
			Size string `json:"Size"`
		}
		if err := json.Unmarshal(line, &img); err != nil {
			return 0, fmt.Errorf("wslc images: %w", err)
		}
		n, err := parseSize(img.Size)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, s.Err()
}

func engineMaxSize(total int64) string {
	return fmt.Sprintf("%dGB", engineMaxBytes(total)/1e9)
}

func engineMaxBytes(total int64) int64 {
	gb := int64(engineMaxStorage)
	if half := total / 2 / 1e9; total > 0 && half < gb {
		gb = max(half, 1)
	}
	return gb * 1e9
}

func sessionDir(base, name string) string {
	return filepath.Join(base, "wslc", "sessions", name)
}

func validSessionName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, `/\:*?"<>|`)
}

func readEngineSession(base string) string {
	body, err := os.ReadFile(filepath.Join(base, engineSessionFile))
	if err != nil {
		return ""
	}
	name := strings.TrimSpace(string(body))
	if !validSessionName(name) {
		return ""
	}
	return name
}

func writeEngineSession(base, name string) error {
	if !validSessionName(name) {
		return fmt.Errorf("session name %q", name)
	}
	return os.WriteFile(filepath.Join(base, engineSessionFile), []byte(name+"\n"), 0o644)
}

func hasEngineDisk(dir string) bool {
	for _, d := range engineDisks {
		if _, err := os.Lstat(filepath.Join(dir, d)); err == nil {
			return true
		}
	}
	return false
}

func anySessionDisk(base string) bool {
	entries, err := os.ReadDir(filepath.Join(base, "wslc", "sessions"))
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if entry.IsDir() && hasEngineDisk(filepath.Join(base, "wslc", "sessions", entry.Name())) {
			return true
		}
	}
	return false
}

func removeEngineDisks(dir string) (int64, error) {
	if !validSessionName(filepath.Base(dir)) {
		return 0, fmt.Errorf("%w: %s", errOutsideRoot, dir)
	}
	if _, linked := linkTarget(dir); linked {
		return 0, nil
	}
	var freed int64
	for _, d := range engineDisks {
		p := filepath.Join(dir, d)
		fi, err := os.Lstat(p)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return freed, err
		}
		if !fi.Mode().IsRegular() {
			return freed, fmt.Errorf("%w: %s is not a file", errScratchLink, p)
		}
		if err := os.Remove(p); err != nil {
			return freed, err
		}
		freed += fi.Size()
	}
	if entries, err := os.ReadDir(dir); err == nil && len(entries) == 0 {
		_ = os.Remove(dir)
	}
	return freed, nil
}

func lockedErr(err error) bool {
	var pe *fs.PathError
	return errors.As(err, &pe) && !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, errOutsideRoot) && !errors.Is(err, errScratchLink)
}

func fileSize(p string) (int64, error) {
	fi, err := os.Stat(p)
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

func engineBytes(base string) int64 {
	var total int64
	_ = filepath.WalkDir(base, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.Type().IsRegular() {
			if fi, err := d.Info(); err == nil {
				total += allocatedBytes(fi)
			}
		}
		return nil
	})
	return total
}

func samePlace(a, b string) bool {
	return strings.EqualFold(filepath.Clean(a), filepath.Clean(b))
}

func slicesContainsPlace(list []string, p string) bool {
	for _, x := range list {
		if samePlace(x, p) {
			return true
		}
	}
	return false
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func readEngineSetting(path, key string) (string, error) {
	body, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	lines, _ := splitSettings(body)
	start, end := sessionBlock(lines)
	for i := start; i < end; i++ {
		if k, v, ok := settingLine(lines[i]); ok && k == key {
			if v == "default" {
				return "", nil
			}
			return v, nil
		}
	}
	return "", nil
}

func removeEngineSettings(path string, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	body, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	lines, eol := splitSettings(body)
	start, end := sessionBlock(lines)
	if start < 0 {
		return nil
	}
	kept := append([]string(nil), lines[:start]...)
	removed := false
	for i := start; i < end; i++ {
		if k, _, ok := settingLine(lines[i]); ok && slices.Contains(keys, k) {
			removed = true
			continue
		}
		kept = append(kept, lines[i])
	}
	if !removed {
		return nil
	}
	kept = append(kept, lines[end:]...)
	tmp := path + ".kairo-new"
	if err := os.WriteFile(tmp, []byte(strings.Join(kept, eol)+eol), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func writeEngineSettings(path string, values map[string]string) error {
	body, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	lines, eol := splitSettings(body)
	start, end := sessionBlock(lines)
	if start < 0 {
		lines = append(lines, "session:")
		start, end = len(lines), len(lines)
	}
	indent := "  "
	for i := start; i < end; i++ {
		if trimmed := strings.TrimLeft(lines[i], " \t"); trimmed != "" && !strings.HasPrefix(trimmed, "#") {
			indent = lines[i][:len(lines[i])-len(trimmed)]
			break
		}
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		line := indent + key + ": " + quoteSetting(values[key])
		replaced := false
		for i := start; i < end; i++ {
			if k, _, ok := settingLine(lines[i]); ok && k == key {
				lines[i], replaced = line, true
				break
			}
		}
		if !replaced {
			lines = append(lines[:end], append([]string{line}, lines[end:]...)...)
			end++
		}
	}
	out := strings.Join(lines, eol) + eol
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".kairo-new"
	if err := os.WriteFile(tmp, []byte(out), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func splitSettings(body []byte) ([]string, string) {
	text := string(body)
	eol := "\n"
	if strings.Contains(text, "\r\n") {
		eol = "\r\n"
	}
	text = strings.TrimRight(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	if text == "" {
		return nil, eol
	}
	return strings.Split(text, "\n"), eol
}

func sessionBlock(lines []string) (int, int) {
	for i, line := range lines {
		if strings.TrimRight(stripComment(line), " \t") != "session:" {
			continue
		}
		end := i + 1
		for end < len(lines) {
			l := lines[end]
			if trimmed := strings.TrimLeft(l, " \t"); trimmed != "" && trimmed == l {
				break
			}
			end++
		}
		for end > i+1 && strings.TrimSpace(lines[end-1]) == "" {
			end--
		}
		return i + 1, end
	}
	return -1, -1
}

func settingLine(line string) (string, string, bool) {
	trimmed := strings.TrimLeft(line, " \t")
	if trimmed == line || strings.HasPrefix(trimmed, "#") {
		return "", "", false
	}
	key, value, ok := strings.Cut(stripComment(trimmed), ":")
	if !ok {
		return "", "", false
	}
	return strings.TrimSpace(key), unquoteSetting(strings.TrimSpace(value)), true
}

func stripComment(s string) string {
	quote := byte(0)
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == '#' && (i == 0 || s[i-1] == ' ' || s[i-1] == '\t'):
			return s[:i]
		}
	}
	return s
}

func quoteSetting(v string) string {
	return "'" + strings.ReplaceAll(v, "'", "''") + "'"
}

func unquoteSetting(v string) string {
	if len(v) >= 2 && v[0] == '\'' && v[len(v)-1] == '\'' {
		return strings.ReplaceAll(v[1:len(v)-1], "''", "'")
	}
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		return strings.ReplaceAll(strings.ReplaceAll(v[1:len(v)-1], `\\`, `\`), `\"`, `"`)
	}
	return v
}

const (
	guestMemoryFresh = 10 * time.Minute
	guestMemoryRetry = 30 * time.Second
)

func memTotalOf(meminfo []byte) int64 {
	for _, line := range strings.Split(string(meminfo), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "MemTotal:" {
			kb, err := strconv.ParseInt(fields[1], 10, 64)
			if err != nil || kb <= 0 {
				return 0
			}
			return kb << 10
		}
	}
	return 0
}

func (e *Local) GuestMemory() (int64, bool) {
	if e.Kind != config.KindWSLC {
		return 0, false
	}
	g := e.wslcEngine()
	g.memMu.Lock()
	total, fresh := g.memTotal, !g.memAt.IsZero() && time.Since(g.memAt) < guestMemoryFresh
	if !fresh && !g.memReading {
		g.memReading = true
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			out, err := g.run(ctx, "system", "session", "run", "cat", "/proc/meminfo")
			read := int64(0)
			if err == nil {
				read = memTotalOf(out)
			}
			g.memMu.Lock()
			defer g.memMu.Unlock()
			g.memReading, g.memAt = false, time.Now()
			if read > 0 {
				g.memTotal = read
			} else {
				g.memAt = time.Now().Add(guestMemoryRetry - guestMemoryFresh)
			}
		}()
	}
	g.memMu.Unlock()
	return total, total > 0
}

func (e *Local) GuestHeld() (string, int64, bool) {
	if e.Kind != config.KindWSLC {
		return "", 0, false
	}
	s, ok := e.storeWork().containersStore()
	if !ok {
		return "", 0, false
	}
	session := readEngineSession(engineBase(s.decl.Root))
	if session == "" {
		return "", 0, false
	}
	e.mu.Lock()
	ids := make([]string, 0, len(e.running))
	for id := range e.running {
		ids = append(ids, id)
	}
	e.mu.Unlock()
	var held int64
	for _, id := range ids {
		current, _, ok := readRAMHeld(e.containerDir(id))
		if !ok {
			return "", 0, false
		}
		held += current
	}
	return session, held, true
}
