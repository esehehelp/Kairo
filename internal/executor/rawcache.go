package executor

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"syscall"
	"time"

	"kairo/internal/loader"
	"kairo/internal/machine"
	"kairo/internal/store"
)

const rawDirName = "raw"

const maxSocketPath = 107

const rawViewGrace = 10 * time.Minute

var sha256Name = regexp.MustCompile(`^[0-9a-f]{64}$`)

var unitsName = regexp.MustCompile(`^([0-9a-f]{64})\.u[0-9a-f]{16}$`)
var attemptIDName = regexp.MustCompile(`^att_[0-9a-f]{32}$`)

type rawCache struct {
	w       *storeWorker
	storeID string
	root    string
	dir     string
	floor   func() int64
	fetch   *loader.Fetcher
	again   time.Duration

	viewing  sync.Mutex
	mu       sync.Mutex
	flights  map[string]*rawFlight
	reserved int64
	views    map[string]*rawView
	counted  map[string]bool
	swept    time.Time
	building map[string]*unitsFlight
	wants    map[string]rawRoomWant
}

type rawRoomWant struct {
	bytes int64
	at    time.Time
}

const rawWantLife = 3 * time.Minute

const rawFloorMost = 16 << 30

func (c *rawCache) want(url string, bytes int64) {
	c.mu.Lock()
	if c.wants == nil {
		c.wants = map[string]rawRoomWant{}
	}
	c.wants[url] = rawRoomWant{bytes: max(bytes, 1), at: time.Now()}
	c.mu.Unlock()
	c.w.soon(&c.w.evictions)
}

func (c *rawCache) wantMet(url string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.wants, url)
}

func (c *rawCache) wanted() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var total int64
	for url, w := range c.wants {
		if time.Since(w.at) > rawWantLife {
			delete(c.wants, url)
			continue
		}
		total += w.bytes
	}
	return total
}

func (e *storeWorker) rawWanted() map[string]int64 {
	e.mu.Lock()
	caches := make([]*rawCache, 0, len(e.raws))
	for _, c := range e.raws {
		caches = append(caches, c)
	}
	e.mu.Unlock()
	var out map[string]int64
	for _, c := range caches {
		if n := c.wanted(); n > 0 {
			if out == nil {
				out = map[string]int64{}
			}
			out[c.storeID] += n
		}
	}
	return out
}

type unitsFlight struct {
	done    chan struct{}
	records int64
	err     error
}

type rawFlight struct {
	done     chan struct{}
	askers   sync.WaitGroup
	declared loader.File
	identity loader.File
	kept     bool
	err      error
}

type rawWant struct {
	File     loader.File      `json:"file"`
	Readings []rawWantReading `json:"readings"`
}

type rawWantReading struct {
	Format string `json:"format"`
	Field  string `json:"field,omitempty"`
}

type rawView struct {
	attempt  string
	dir      string
	mu       sync.Mutex
	wants    map[string]rawWant
	ln       net.Listener
	gone     time.Time
	requests string
	stop     chan struct{}
}

func (v *rawView) close() {
	v.ln.Close()
	select {
	case <-v.stop:
	default:
		close(v.stop)
	}
}

func (v *rawView) stopped() bool {
	select {
	case <-v.stop:
		return true
	default:
		return false
	}
}

func (c *rawCache) handed(v *rawView, url string, identity loader.File) {
	v.mu.Lock()
	defer v.mu.Unlock()
	want := v.wants[url]
	if want.File.Identified() {
		return
	}
	identity.PublishedSHA256, identity.PublishedSize = want.File.PublishedSHA256, want.File.PublishedSize
	want.File = identity
	v.wants[url] = want
	body, err := json.Marshal(v.wants)
	if err == nil {
		err = writeFileAtomic(filepath.Join(c.dir, ".attempts", v.attempt+".json"), body)
	}
	if err != nil {
		c.w.Logger.Warn("raw view not kept", "attempt_id", v.attempt, "error", err)
	}
}

func (e *storeWorker) keepRawCaches() {
	for _, s := range e.servedStores() {
		if !s.usable || s.decl.Class != machine.StoreVolatile {
			continue
		}
		if _, isLocal := s.fs.(localStoreFS); !isLocal {
			continue
		}
		c, err := e.rawCacheFor(s)
		if err != nil {
			e.Logger.Warn("raw cache not started", "store_id", s.decl.ID, "error", err)
			continue
		}
		c.sweep()
	}
}

func (e *storeWorker) rawCacheFor(s servedStore) (*rawCache, error) {
	e.mu.Lock()
	if c, ok := e.raws[s.decl.ID]; ok && c.root == s.decl.Root {
		e.mu.Unlock()
		return c, nil
	}
	e.mu.Unlock()
	e.rawInit.Lock()
	defer e.rawInit.Unlock()
	e.mu.Lock()
	if c, ok := e.raws[s.decl.ID]; ok && c.root == s.decl.Root {
		e.mu.Unlock()
		return c, nil
	}
	e.mu.Unlock()
	dir := filepath.Join(s.decl.Root, rawDirName)
	for _, d := range []string{dir, filepath.Join(dir, ".partial"), filepath.Join(dir, ".attempts"), filepath.Join(dir, rawAnswersDir), filepath.Join(dir, "views")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}
	for _, d := range []string{filepath.Join(dir, ".partial"), filepath.Join(dir, ".attempts"), filepath.Join(dir, rawAnswersDir)} {
		if err := os.Chmod(d, 0o700); err != nil {
			return nil, err
		}
	}
	if entries, err := os.ReadDir(filepath.Join(dir, ".partial")); err == nil {
		for _, entry := range entries {
			_ = os.Remove(filepath.Join(dir, ".partial", entry.Name()))
		}
	}
	decl := s.decl
	c := &rawCache{w: e, storeID: decl.ID, root: decl.Root, dir: dir, flights: map[string]*rawFlight{}, views: map[string]*rawView{}, counted: map[string]bool{},
		floor: func() int64 {
			if decl.ReserveFreeBytes > 0 {
				return decl.ReserveFreeBytes
			}
			total, _, err := diskUsage(decl.Root)
			if err != nil {
				return 1 << 30
			}
			return min(total/10, rawFloorMost)
		},
		again: rawPeersAgain,
		fetch: &loader.Fetcher{Origin: loader.HTTPOrigin{}, GiveUp: rawFlightGiveUp, Problem: func(f loader.File, err error) {
			if err != nil {
				e.Logger.Warn("raw file not fetched yet", "url", f.URL, "error", err)
			}
		}}}
	c.fetch.Origin = rawOrigin{c: c}
	c.restoreViews()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.raws == nil {
		e.raws = map[string]*rawCache{}
	}
	e.raws[decl.ID] = c
	return c, nil
}

func (c *rawCache) restoreViews() {
	entries, err := os.ReadDir(filepath.Join(c.dir, ".attempts"))
	if err != nil {
		return
	}
	for _, entry := range entries {
		id, ok := cutSuffix(entry.Name(), ".json")
		if !ok || !attemptIDName.MatchString(id) {
			continue
		}
		c.mu.Lock()
		_, served := c.views[id]
		c.mu.Unlock()
		if served {
			continue
		}
		body, err := os.ReadFile(filepath.Join(c.dir, ".attempts", entry.Name()))
		var wants map[string]rawWant
		if err == nil {
			err = json.Unmarshal(body, &wants)
		}
		if err == nil {
			err = c.openView(id, wants)
		}
		if err != nil {
			c.w.Logger.Warn("raw view not served again", "attempt_id", id, "error", err)
		}
	}
}

func isDir(p string) bool {
	info, err := os.Stat(p)
	return err == nil && info.IsDir()
}

func cutSuffix(s, suffix string) (string, bool) {
	if len(s) < len(suffix) || s[len(s)-len(suffix):] != suffix {
		return "", false
	}
	return s[:len(s)-len(suffix)], true
}

func (c *rawCache) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, v := range c.views {
		v.close()
	}
}

func (c *rawCache) attach(launch *store.Launch, asFiles bool) (string, string, error) {
	wants := map[string]rawWant{}
	for _, s := range launch.Streams {
		for _, src := range s.Spec.Sources {
			for _, f := range src.Files {
				w, seen := wants[f.URL]
				if seen {
					merged, ok := mergeDeclared(w.File, f)
					if !ok {
						return "", "", fmt.Errorf("%s is declared twice with different pins (sha256 %q and %q)", f.URL, cmp.Or(w.File.SHA256, w.File.PublishedSHA256), cmp.Or(f.SHA256, f.PublishedSHA256))
					}
					f = merged
				}
				w.File = f
				w.Readings = append(w.Readings, rawWantReading{Format: src.Format, Field: src.Field})
				wants[f.URL] = w
			}
		}
	}
	body, err := json.Marshal(wants)
	if err != nil {
		return "", "", err
	}
	id := launch.Attempt.ID
	if !attemptIDName.MatchString(id) {
		return "", "", fmt.Errorf("attempt id %q", id)
	}
	requests := ""
	if asFiles {
		requests = filepath.Join(c.dir, "views", id+rawRequestsSuffix)
		if err := os.MkdirAll(requests, 0o777); err != nil {
			return "", "", err
		}
	}
	if err := writeFileAtomic(filepath.Join(c.dir, ".attempts", id+".json"), body); err != nil {
		return "", "", err
	}
	if err := c.openView(id, wants); err != nil {
		return "", "", err
	}
	return filepath.Join(c.dir, "views", id), requests, nil
}

const rawRequestsSuffix = ".requests"

func mergeDeclared(a, b loader.File) (loader.File, bool) {
	out := a
	pick := func(x *string, y string) bool {
		if *x == "" {
			*x = y
		}
		return y == "" || *x == y
	}
	ok := pick(&out.SHA256, b.SHA256) && pick(&out.PublishedSHA256, b.PublishedSHA256)
	if out.Size == 0 {
		out.Size = b.Size
	}
	ok = ok && (b.Size == 0 || out.Size == b.Size)
	if out.PublishedSize == nil {
		out.PublishedSize = b.PublishedSize
	}
	ok = ok && (b.PublishedSize == nil || *out.PublishedSize == *b.PublishedSize)
	if out.ChunkBytes == 0 {
		out.ChunkBytes, out.Chunks = b.ChunkBytes, b.Chunks
	}
	ok = ok && (b.ChunkBytes == 0 || out.ChunkBytes == b.ChunkBytes && equalStrings(out.Chunks, b.Chunks))
	return out, ok
}

func (c *rawCache) watchRequests(v *rawView) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-v.stop
		cancel()
	}()
	slots := make(chan struct{}, rawAnswering)
	answer := func(id string) {
		defer func() { <-slots }()
		c.answerRequest(ctx, v, id)
	}
	var leftover []string
	if entries, err := os.ReadDir(v.requests); err == nil {
		for _, entry := range entries {
			if id, ok := cutSuffix(entry.Name(), ".taken"); ok && requestIDName.MatchString(id) && entry.Type().IsRegular() {
				leftover = append(leftover, id)
			}
		}
	}
	go func() {
		for _, id := range leftover {
			select {
			case slots <- struct{}{}:
				go answer(id)
			case <-ctx.Done():
				return
			}
		}
	}()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		entries, err := os.ReadDir(v.requests)
		if err != nil {
			continue
		}
		type waiting struct {
			id   string
			made time.Time
		}
		var asked []waiting
		for _, entry := range entries {
			id, ok := cutSuffix(entry.Name(), ".req")
			if !ok || !requestIDName.MatchString(id) || !entry.Type().IsRegular() {
				continue
			}
			if info, err := entry.Info(); err == nil {
				asked = append(asked, waiting{id: id, made: info.ModTime()})
			}
		}
		slices.SortStableFunc(asked, func(a, b waiting) int { return a.made.Compare(b.made) })
	take:
		for _, r := range asked {
			select {
			case slots <- struct{}{}:
			default:
				break take
			}
			if os.Rename(filepath.Join(v.requests, r.id+".req"), filepath.Join(v.requests, r.id+".taken")) != nil {
				<-slots
				continue
			}
			go answer(r.id)
		}
	}
}

func (c *rawCache) answerRequest(ctx context.Context, v *rawView, id string) {
	if v.stopped() {
		return
	}
	taken := filepath.Join(v.requests, id+".taken")
	body, err := readRegular(taken, rawRequestBytes)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	status, answer := http.StatusBadRequest, loader.EnsureAnswer{Error: "a request names a file by its URL"}
	var req loader.EnsureRequest
	if err == nil && json.Unmarshal(body, &req) == nil && req.URL != "" {
		status, answer = c.answer(ctx, v, req)
	}
	if v.stopped() {
		return
	}
	out, _ := json.Marshal(loader.FileAnswer{Status: status, Answer: answer})
	if err := c.publishAnswer(v, id, out); err != nil {
		c.w.Logger.Warn("raw request not answered", "attempt_id", v.attempt, "error", err)
		return
	}
	_ = os.Remove(taken)
}

const (
	rawAnswersDir   = ".answers"
	rawRequestBytes = 1 << 16
	rawAnswering    = 16
)

func (c *rawCache) publishAnswer(v *rawView, id string, body []byte) error {
	f, err := os.CreateTemp(filepath.Join(c.dir, rawAnswersDir), "answer-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, err = f.Write(body)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, filepath.Join(v.requests, id+".resp"))
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}

var requestIDName = regexp.MustCompile(`^[0-9a-f]{16,64}$`)

func (c *rawCache) openView(id string, wants map[string]rawWant) error {
	c.viewing.Lock()
	defer c.viewing.Unlock()
	c.mu.Lock()
	if _, ok := c.views[id]; ok {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()
	dir := filepath.Join(c.dir, "views", id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	sock := filepath.Join(dir, loader.AgentSocket)
	if len(sock) > maxSocketPath {
		return fmt.Errorf("the raw view's socket %s is longer than %d bytes: a store root of at most %d characters", sock, maxSocketPath, maxSocketPath-(len(sock)-len(c.root)))
	}
	_ = os.Remove(sock)
	ln, err := net.Listen("unix", sock)
	if err != nil {
		return err
	}
	if err := os.Chmod(sock, 0o666); err != nil {
		ln.Close()
		return err
	}
	v := &rawView{attempt: id, dir: dir, wants: wants, ln: ln, stop: make(chan struct{})}
	if requests := dir + rawRequestsSuffix; isDir(requests) {
		v.requests = requests
		go c.watchRequests(v)
	}
	c.mu.Lock()
	c.views[id] = v
	c.mu.Unlock()
	go func() {
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { c.serve(v, w, r) }), ReadHeaderTimeout: time.Minute}
		_ = srv.Serve(ln)
	}()
	return nil
}

func (c *rawCache) sweep() {
	c.mu.Lock()
	if time.Since(c.swept) < 30*time.Second {
		c.mu.Unlock()
		return
	}
	c.swept = time.Now()
	c.mu.Unlock()
	c.restoreViews()
	c.sweepUnits()
	c.mu.Lock()
	views := make([]*rawView, 0, len(c.views))
	for _, v := range c.views {
		views = append(views, v)
	}
	c.mu.Unlock()
	for _, v := range views {
		if c.w.attemptRunsHere(v.attempt) {
			v.gone = time.Time{}
			continue
		}
		if v.gone.IsZero() {
			v.gone = time.Now()
			continue
		}
		if time.Since(v.gone) < rawViewGrace {
			continue
		}
		v.close()
		c.mu.Lock()
		delete(c.views, v.attempt)
		c.mu.Unlock()
		if v.requests != "" {
			_ = os.RemoveAll(v.requests)
		}
		if err := os.RemoveAll(v.dir); err != nil {
			c.w.Logger.Warn("raw view not removed", "attempt_id", v.attempt, "error", err)
			continue
		}
		_ = os.Remove(filepath.Join(c.dir, ".attempts", v.attempt+".json"))
	}
}

func (c *rawCache) serve(v *rawView, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/ensure" {
		http.NotFound(w, r)
		return
	}
	var req loader.EnsureRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil || req.URL == "" {
		writeEnsure(w, http.StatusBadRequest, loader.EnsureAnswer{Error: "a request names a file by its URL"})
		return
	}
	status, answer := c.answer(r.Context(), v, req)
	writeEnsure(w, status, answer)
}

func (c *rawCache) answer(ctx context.Context, v *rawView, req loader.EnsureRequest) (int, loader.EnsureAnswer) {
	if req.Units == nil {
		return c.ensureFor(ctx, v, req.URL)
	}
	return c.unitsFor(ctx, v, req.URL, *req.Units)
}

func (c *rawCache) unitsFor(ctx context.Context, v *rawView, url string, reading loader.UnitsReading) (int, loader.EnsureAnswer) {
	v.mu.Lock()
	want, ok := v.wants[url]
	v.mu.Unlock()
	if !ok {
		return http.StatusForbidden, loader.EnsureAnswer{Error: url + " is no file of this attempt's streams"}
	}
	read := false
	for _, r := range want.Readings {
		read = read || r.Format == reading.Format && r.Field == reading.Field
	}
	if !read {
		return http.StatusForbidden, loader.EnsureAnswer{Error: fmt.Sprintf("this attempt's streams do not read %s as %s (field %q)", url, reading.Format, reading.Field)}
	}
	status, answer := c.handOver(ctx, v, want)
	if status != http.StatusOK || answer.Fallback || !loader.ReadAsUnits(reading.Format, reading.Field, want.File.Name) {
		return status, answer
	}
	name, err := loader.UnitsFileName(answer.File.SHA256, reading.Format, reading.Field, want.File.Name)
	if err != nil {
		return http.StatusBadRequest, loader.EnsureAnswer{Error: err.Error()}
	}
	records, err := c.units(ctx, answer.File, want.File.Name, reading, name)
	if errors.Is(err, errNoUnitsRoom) {
		return status, answer
	}
	if err != nil {
		return http.StatusServiceUnavailable, loader.EnsureAnswer{Error: err.Error()}
	}
	rawLinks.Lock()
	err = os.Link(filepath.Join(c.dir, name), filepath.Join(v.dir, name))
	rawLinks.Unlock()
	if err != nil && !errors.Is(err, os.ErrExist) {
		return http.StatusServiceUnavailable, loader.EnsureAnswer{Error: err.Error()}
	}
	answer.Units, answer.Records = name, records
	return status, answer
}

var errNoUnitsRoom = errors.New("no room for a units file")

func (c *rawCache) units(ctx context.Context, identity loader.File, name string, reading loader.UnitsReading, units string) (int64, error) {
	c.mu.Lock()
	if c.building == nil {
		c.building = map[string]*unitsFlight{}
	}
	f, ok := c.building[units]
	if !ok {
		f = &unitsFlight{done: make(chan struct{})}
		c.building[units] = f
		go func() {
			f.records, f.err = c.buildUnits(identity, name, reading, units)
			c.mu.Lock()
			delete(c.building, units)
			c.mu.Unlock()
			close(f.done)
		}()
	}
	c.mu.Unlock()
	select {
	case <-f.done:
		return f.records, f.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (c *rawCache) buildUnits(identity loader.File, name string, reading loader.UnitsReading, units string) (int64, error) {
	path := filepath.Join(c.dir, units)
	if n, err := loader.UnitsRecords(path); err == nil {
		return n, nil
	}
	raw := filepath.Join(c.dir, identity.SHA256)
	pinRaw(raw)
	defer unpinRaw(raw)
	release, ok := c.reserve(context.Background(), identity.Size)
	if !ok {
		return 0, errNoUnitsRoom
	}
	defer release()
	partial := filepath.Join(c.dir, ".partial", units)
	n, err := loader.BuildUnitsFile(raw, name, reading.Format, reading.Field, partial)
	if errors.Is(err, syscall.ENOSPC) {
		os.Remove(partial)
		return 0, errNoUnitsRoom
	}
	if err != nil {
		os.Remove(partial)
		return 0, err
	}
	if err := os.Rename(partial, path); err != nil {
		os.Remove(partial)
		return 0, err
	}
	c.w.Logger.Info("raw file cut into units", "sha256", identity.SHA256, "format", reading.Format, "field", reading.Field, "records", n, "store_id", c.storeID)
	return n, nil
}

func (c *rawCache) ensureFor(ctx context.Context, v *rawView, url string) (int, loader.EnsureAnswer) {
	v.mu.Lock()
	want, ok := v.wants[url]
	v.mu.Unlock()
	if !ok {
		return http.StatusForbidden, loader.EnsureAnswer{Error: url + " is no file of this attempt's streams"}
	}
	return c.handOver(ctx, v, want)
}

func writeEnsure(w http.ResponseWriter, status int, answer loader.EnsureAnswer) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(answer)
}

func (c *rawCache) handOver(ctx context.Context, v *rawView, want rawWant) (int, loader.EnsureAnswer) {
	fail := func(err error) (int, loader.EnsureAnswer) {
		answer := loader.EnsureAnswer{Error: err.Error(), Changed: errors.Is(err, loader.ErrChanged) || errors.Is(err, store.ErrRawChanged)}
		switch {
		case answer.Changed:
			return http.StatusConflict, answer
		case errors.Is(err, store.ErrStreamReportRefused):
			return http.StatusForbidden, answer
		}
		return http.StatusServiceUnavailable, answer
	}
	if want.File.Identified() && sha256Name.MatchString(want.File.SHA256) {
		link := filepath.Join(v.dir, want.File.SHA256)
		if info, err := os.Stat(link); err == nil && info.Mode().IsRegular() && info.Size() == want.File.Size && linkedTo(link, filepath.Join(c.dir, want.File.SHA256), true) {
			if err := sameAsDeclared(want.File, want.File); err != nil {
				return fail(err)
			}
			for _, reading := range want.Readings {
				c.count(v, want.File, reading)
			}
			return http.StatusOK, loader.EnsureAnswer{File: want.File, Name: want.File.SHA256}
		}
	}
	for again := 0; ; again++ {
		identity, kept, release, err := c.ready(ctx, want.File)
		if err != nil {
			release()
			return fail(err)
		}
		if err := sameAsDeclared(identity, want.File); err != nil {
			release()
			return fail(err)
		}
		if !kept {
			release()
			return http.StatusOK, loader.EnsureAnswer{File: identity, Fallback: true}
		}
		link, held := filepath.Join(v.dir, identity.SHA256), filepath.Join(c.dir, identity.SHA256)
		rawLinks.Lock()
		err = os.Link(held, link)
		if errors.Is(err, os.ErrExist) && !linkedTo(link, held, false) {
			if err = os.Remove(link); err == nil {
				err = os.Link(held, link)
			}
		}
		rawLinks.Unlock()
		release()
		if errors.Is(err, os.ErrNotExist) && again == 0 {
			continue
		}
		if err != nil && !errors.Is(err, os.ErrExist) {
			return fail(err)
		}
		c.handed(v, want.File.URL, identity)
		for _, reading := range want.Readings {
			c.count(v, identity, reading)
		}
		return http.StatusOK, loader.EnsureAnswer{File: identity, Name: identity.SHA256}
	}
}

func linkedTo(link, kept string, keptGone bool) bool {
	a, err := os.Stat(link)
	if err != nil {
		return false
	}
	b, err := os.Stat(kept)
	if err != nil {
		return keptGone && errors.Is(err, os.ErrNotExist)
	}
	return os.SameFile(a, b)
}

func sameAsDeclared(identity, declared loader.File) error {
	if declared.Identified() && (declared.SHA256 != identity.SHA256 || declared.Size != identity.Size || declared.ChunkBytes != identity.ChunkBytes || !equalStrings(declared.Chunks, identity.Chunks)) {
		return fmt.Errorf("%w: %s is %s (%d bytes), identified as %s (%d bytes)", loader.ErrChanged, identity.URL, identity.SHA256, identity.Size, declared.SHA256, declared.Size)
	}
	pinned := identity
	pinned.PublishedSHA256, pinned.PublishedSize = declared.PublishedSHA256, declared.PublishedSize
	if !declared.Identified() && declared.SHA256 != "" && pinned.PublishedSHA256 == "" {
		pinned.PublishedSHA256 = declared.SHA256
	}
	if why := pinned.AsPublished(); why != "" {
		return fmt.Errorf("%w: %s", loader.ErrChanged, why)
	}
	return nil
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (c *rawCache) ready(ctx context.Context, declared loader.File) (loader.File, bool, func(), error) {
	c.mu.Lock()
	f, ok := c.flights[declared.URL]
	if !ok {
		f = &rawFlight{done: make(chan struct{}), declared: declared}
		c.flights[declared.URL] = f
		f.askers.Add(1)
		go func() {
			var pinned string
			f.identity, f.kept, pinned, f.err = c.make(context.Background(), declared)
			c.mu.Lock()
			delete(c.flights, declared.URL)
			c.mu.Unlock()
			close(f.done)
			if pinned != "" {
				f.askers.Wait()
				unpinRaw(pinned)
			}
		}()
	} else {
		f.askers.Add(1)
	}
	c.mu.Unlock()
	release := sync.OnceFunc(f.askers.Done)
	select {
	case <-f.done:
		if errors.Is(f.err, loader.ErrChanged) && !samePins(f.declared, declared) {
			release()
			return c.ready(ctx, declared)
		}
		identity := f.identity
		if f.err == nil {
			identity.Name = declared.Name
		}
		return identity, f.kept, release, f.err
	case <-ctx.Done():
		release()
		return loader.File{}, false, func() {}, ctx.Err()
	}
}

func samePins(a, b loader.File) bool {
	sizeA, sizeB := int64(-1), int64(-1)
	if a.PublishedSize != nil {
		sizeA = *a.PublishedSize
	}
	if b.PublishedSize != nil {
		sizeB = *b.PublishedSize
	}
	return a.PublishedSHA256 == b.PublishedSHA256 && sizeA == sizeB && a.SHA256 == b.SHA256 && a.Size == b.Size && equalStrings(a.Chunks, b.Chunks)
}

func (c *rawCache) make(ctx context.Context, declared loader.File) (loader.File, bool, string, error) {
	canonical, found, err := c.identityOf(ctx, declared.URL)
	if err != nil {
		return loader.File{}, false, "", err
	}
	if found {
		canonical.Name = declared.Name
		path := filepath.Join(c.dir, canonical.SHA256)
		pinRaw(path)
		if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() && info.Size() == canonical.Size {
			return c.handing(ctx, canonical, path)
		}
		unpinRaw(path)
	} else if sha256Name.MatchString(declared.PublishedSHA256) {
		path := filepath.Join(c.dir, declared.PublishedSHA256)
		pinRaw(path)
		identity, ok, err := c.keptAsPublished(declared)
		if err != nil {
			unpinRaw(path)
			return loader.File{}, false, "", err
		}
		if ok {
			if err := c.identified(ctx, identity); err != nil {
				unpinRaw(path)
				return loader.File{}, false, "", err
			}
			return c.handing(ctx, identity, path)
		}
		unpinRaw(path)
	}
	size := declared.Size
	if found {
		size = canonical.Size
	}
	known := size > 0 || found || isObjectURL(declared.URL) && declared.PublishedSize != nil
	if !known {
		size = c.contentLength(ctx, declared)
		known = size > 0
	}
	release := func() {}
	if known {
		release, known = c.reserve(ctx, size)
	}
	if !known {
		c.want(declared.URL, size)
		identity, kept, err := c.notKept(ctx, declared, canonical, found)
		return identity, kept, "", err
	}
	defer release()
	identity, partial, err := c.fetchInto(ctx, declared, canonical, found, size)
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, errPastReserved) {
		c.want(declared.URL, size)
		identity, kept, err := c.notKept(ctx, declared, canonical, found)
		return identity, kept, "", err
	}
	c.wantMet(declared.URL)
	if err != nil {
		return loader.File{}, false, "", err
	}
	if !found {
		if err := c.identified(ctx, identity); err != nil {
			os.Remove(partial)
			return loader.File{}, false, "", err
		}
	}
	path := filepath.Join(c.dir, identity.SHA256)
	pinRaw(path)
	if err := installRaw(partial, path, identity.Size); err != nil {
		unpinRaw(path)
		return loader.File{}, false, "", err
	}
	c.w.Logger.Info("raw file kept", "url", identity.URL, "sha256", identity.SHA256, "bytes", identity.Size, "store_id", c.storeID)
	return c.handing(ctx, identity, path)
}

func (c *rawCache) identified(ctx context.Context, identity loader.File) error {
	return c.retryDaemon(ctx, func() error { return c.w.Store.RawPlaced(ctx, c.w.ID, "", "", identity) })
}

func (c *rawCache) handing(ctx context.Context, identity loader.File, path string) (loader.File, bool, string, error) {
	if err := c.placed(ctx, identity); err != nil && !errors.Is(err, store.ErrRawEvicting) {
		unpinRaw(path)
		return loader.File{}, false, "", err
	}
	return identity, true, path, nil
}

const (
	rawFlightGiveUp = 3 * time.Minute
	rawPeersAgain   = 30 * time.Second
)

var rawPins = map[string]int{}

func pinRaw(path string) {
	rawLinks.Lock()
	defer rawLinks.Unlock()
	rawPins[path]++
}

func unpinRaw(path string) {
	rawLinks.Lock()
	defer rawLinks.Unlock()
	if rawPins[path]--; rawPins[path] <= 0 {
		delete(rawPins, path)
	}
}

func installRaw(partial, installed string, size int64) error {
	defer os.Remove(partial)
	rawLinks.Lock()
	defer rawLinks.Unlock()
	err := os.Link(partial, installed)
	if errors.Is(err, os.ErrExist) {
		if info, serr := os.Stat(installed); serr == nil && info.Mode().IsRegular() && info.Size() == size && hashIs(installed, filepath.Base(installed)) {
			return nil
		}
		return os.Rename(partial, installed)
	}
	return err
}

func hashIs(path, sha string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return false
	}
	return hex.EncodeToString(h.Sum(nil)) == sha
}

func (c *rawCache) keptAsPublished(declared loader.File) (loader.File, bool, error) {
	if !sha256Name.MatchString(declared.PublishedSHA256) {
		return loader.File{}, false, nil
	}
	f, err := os.Open(filepath.Join(c.dir, declared.PublishedSHA256))
	if err != nil {
		return loader.File{}, false, nil
	}
	defer f.Close()
	id := newIdentifier(loader.DefaultChunkBytes)
	if _, err := io.Copy(id, f); err != nil {
		return loader.File{}, false, nil
	}
	identity := id.file(declared.Name, declared.URL)
	if identity.SHA256 != declared.PublishedSHA256 {
		return loader.File{}, false, nil
	}
	if err := sameAsDeclared(identity, declared); err != nil {
		return loader.File{}, false, err
	}
	return identity, true, nil
}

func (c *rawCache) notKept(ctx context.Context, declared, canonical loader.File, found bool) (loader.File, bool, error) {
	if isObjectURL(declared.URL) {
		return loader.File{}, false, fmt.Errorf("store %s has no room to keep %s (%d bytes) now, and an object's file is read from the raw cache only", c.storeID, declared.Name, declared.Size)
	}
	if found {
		return canonical, false, nil
	}
	identity, err := c.identifyInto(ctx, declared, loader.File{}, false, io.Discard, func(ctx context.Context, read loader.File) (io.ReadCloser, error) {
		return c.fetch.Open(ctx, read, 0)
	})
	if err != nil {
		return loader.File{}, false, err
	}
	if err := c.retryDaemon(ctx, func() error { return c.w.Store.RawPlaced(ctx, c.w.ID, "", "", identity) }); err != nil {
		return loader.File{}, false, err
	}
	return identity, false, nil
}

func (c *rawCache) readInto(ctx context.Context, declared, canonical loader.File, found bool, reserved int64, open func(context.Context, loader.File) (io.ReadCloser, error)) (loader.File, string, error) {
	var suffix [8]byte
	_, _ = rand.Read(suffix[:])
	partial := filepath.Join(c.dir, ".partial", hex.EncodeToString(suffix[:]))
	out, err := os.OpenFile(partial, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return loader.File{}, "", err
	}
	identity, err := c.identifyInto(ctx, declared, canonical, found, &cappedWriter{w: out, room: reserved}, open)
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(partial)
		return loader.File{}, "", err
	}
	return identity, partial, nil
}

func (c *rawCache) identifyInto(ctx context.Context, declared, canonical loader.File, found bool, out io.Writer, open func(context.Context, loader.File) (io.ReadCloser, error)) (loader.File, error) {
	read := declared
	if found {
		read = canonical
	} else {
		read.ChunkBytes, read.Chunks = 0, nil
	}
	r, err := open(ctx, read)
	if err != nil {
		return loader.File{}, err
	}
	defer r.Close()
	id := newIdentifier(loader.DefaultChunkBytes)
	if found {
		id = newIdentifier(canonical.ChunkBytes)
	}
	if _, err := io.Copy(io.MultiWriter(out, id), r); err != nil {
		return loader.File{}, err
	}
	identity := id.file(declared.Name, declared.URL)
	if found {
		if err := sameAsDeclared(identity, canonical); err != nil {
			return loader.File{}, err
		}
	} else if err := sameAsDeclared(identity, declared); err != nil {
		return loader.File{}, err
	}
	return identity, nil
}

var errPastReserved = errors.New("longer than the room held for it")

type cappedWriter struct {
	w    io.Writer
	room int64
}

func (c *cappedWriter) Write(b []byte) (int, error) {
	if int64(len(b)) > c.room {
		return 0, errPastReserved
	}
	n, err := c.w.Write(b)
	c.room -= int64(n)
	return n, err
}

type identifier struct {
	chunk  int64
	whole  hash.Hash
	part   hash.Hash
	inPart int64
	size   int64
	chunks []string
}

func newIdentifier(chunk int64) *identifier {
	return &identifier{chunk: chunk, whole: sha256.New(), part: sha256.New()}
}

func (id *identifier) Write(b []byte) (int, error) {
	n := len(b)
	id.whole.Write(b)
	id.size += int64(n)
	for len(b) > 0 {
		take := min(int64(len(b)), id.chunk-id.inPart)
		id.part.Write(b[:take])
		id.inPart += take
		b = b[take:]
		if id.inPart == id.chunk {
			id.chunks = append(id.chunks, hex.EncodeToString(id.part.Sum(nil)))
			id.part.Reset()
			id.inPart = 0
		}
	}
	return n, nil
}

func (id *identifier) file(name, url string) loader.File {
	chunks := id.chunks
	if id.inPart > 0 {
		chunks = append(chunks, hex.EncodeToString(id.part.Sum(nil)))
	}
	if chunks == nil {
		chunks = []string{}
	}
	return loader.File{Name: name, URL: url, Size: id.size, SHA256: hex.EncodeToString(id.whole.Sum(nil)), ChunkBytes: id.chunk, Chunks: chunks}
}

func (c *rawCache) identityOf(ctx context.Context, url string) (loader.File, bool, error) {
	var f loader.File
	var found bool
	err := c.retryDaemon(ctx, func() error {
		var err error
		f, found, err = c.w.Store.RawIdentity(ctx, c.w.ID, url)
		return err
	})
	return f, found, err
}

func (c *rawCache) placed(ctx context.Context, identity loader.File) error {
	return c.retryDaemon(ctx, func() error { return c.w.Store.RawPlaced(ctx, c.w.ID, c.storeID, c.root, identity) })
}

func (c *rawCache) retryDaemon(ctx context.Context, call func() error) error {
	pause := time.Second
	deadline := time.Now().Add(time.Hour)
	for {
		err := call()
		if err == nil || errors.Is(err, store.ErrRawChanged) || errors.Is(err, store.ErrStreamReportRefused) || errors.Is(err, store.ErrRawEvicting) || time.Now().After(deadline) {
			return err
		}
		c.w.Logger.Warn("raw cache: the daemon did not answer", "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
		pause = min(pause*2, time.Minute)
	}
}

func (c *rawCache) reserve(ctx context.Context, size int64) (func(), bool) {
	for _, s := range c.w.servedStores() {
		if s.decl.ID == c.storeID && s.decl.Root == c.root {
			release, err := c.w.claimRoom(ctx, s, max(size, 0), c.floor())
			return release, err == nil
		}
	}
	_, free, err := diskUsage(c.root)
	if err != nil {
		return func() {}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if size > 0 && size > free-c.floor()-c.reserved {
		return func() {}, false
	}
	c.reserved += size
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.reserved -= size
	}, true
}

func (c *rawCache) count(v *rawView, identity loader.File, reading rawWantReading) {
	key, err := loader.CountKey(reading.Format, reading.Field, identity.Name)
	if err != nil {
		return
	}
	marker := identity.SHA256 + "|" + key
	c.mu.Lock()
	if c.counted[marker] {
		c.mu.Unlock()
		return
	}
	c.counted[marker] = true
	c.mu.Unlock()
	go func() {
		err := c.countChecked(v, identity, reading)
		if err != nil {
			c.w.Logger.Warn("raw file's records not counted", "url", identity.URL, "error", err)
			c.mu.Lock()
			delete(c.counted, marker)
			c.mu.Unlock()
		}
	}()
}

func (c *rawCache) countChecked(v *rawView, identity loader.File, reading rawWantReading) error {
	f, err := os.Open(filepath.Join(v.dir, identity.SHA256))
	if err != nil {
		return err
	}
	defer f.Close()
	id := newIdentifier(identity.ChunkBytes)
	var n int64
	if loader.RandomAccess(reading.Format) {
		if _, err := io.Copy(id, f); err != nil {
			return err
		}
		if got := id.file(identity.Name, identity.URL); got.SHA256 != identity.SHA256 || got.Size != identity.Size || !equalStrings(got.Chunks, identity.Chunks) {
			return fmt.Errorf("%w: the kept %s is not its identity: not counted", loader.ErrChanged, identity.URL)
		}
		if n, err = loader.CountRecordsAt(f, identity.Size, identity.Name, reading.Format, reading.Field); err != nil {
			return err
		}
	} else {
		if n, err = loader.CountRecords(io.TeeReader(f, id), identity.Name, reading.Format, reading.Field); err != nil {
			return err
		}
		if _, err := io.Copy(id, f); err != nil {
			return err
		}
		if got := id.file(identity.Name, identity.URL); got.SHA256 != identity.SHA256 || got.Size != identity.Size || !equalStrings(got.Chunks, identity.Chunks) {
			return fmt.Errorf("%w: the kept %s is not its identity: not counted", loader.ErrChanged, identity.URL)
		}
	}
	return c.retryDaemon(context.Background(), func() error {
		return c.w.Store.RawRecords(context.Background(), c.w.ID, store.RecordsCount{URL: identity.URL, SHA256: identity.SHA256, Format: reading.Format, Field: reading.Field, Records: n})
	})
}

func (c *rawCache) contentLength(ctx context.Context, f loader.File) int64 {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, f.URL, nil)
	if err != nil {
		return 0
	}
	resp, err := loader.HTTPClient.Do(req)
	if err != nil {
		return 0
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.ContentLength < 0 {
		return 0
	}
	return resp.ContentLength
}

var rawLinks sync.Mutex

func writeFileAtomic(path string, body []byte) error {
	tmp := path + ".new"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(body)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}

func removeRaw(root, sha string) error {
	if !sha256Name.MatchString(sha) {
		return fmt.Errorf("%w: raw file %q", errOutsideRoot, sha)
	}
	rawLinks.Lock()
	defer rawLinks.Unlock()
	if rawPins[filepath.Join(root, rawDirName, sha)] > 0 {
		return fmt.Errorf("%w: raw file %s is about to be handed to an attempt", errEvictInUse, sha)
	}
	if links, err := linkCount(filepath.Join(root, rawDirName, sha)); err == nil && links > 1 {
		return fmt.Errorf("%w: raw file %s is held by %d attempts", errEvictInUse, sha, links-1)
	}
	units, _ := filepath.Glob(filepath.Join(root, rawDirName, sha+".u*"))
	for _, u := range units {
		if links, err := linkCount(u); err == nil && links > 1 {
			return fmt.Errorf("%w: raw file %s's units are held by %d attempts", errEvictInUse, sha, links-1)
		}
	}
	for _, u := range units {
		if unitsName.MatchString(filepath.Base(u)) {
			if err := os.Remove(u); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	err := os.Remove(filepath.Join(root, rawDirName, sha))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (c *rawCache) sweepUnits() {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		m := unitsName.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		if _, err := os.Stat(filepath.Join(c.dir, m[1])); !errors.Is(err, os.ErrNotExist) {
			continue
		}
		path := filepath.Join(c.dir, e.Name())
		rawLinks.Lock()
		if links, err := linkCount(path); err == nil && links == 1 {
			_ = os.Remove(path)
		}
		rawLinks.Unlock()
	}
}
