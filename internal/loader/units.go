package loader

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/parquet-go/parquet-go"
	"golang.org/x/sync/errgroup"
)

const (
	FileOrder   = 1
	UnitOrder   = 2
	LatestOrder = UnitOrder
)

var parquetUnitBytes int64 = 1 << 20

const openUnitFiles = 64

const planWorkers = 4

const unitCountsFile = "units.jsonl"

type unitKind uint8

const (
	wholeFile unitKind = iota
	rowRange
	byteRange
	recordRange
)

type unit struct {
	file     int
	kind     unitKind
	from, to int64
}

type unitPlan struct {
	units []unit
	files []File
	rows  []int64

	mu      sync.Mutex
	counts  []int64
	known   int64
	unknown int
	paths   map[int]string
}

func (p *unitPlan) add(u unit, count int64) {
	p.units = append(p.units, u)
	p.counts = append(p.counts, count)
	if count < 0 {
		p.unknown++
	} else {
		p.known += count
	}
}

func (p *unitPlan) count(u int) (int64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.counts[u], p.counts[u] >= 0
}

func (p *unitPlan) setCount(u int, n int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.counts[u] < 0 {
		p.unknown--
		p.known += n
		p.counts[u] = n
	}
}

func (p *unitPlan) perEpoch() (int64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.known, p.unknown == 0
}

func (p *unitPlan) path(file int) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.paths[file]
}

func (p *unitPlan) setPath(file int, path string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.paths == nil {
		p.paths = map[int]string{}
	}
	p.paths[file] = path
}

type unitPlans struct {
	countsAt string
	buildDir string

	mu      sync.Mutex
	plans   map[int]*unitPlan
	counted map[string]int64
	builds  map[string]*unitsBuild
	madeDir string
}

type unitsBuild struct {
	done    chan struct{}
	file    File
	path    string
	records int64
	err     error
}

func (ps *unitPlans) get(source int) *unitPlan {
	if ps == nil {
		return nil
	}
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.plans[source]
}

func (ps *unitPlans) keep(source int, p *unitPlan) *unitPlan {
	if ps == nil {
		return p
	}
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if have := ps.plans[source]; have != nil {
		return have
	}
	if ps.plans == nil {
		ps.plans = map[int]*unitPlan{}
	}
	ps.plans[source] = p
	return p
}

type countedUnit struct {
	Unit    string `json:"unit"`
	Records int64  `json:"records"`
}

func (ps *unitPlans) countedLocked() map[string]int64 {
	if ps.counted != nil {
		return ps.counted
	}
	ps.counted = map[string]int64{}
	if ps.countsAt == "" {
		return ps.counted
	}
	f, err := os.Open(ps.countsAt)
	if err != nil {
		return ps.counted
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<16), 1<<20)
	for sc.Scan() {
		var c countedUnit
		if json.Unmarshal(sc.Bytes(), &c) == nil && c.Unit != "" && c.Records >= 0 {
			ps.counted[c.Unit] = c.Records
		}
	}
	return ps.counted
}

func (ps *unitPlans) countOf(key string) (int64, bool) {
	if ps == nil || key == "" {
		return 0, false
	}
	ps.mu.Lock()
	defer ps.mu.Unlock()
	n, ok := ps.countedLocked()[key]
	return n, ok
}

func (ps *unitPlans) keepCount(key string, n int64) {
	if ps == nil || key == "" {
		return
	}
	ps.mu.Lock()
	defer ps.mu.Unlock()
	counted := ps.countedLocked()
	if _, ok := counted[key]; ok {
		return
	}
	counted[key] = n
	if ps.countsAt == "" {
		return
	}
	body, err := json.Marshal(countedUnit{Unit: key, Records: n})
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(ps.countsAt), 0o755); err != nil {
		return
	}
	f, err := os.OpenFile(ps.countsAt, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return
	}
	_, _ = f.Write(append(body, '\n'))
	f.Close()
}

func (ps *unitPlans) dir() (string, error) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.buildDir != "" {
		return ps.buildDir, nil
	}
	if ps.madeDir == "" {
		d, err := os.MkdirTemp("", "kairo-units-")
		if err != nil {
			return "", err
		}
		ps.madeDir = d
	}
	return ps.madeDir, nil
}

func (ps *unitPlans) removeMade() {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.madeDir != "" {
		os.RemoveAll(ps.madeDir)
		ps.madeDir = ""
	}
}

func (ps *unitPlans) build(ctx context.Context, key string, run func() (File, string, int64, error)) (File, string, int64, error) {
	ps.mu.Lock()
	if ps.builds == nil {
		ps.builds = map[string]*unitsBuild{}
	}
	b, ok := ps.builds[key]
	if !ok || isDone(b.done) && b.err != nil {
		b = &unitsBuild{done: make(chan struct{})}
		ps.builds[key] = b
		go func() {
			b.file, b.path, b.records, b.err = run()
			close(b.done)
		}()
	}
	ps.mu.Unlock()
	select {
	case <-b.done:
		return b.file, b.path, b.records, b.err
	case <-ctx.Done():
		return File{}, "", 0, ctx.Err()
	}
}

func isDone(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func lineUnits(f format, name string) bool {
	return (f.framing == FramingText || f.framing == FramingJSONL) && f.compressionOf(name) == ""
}

func (s *sourceStream) kindOf(name string) unitKind {
	switch {
	case s.format.framing == FramingParquet:
		return rowRange
	case s.format.framing == FramingFile:
		return wholeFile
	case lineUnits(s.format, name):
		return byteRange
	}
	return recordRange
}

func (s *sourceStream) unitKey(f File, u unit) string {
	if !f.Identified() || u.kind != byteRange {
		return ""
	}
	key, err := RecordsKey(f.SHA256, s.spec.Format, s.spec.Field, f.Name)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%s|%d-%d", key, u.from, u.to)
}

func (s *sourceStream) planUnits(ctx context.Context) error {
	if s.plan != nil {
		return nil
	}
	if p := s.plans.get(s.index); p != nil {
		s.adopt(p)
		return nil
	}
	files := append([]File(nil), s.spec.Files...)
	rows := make([]int64, len(files))
	paths := make([]string, len(files))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(planWorkers)
	for i, f := range files {
		kind := s.kindOf(f.Name)
		if kind == wholeFile {
			continue
		}
		if f.Identified() && f.AsPublished() == "" {
			if kind == byteRange {
				continue
			}
			if n, ok := s.count(i); ok {
				rows[i] = n
				continue
			}
		}
		g.Go(func() error {
			var err error
			files[i], rows[i], paths[i], err = s.planFile(gctx, f, kind)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	p := &unitPlan{files: files, rows: rows}
	for i, f := range files {
		switch kind := s.kindOf(f.Name); kind {
		case rowRange, recordRange:
			parts := max(1, (f.Size+parquetUnitBytes-1)/parquetUnitBytes)
			per := max(1, (rows[i]+parts-1)/parts)
			for from := int64(0); from < rows[i]; from += per {
				to := min(from+per, rows[i])
				p.add(unit{file: i, kind: kind, from: from, to: to}, to-from)
			}
		case byteRange:
			for from := int64(0); from < f.Size; from += f.ChunkBytes {
				u := unit{file: i, kind: byteRange, from: from, to: min(from+f.ChunkBytes, f.Size)}
				n, ok := s.plans.countOf(s.unitKey(f, u))
				if !ok {
					n = -1
				}
				p.add(u, n)
			}
		default:
			p.add(unit{file: i, kind: wholeFile}, 1)
		}
		if paths[i] != "" {
			p.setPath(i, paths[i])
		}
	}
	s.adopt(s.plans.keep(s.index, p))
	return nil
}

func (s *sourceStream) planFile(ctx context.Context, f File, kind unitKind) (File, int64, string, error) {
	switch {
	case kind == recordRange:
		return s.unitsOf(ctx, f)
	case !f.Identified() && s.fetch.Resolve == nil && kind == byteRange:
		id, err := s.identifyByReading(ctx, f)
		return id, 0, "", err
	}
	at, err := s.fetch.openAt(ctx, f)
	if err != nil {
		return File{}, 0, "", fmt.Errorf("source %s: %w", s.spec.Name, err)
	}
	defer at.Close()
	resolved := at.f
	if kind != rowRange {
		return resolved, 0, "", nil
	}
	pf, err := parquet.OpenFile(at, at.Size())
	if err != nil {
		return File{}, 0, "", fmt.Errorf("source %s: %s: %w", s.spec.Name, f.Name, err)
	}
	return resolved, pf.NumRows(), "", nil
}

func (s *sourceStream) identifyByReading(ctx context.Context, f File) (File, error) {
	body, err := s.fetch.Open(ctx, f, 0)
	if err != nil {
		return File{}, fmt.Errorf("source %s: %w", s.spec.Name, err)
	}
	defer body.Close()
	if _, err := io.Copy(io.Discard, body); err != nil {
		return File{}, fmt.Errorf("source %s: %s: %w", s.spec.Name, f.Name, err)
	}
	if id, ok := identityOf(body); ok {
		return id, nil
	}
	return File{}, fmt.Errorf("source %s: %s read without its identity", s.spec.Name, f.Name)
}

func identityOf(body any) (File, bool) {
	if r, ok := body.(interface{ Identity() (File, bool) }); ok {
		return r.Identity()
	}
	return File{}, false
}

func (s *sourceStream) unitsOf(ctx context.Context, f File) (File, int64, string, error) {
	if s.fetch.Units != nil {
		resolved, path, n, err := s.fetch.Units(ctx, f, s.spec.Format, s.spec.Field)
		if err != nil {
			return File{}, 0, "", fmt.Errorf("source %s: %w", s.spec.Name, err)
		}
		if path != "" {
			return resolved, n, path, nil
		}
	}
	key := f.URL + "|" + f.Name + "|" + f.SHA256 + "|" + s.spec.Format + "|" + s.spec.Field
	resolved, path, n, err := s.plans.build(ctx, key, func() (File, string, int64, error) {
		return s.buildUnits(context.WithoutCancel(ctx), f)
	})
	if err != nil {
		return File{}, 0, "", fmt.Errorf("source %s: %s: %w", s.spec.Name, f.Name, err)
	}
	return resolved, n, path, nil
}

func (s *sourceStream) buildUnits(ctx context.Context, f File) (File, string, int64, error) {
	dir, err := s.plans.dir()
	if err != nil {
		return File{}, "", 0, err
	}
	sum := sha256.Sum256([]byte(f.URL + "|" + f.Name + "|" + s.spec.Format + "|" + s.spec.Field))
	path := filepath.Join(dir, hex.EncodeToString(sum[:16])+".units")
	if f.Identified() {
		name, err := UnitsFileName(f.SHA256, s.spec.Format, s.spec.Field, f.Name)
		if err != nil {
			return File{}, "", 0, err
		}
		path = filepath.Join(dir, name)
		if u, err := openUnitsFile(path); err == nil {
			u.Close()
			return f, path, u.records, nil
		}
	}
	if RandomAccess(s.format.framing) {
		at, err := s.fetch.openAt(ctx, f)
		if err != nil {
			return File{}, "", 0, err
		}
		defer at.Close()
		records, closeFn, err := newRecordReaderAt(at, at.Size(), f.Name, s.format)
		if err != nil {
			return File{}, "", 0, err
		}
		defer closeFn()
		n, err := writeUnitsAtomic(records, path)
		return at.f, path, n, err
	}
	body, err := s.fetch.Open(ctx, f, 0)
	if err != nil {
		return File{}, "", 0, err
	}
	defer body.Close()
	records, closeFn, err := newRecordReader(body, f.Name, s.format)
	if err != nil {
		return File{}, "", 0, err
	}
	defer closeFn()
	n, err := writeUnitsAtomic(records, path)
	if err != nil {
		return File{}, "", 0, err
	}
	if _, err := io.Copy(io.Discard, body); err != nil {
		return File{}, "", 0, err
	}
	resolved := f
	if id, ok := identityOf(body); ok {
		resolved = id
	}
	return resolved, path, n, nil
}

func (s *sourceStream) adopt(p *unitPlan) {
	s.plan = p
	for i, f := range p.files {
		was := s.spec.Files[i]
		if was.Identified() || !f.Identified() {
			continue
		}
		s.spec.Files[i] = f
		if s.identified != nil {
			s.identified(s.index, f)
		}
	}
	for i, f := range s.spec.Files {
		if kind := s.kindOf(f.Name); kind != rowRange && kind != recordRange {
			continue
		}
		if _, ok := s.count(i); ok || !f.Identified() || f.AsPublished() != "" {
			continue
		}
		s.spec.Records[s.recordsKey(f)] = p.rows[i]
		if s.learned != nil {
			s.learned(s.index, f, p.rows[i])
		}
	}
}

func (s *sourceStream) unitOrder(e int64) []int {
	return permutation(len(s.plan.units), seedOf(s.seed, "units", uint64(s.index), uint64(e)))
}

type openUnitFile struct {
	file  int
	at    *fileAt
	pq    *parquet.File
	units *unitsFile
}

func (o *openUnitFile) close() {
	if o.at != nil {
		o.at.Close()
	}
	if o.units != nil {
		o.units.Close()
	}
}

func (o *openUnitFile) drop() {
	if o.at != nil {
		o.at.drop()
	}
}

func (s *sourceStream) openForUnit(ctx context.Context, i int, kind unitKind) (*openUnitFile, error) {
	for k, o := range s.opened {
		if o.file == i {
			s.opened = append(append(s.opened[:k:k], s.opened[k+1:]...), o)
			return o, nil
		}
	}
	f := s.plan.files[i]
	o := &openUnitFile{file: i}
	if kind == recordRange {
		path := s.plan.path(i)
		if path == "" {
			var err error
			if _, _, path, err = s.unitsOf(ctx, f); err != nil {
				return nil, err
			}
			s.plan.setPath(i, path)
		}
		u, err := openUnitsFile(path)
		if err != nil {
			return nil, fmt.Errorf("source %s: %s: %w", s.spec.Name, f.Name, err)
		}
		if u.records != s.plan.rows[i] {
			u.Close()
			return nil, fmt.Errorf("source %s: %w: %s holds %d records, %d were counted", s.spec.Name, ErrChanged, f.Name, u.records, s.plan.rows[i])
		}
		o.units = u
	} else {
		at, err := s.fetch.openAt(ctx, f)
		if err != nil {
			return nil, fmt.Errorf("source %s: %w", s.spec.Name, err)
		}
		o.at = at
		if kind == rowRange {
			if o.pq, err = parquet.OpenFile(at, at.Size()); err != nil {
				at.Close()
				return nil, fmt.Errorf("source %s: %s: %w", s.spec.Name, f.Name, err)
			}
		}
	}
	if len(s.opened) == openUnitFiles {
		s.opened[0].close()
		s.opened = s.opened[1:]
	}
	s.opened = append(s.opened, o)
	return o, nil
}

func (s *sourceStream) closeOpened() {
	for _, o := range s.opened {
		o.close()
	}
	s.opened = nil
}

func (s *sourceStream) readUnit(ctx context.Context, u int, keep bool) ([][]byte, int64, error) {
	un := s.plan.units[u]
	name := s.plan.files[un.file].Name
	if un.kind == wholeFile {
		if err := s.openIndex(ctx, un.file); err != nil {
			return nil, 0, err
		}
		rec, err := s.reader.next()
		if err != nil {
			s.closeFile()
			return nil, 0, fmt.Errorf("source %s: %s: %w", s.spec.Name, name, err)
		}
		s.inFile = 1
		s.finishIndex(un.file)
		return [][]byte{rec}, 1, nil
	}
	o, err := s.openForUnit(ctx, un.file, un.kind)
	if err != nil {
		return nil, 0, err
	}
	defer o.drop()
	switch un.kind {
	case rowRange:
		p, err := newParquetReaderOf(o.pq, name, s.format.field)
		if err != nil {
			return nil, 0, fmt.Errorf("source %s: %w", s.spec.Name, err)
		}
		defer p.close()
		if err := p.seekRow(un.from); err != nil {
			return nil, 0, fmt.Errorf("source %s: %s row %d: %w", s.spec.Name, name, un.from+1, err)
		}
		recs := make([][]byte, 0, un.to-un.from)
		for row := un.from; row < un.to; row++ {
			rec, err := p.next()
			if errors.Is(err, io.EOF) {
				return nil, 0, fmt.Errorf("source %s: %s ends at row %d, before its row %d", s.spec.Name, name, row, un.to)
			}
			if err != nil {
				return nil, 0, fmt.Errorf("source %s: %w", s.spec.Name, err)
			}
			recs = append(recs, rec)
		}
		return recs, int64(len(recs)), nil
	case recordRange:
		recs, err := o.units.read(un.from, un.to)
		if err != nil {
			return nil, 0, fmt.Errorf("source %s: %s: %w", s.spec.Name, name, err)
		}
		return recs, int64(len(recs)), nil
	}
	recs, n, err := readLineUnit(o.at, o.at.Size(), name, s.format, un.from, un.to, keep)
	if err != nil {
		return nil, 0, fmt.Errorf("source %s: %w", s.spec.Name, err)
	}
	return recs, n, nil
}

func readLineUnit(r io.ReaderAt, size int64, name string, f format, from, to int64, keep bool) ([][]byte, int64, error) {
	b := bufio.NewReaderSize(io.NewSectionReader(r, from, size-from), 1<<20)
	pos := from
	if from > 0 {
		for {
			part, err := b.ReadSlice('\n')
			pos += int64(len(part))
			if err == nil {
				break
			}
			if errors.Is(err, bufio.ErrBufferFull) {
				continue
			}
			if err == io.EOF {
				return nil, 0, nil
			}
			return nil, 0, fmt.Errorf("%s: %w", name, err)
		}
	}
	var recs [][]byte
	var n int64
	var line []byte
	for pos <= to && pos < size {
		start := pos
		line = line[:0]
		for {
			part, err := b.ReadSlice('\n')
			line = append(line, part...)
			pos += int64(len(part))
			if len(line) > maxRecordBytes {
				return nil, 0, fmt.Errorf("%s: the line at byte %d: more than %d bytes", name, start, maxRecordBytes)
			}
			if errors.Is(err, bufio.ErrBufferFull) {
				continue
			}
			if err != nil && err != io.EOF {
				return nil, 0, fmt.Errorf("%s: %w", name, err)
			}
			break
		}
		if len(line) == 0 {
			break
		}
		n++
		if !keep {
			continue
		}
		out := bytes.TrimSuffix(line, []byte("\n"))
		out = bytes.TrimSuffix(out, []byte("\r"))
		rec := append([]byte(nil), out...)
		if f.framing == FramingJSONL && f.field != "" {
			value, err := jsonStringField(rec, f.field)
			if err != nil {
				return nil, 0, fmt.Errorf("%s: the line at byte %d: %w", name, start, err)
			}
			rec = value
		}
		recs = append(recs, rec)
	}
	return recs, n, nil
}

func (s *sourceStream) dropUnit() {
	s.held, s.heldNext, s.loaded = nil, 0, false
}

func (s *sourceStream) counted(u int, n int64) error {
	if c, ok := s.plan.count(u); ok && c != n {
		un := s.plan.units[u]
		return fmt.Errorf("source %s: %w: %s gave %d records where %d were counted", s.spec.Name, ErrChanged, s.plan.files[un.file].Name, n, c)
	}
	s.plan.setCount(u, n)
	un := s.plan.units[u]
	s.plans.keepCount(s.unitKey(s.plan.files[un.file], un), n)
	return nil
}

func (s *sourceStream) loadUnit(ctx context.Context, u int) error {
	recs, n, err := s.readUnit(ctx, u, true)
	if err != nil {
		return err
	}
	if err := s.counted(u, n); err != nil {
		return err
	}
	perm := permutation(len(recs), seedOf(s.seed, "unit", uint64(s.index), uint64(s.epoch), uint64(u)))
	held := make([][]byte, len(recs))
	for i, j := range perm {
		held[i] = recs[j]
	}
	s.held, s.heldNext, s.loaded = held, 0, true
	return nil
}

func (s *sourceStream) countUnit(ctx context.Context, u int) (int64, error) {
	_, n, err := s.readUnit(ctx, u, false)
	if err != nil {
		return 0, err
	}
	return n, s.counted(u, n)
}

func (s *sourceStream) noRecords() error {
	return fmt.Errorf("source %s has no records", s.spec.Name)
}

func (s *sourceStream) seekByUnit(ctx context.Context, n int64) error {
	s.closeFile()
	s.dropUnit()
	if err := s.planUnits(ctx); err != nil {
		return err
	}
	s.epoch, s.read, s.unitAt, s.epochHas = 0, 0, 0, false
	if per, known := s.plan.perEpoch(); known {
		if per == 0 {
			return s.noRecords()
		}
		s.epoch = n / per
		if s.endEpoch > 0 && s.epoch >= s.endEpoch {
			s.epoch = s.endEpoch - 1
		}
		s.read = s.epoch * per
	}
	s.units = s.unitOrder(s.epoch)
	for s.read < n {
		if s.unitAt == len(s.units) {
			if !s.epochHas {
				return s.noRecords()
			}
			if s.endEpoch > 0 && s.epoch+1 >= s.endEpoch {
				return fmt.Errorf("%w: source %s has %d records, not %d", errPastEnd, s.spec.Name, s.read, n)
			}
			s.epoch, s.units, s.unitAt, s.epochHas = s.epoch+1, s.unitOrder(s.epoch+1), 0, false
			continue
		}
		u := s.units[s.unitAt]
		c, ok := s.plan.count(u)
		if !ok {
			var err error
			if c, err = s.countUnit(ctx, u); err != nil {
				return err
			}
		}
		if c > 0 {
			s.epochHas = true
		}
		if s.read+c <= n {
			s.read += c
			s.unitAt++
			continue
		}
		if err := s.loadUnit(ctx, u); err != nil {
			return err
		}
		s.heldNext = int(n - s.read)
		s.read = n
	}
	return nil
}

func (s *sourceStream) nextByUnit(ctx context.Context) ([]byte, int64, error) {
	if err := s.planUnits(ctx); err != nil {
		return nil, 0, err
	}
	if s.units == nil {
		s.units = s.unitOrder(s.epoch)
	}
	for {
		switch {
		case s.loaded:
			if s.heldNext < len(s.held) {
				rec := s.held[s.heldNext]
				s.held[s.heldNext] = nil
				s.heldNext++
				s.read++
				s.epochHas = true
				return rec, s.epoch, nil
			}
			s.held, s.heldNext, s.loaded = nil, 0, false
			s.unitAt++
		case s.unitAt == len(s.units):
			if !s.epochHas {
				return nil, 0, s.noRecords()
			}
			if s.endEpoch > 0 && s.epoch+1 >= s.endEpoch {
				return nil, 0, errSourceEnded
			}
			s.epoch, s.units, s.unitAt, s.epochHas = s.epoch+1, s.unitOrder(s.epoch+1), 0, false
		default:
			if err := s.loadUnit(ctx, s.units[s.unitAt]); err != nil {
				return nil, 0, err
			}
		}
	}
}

func (s *sourceStream) unitFileName() string {
	if s.plan == nil || s.unitAt >= len(s.units) {
		return ""
	}
	return s.spec.Files[s.plan.units[s.units[s.unitAt]].file].Name
}
