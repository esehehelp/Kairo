package loader

import (
	"context"
	"errors"
	"fmt"
	"io"
)

type SourceSpec struct {
	Name    string           `json:"name"`
	Weight  int              `json:"weight"`
	Format  string           `json:"format"`
	Field   string           `json:"field,omitempty"`
	Files   []File           `json:"files"`
	Records map[string]int64 `json:"records,omitempty"`
	Epochs  int64            `json:"epochs,omitempty"`
}

type recordFrom struct {
	source int
	epoch  int64
}

type sourceStream struct {
	spec       SourceSpec
	index      int
	format     format
	fetch      *Fetcher
	shuffle    bool
	seed       uint64
	learned    func(source int, f File, records int64)
	identified func(source int, f File)

	endEpoch int64

	epoch   int64
	order   []int
	file    int
	reader  recordReader
	closeFn func()
	body    io.Closer
	inFile  int64
	read    int64

	byUnits  bool
	plans    *unitPlans
	plan     *unitPlan
	units    []int
	unitAt   int
	loaded   bool
	held     [][]byte
	heldNext int
	epochHas bool
	opened   []*openUnitFile
}

func newSourceStream(spec SourceSpec, index int, fetch *Fetcher, shuffle bool, seed uint64, learned func(int, File, int64), identified func(int, File)) (*sourceStream, error) {
	f, err := parseFormat(spec.Format, spec.Field)
	if err != nil {
		return nil, fmt.Errorf("source %s: %w", spec.Name, err)
	}
	if len(spec.Files) == 0 {
		return nil, fmt.Errorf("source %s has no files", spec.Name)
	}
	for _, file := range spec.Files {
		if !file.Identified() {
			continue
		}
		if err := file.check(); err != nil {
			return nil, fmt.Errorf("source %s: %w", spec.Name, err)
		}
	}
	spec.Files = append([]File(nil), spec.Files...)
	records := make(map[string]int64, len(spec.Records))
	for k, v := range spec.Records {
		records[k] = v
	}
	spec.Records = records
	return &sourceStream{spec: spec, index: index, format: f, fetch: fetch, shuffle: shuffle, seed: seed, learned: learned, identified: identified}, nil
}

func (s *sourceStream) orderOf(e int64) []int {
	if s.shuffle {
		return permutation(len(s.spec.Files), seedOf(s.seed, "files", uint64(s.index), uint64(e)))
	}
	order := make([]int, len(s.spec.Files))
	for i := range order {
		order[i] = i
	}
	return order
}

var errPastEnd = errors.New("past the stream's end")

func (s *sourceStream) count(i int) (int64, bool) {
	f := s.spec.Files[i]
	if !f.Identified() || f.AsPublished() != "" {
		return 0, false
	}
	n, ok := s.spec.Records[s.recordsKey(f)]
	return n, ok
}

func (s *sourceStream) recordsKey(f File) string {
	key, _ := RecordsKey(f.SHA256, s.spec.Format, s.spec.Field, f.Name)
	return key
}

func (s *sourceStream) closeFile() {
	if s.closeFn != nil {
		s.closeFn()
		s.closeFn = nil
	}
	if s.body != nil {
		s.body.Close()
		s.body = nil
	}
	s.reader = nil
}

func (s *sourceStream) Close() {
	s.closeFile()
	s.closeOpened()
}

func (s *sourceStream) openFile(ctx context.Context) error {
	return s.openIndex(ctx, s.order[s.file])
}

func (s *sourceStream) openIndex(ctx context.Context, i int) error {
	f := s.spec.Files[i]
	if RandomAccess(s.format.framing) {
		at, err := s.fetch.openAt(ctx, f)
		if err != nil {
			return fmt.Errorf("source %s: %w", s.spec.Name, err)
		}
		reader, closeFn, err := newRecordReaderAt(at, at.Size(), f.Name, s.format)
		if err != nil {
			at.Close()
			return fmt.Errorf("source %s: %w", s.spec.Name, err)
		}
		s.reader, s.closeFn, s.body, s.inFile = reader, closeFn, at, 0
		return nil
	}
	body, err := s.fetch.Open(ctx, f, 0)
	if err != nil {
		return fmt.Errorf("source %s: %w", s.spec.Name, err)
	}
	reader, closeFn, err := newRecordReader(body, f.Name, s.format)
	if err != nil {
		body.Close()
		return fmt.Errorf("source %s: %w", s.spec.Name, err)
	}
	s.reader, s.closeFn, s.body, s.inFile = reader, closeFn, body, 0
	return nil
}

func (s *sourceStream) seek(ctx context.Context, n int64) error {
	if s.byUnits {
		return s.seekByUnit(ctx, n)
	}
	s.closeFile()
	s.epoch, s.file, s.read = 0, 0, 0
	known, perEpoch := true, int64(0)
	for i := range s.spec.Files {
		c, ok := s.count(i)
		known, perEpoch = known && ok, perEpoch+c
	}
	if known && perEpoch == 0 {
		return fmt.Errorf("source %s has no records", s.spec.Name)
	}
	if known {
		s.epoch = n / perEpoch
		if s.endEpoch > 0 && s.epoch >= s.endEpoch {
			s.epoch = s.endEpoch - 1
		}
		s.read = s.epoch * perEpoch
	}
	s.order = s.orderOf(s.epoch)
	emptyEpoch := true
	for s.read < n {
		if s.file == len(s.order) {
			if emptyEpoch {
				return fmt.Errorf("source %s has no records", s.spec.Name)
			}
			if s.endEpoch > 0 && s.epoch+1 >= s.endEpoch {
				return fmt.Errorf("%w: source %s has %d records, not %d", errPastEnd, s.spec.Name, s.read, n)
			}
			s.epoch, s.file, s.order, emptyEpoch = s.epoch+1, 0, s.orderOf(s.epoch+1), true
			continue
		}
		if c, ok := s.count(s.order[s.file]); ok && s.read+c <= n {
			s.read += c
			s.file++
			emptyEpoch = emptyEpoch && c == 0
			continue
		}
		if s.reader == nil {
			if err := s.openFile(ctx); err != nil {
				return err
			}
		}
		_, err := s.reader.next()
		if errors.Is(err, io.EOF) {
			s.endFile()
			continue
		}
		if err != nil {
			return fmt.Errorf("source %s: %w", s.spec.Name, err)
		}
		s.inFile++
		s.read++
		emptyEpoch = false
	}
	return nil
}

var errSourceEnded = errors.New("source ended")

func (s *sourceStream) endFile() {
	s.finishIndex(s.order[s.file])
	s.file++
}

func (s *sourceStream) finishIndex(i int) {
	if r, ok := s.body.(interface{ Identity() (File, bool) }); ok {
		if f, done := r.Identity(); done {
			was := s.spec.Files[i]
			s.spec.Files[i] = f
			if s.identified != nil && !was.Identified() {
				s.identified(s.index, f)
			}
		}
	}
	f := s.spec.Files[i]
	if _, ok := s.count(i); !ok && s.learned != nil {
		s.learned(s.index, f, s.inFile)
	}
	if s.spec.Records == nil {
		s.spec.Records = map[string]int64{}
	}
	s.spec.Records[s.recordsKey(f)] = s.inFile
	s.closeFile()
}

func (s *sourceStream) next(ctx context.Context) ([]byte, int64, error) {
	if s.byUnits {
		return s.nextByUnit(ctx)
	}
	if s.order == nil {
		s.order = s.orderOf(s.epoch)
	}
	emptyEpoch := s.file == 0 && s.inFile == 0
	for {
		if s.file == len(s.order) {
			if emptyEpoch {
				return nil, 0, fmt.Errorf("source %s has no records", s.spec.Name)
			}
			if s.endEpoch > 0 && s.epoch+1 >= s.endEpoch {
				return nil, 0, errSourceEnded
			}
			s.epoch, s.file, s.order, emptyEpoch = s.epoch+1, 0, s.orderOf(s.epoch+1), true
			continue
		}
		if s.reader == nil {
			if err := s.openFile(ctx); err != nil {
				return nil, 0, err
			}
		}
		rec, err := s.reader.next()
		if errors.Is(err, io.EOF) {
			s.endFile()
			continue
		}
		if err != nil {
			return nil, 0, fmt.Errorf("source %s: %w", s.spec.Name, err)
		}
		s.inFile++
		s.read++
		return rec, s.epoch, nil
	}
}
