package data

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"sort"

	"kairo/internal/loader"
	"kairo/internal/orchestration"
)

type StreamPlan struct {
	Task     string       `json:"task"`
	Stream   string       `json:"stream"`
	Records  int64        `json:"records"`
	Readable *int64       `json:"readable,omitempty"`
	WeightBy string       `json:"weight_by,omitempty"`
	Stages   bool         `json:"stages,omitempty"`
	Sources  []SourcePlan `json:"sources"`
}

type SourcePlan struct {
	Source       string  `json:"source"`
	Weight       int     `json:"weight"`
	Share        float64 `json:"share"`
	Files        int     `json:"files"`
	Counted      int     `json:"counted"`
	EpochRecords int64   `json:"epoch_records,omitempty"`
	EpochLimit   int64   `json:"epoch_limit,omitempty"`
	Read         int64   `json:"read"`
	Epochs       float64 `json:"epochs,omitempty"`
}

func (s *Store) StreamPlans(ctx context.Context, m orchestration.Manifest) ([]StreamPlan, error) {
	var out []StreamPlan
	counts := map[string]int64{}
	for _, task := range m.Tasks {
		for _, d := range task.Execution.StreamDecls {
			if d.Records <= 0 {
				continue
			}
			plan := StreamPlan{Task: task.Name, Stream: d.Name, Records: d.Records, WeightBy: d.Stream.WeightBy, Stages: len(d.Stream.Stages) > 0}
			weights := make([]int, len(d.Stream.Sources))
			total := 0
			for i, src := range d.Stream.Sources {
				weights[i] = max(src.Weight, 1)
				total += weights[i]
			}
			for i, src := range d.Stream.Sources {
				sp := SourcePlan{Source: src.Raw, Weight: weights[i], Files: len(d.Files[src.Raw]), EpochLimit: sourceEpochLimit(d, i)}
				sp.Share = float64(sp.Weight) / float64(total)
				overflow := false
				for _, f := range d.Files[src.Raw] {
					n, ok, err := s.fileRecords(ctx, counts, f, src.Format, src.Field)
					if err != nil {
						return nil, err
					}
					if !ok {
						continue
					}
					sp.Counted++
					if n > math.MaxInt64-sp.EpochRecords {
						overflow = true
						continue
					}
					sp.EpochRecords += n
				}
				switch {
				case sp.Counted < sp.Files:
					sp.EpochRecords = 0
				case overflow:
					sp.EpochRecords = math.MaxInt64
				}
				plan.Sources = append(plan.Sources, sp)
			}
			readable, exact := readableRecords(weights, plan.Sources, d.Records)
			if exact && readable < d.Records {
				plan.Readable = &readable
			}
			for i := range plan.Sources {
				if plan.Sources[i].EpochRecords == math.MaxInt64 {
					plan.Sources[i].EpochRecords = 0
				}
			}
			reads, err := loader.MixCounts(weights, readable)
			for i := range plan.Sources {
				sp := &plan.Sources[i]
				if err == nil {
					sp.Read = reads[i]
				} else {
					sp.Read = int64(float64(readable) * sp.Share)
				}
				if sp.EpochRecords > 0 {
					sp.Epochs = float64(sp.Read) / float64(sp.EpochRecords)
				}
			}
			out = append(out, plan)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Task != out[j].Task {
			return out[i].Task < out[j].Task
		}
		return out[i].Stream < out[j].Stream
	})
	return out, nil
}

func sourceEpochLimit(d orchestration.StreamDecl, i int) int64 {
	end := d.Stream.Sources[i].Epochs
	if i == 0 && d.Stream.Epochs != nil && *d.Stream.Epochs > 0 && (end == 0 || *d.Stream.Epochs < end) {
		end = *d.Stream.Epochs
	}
	return end
}

func readableRecords(weights []int, sources []SourcePlan, wanted int64) (int64, bool) {
	if _, err := loader.MixCounts(weights, 0); err != nil {
		return wanted, false
	}
	readable, exact := wanted, true
	for i, sp := range sources {
		if sp.Files > 0 && sp.Counted < sp.Files {
			exact = false
			continue
		}
		if sp.EpochRecords > 0 && (sp.EpochLimit == 0 || sp.EpochRecords > math.MaxInt64/sp.EpochLimit) {
			continue
		}
		limit := sp.EpochRecords * sp.EpochLimit
		ended := func(n int64) bool {
			counts, err := loader.MixCounts(weights, n+1)
			return err != nil || counts[i] > limit
		}
		if readable == 0 || !ended(readable-1) {
			continue
		}
		lo, hi := int64(0), readable-1
		for lo < hi {
			mid := lo + (hi-lo)/2
			if ended(mid) {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
		readable = lo
	}
	return readable, exact
}

func (s *Store) fileRecords(ctx context.Context, counts map[string]int64, f orchestration.RawFile, format, field string) (int64, bool, error) {
	key, err := loader.CountKey(format, field, f.Name)
	if err != nil {
		return 0, false, err
	}
	memo := f.URL + "|" + key
	if n, ok := counts[memo]; ok {
		return n, n >= 0, nil
	}
	sha := f.SHA256
	identity := loader.File{PublishedSHA256: f.SHA256}
	if f.SizeKnown {
		size := f.Size
		identity.PublishedSize = &size
	}
	err = s.db.QueryRowContext(ctx, `SELECT size,sha256 FROM raw_identities WHERE url=$1`, f.URL).Scan(&identity.Size, &identity.SHA256)
	switch {
	case err == nil:
		if identity.AsPublished() != "" {
			counts[memo] = -1
			return -1, false, nil
		}
		sha = identity.SHA256
	case !errors.Is(err, sql.ErrNoRows):
		return 0, false, err
	}
	n := int64(-1)
	if sha != "" {
		err = s.db.QueryRowContext(ctx, `SELECT records FROM raw_records WHERE sha256=$1 AND framing=$2`, sha, key).Scan(&n)
		if errors.Is(err, sql.ErrNoRows) {
			n, err = -1, nil
		}
		if err != nil {
			return 0, false, err
		}
	}
	counts[memo] = n
	return n, n >= 0, nil
}
