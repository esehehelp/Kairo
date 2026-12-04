package data

import (
	"context"
	"database/sql"
	"errors"
	"sort"

	"kairo/internal/loader"
	"kairo/internal/orchestration"
)

type StreamPlan struct {
	Task     string       `json:"task"`
	Stream   string       `json:"stream"`
	Records  int64        `json:"records"`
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
			weights := 0
			for _, src := range d.Stream.Sources {
				weights += max(src.Weight, 1)
			}
			for _, src := range d.Stream.Sources {
				sp := SourcePlan{Source: src.Raw, Weight: max(src.Weight, 1), Files: len(d.Files[src.Raw])}
				sp.Share = float64(sp.Weight) / float64(weights)
				sp.Read = int64(float64(d.Records) * sp.Share)
				for _, f := range d.Files[src.Raw] {
					n, ok, err := s.fileRecords(ctx, counts, f, src.Format, src.Field)
					if err != nil {
						return nil, err
					}
					if ok {
						sp.Counted++
						sp.EpochRecords += n
					}
				}
				if sp.Files == 0 || sp.Counted < sp.Files {
					sp.EpochRecords = 0
				}
				if sp.EpochRecords > 0 {
					sp.Epochs = float64(sp.Read) / float64(sp.EpochRecords)
				}
				plan.Sources = append(plan.Sources, sp)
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
	var known string
	err = s.db.QueryRowContext(ctx, `SELECT sha256 FROM raw_identities WHERE url=$1`, f.URL).Scan(&known)
	switch {
	case err == nil:
		sha = known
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
