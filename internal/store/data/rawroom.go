package data

import (
	"context"
	"database/sql"
	"encoding/json"

	"kairo/internal/orchestration"
	"kairo/internal/store/dbtx"
)

type rawNeed struct {
	url, sha256 string
	size        int64
}

type RawNeeds struct {
	held   map[string]map[string]bool
	leased map[string][]rawNeed
	ids    map[string]rawNeed
}

func streamNeeds(decls []orchestration.StreamDecl) []rawNeed {
	var out []rawNeed
	seen := map[string]bool{}
	for _, d := range decls {
		for _, src := range d.Stream.Sources {
			for _, f := range d.Files[src.Raw] {
				if f.URL == "" || seen[f.URL] {
					continue
				}
				seen[f.URL] = true
				out = append(out, rawNeed{url: f.URL, sha256: f.SHA256, size: f.Size})
			}
		}
	}
	return out
}

func LoadRawNeedsTx(ctx context.Context, q dbtx.Queryer, waiting ...[]orchestration.StreamDecl) (*RawNeeds, error) {
	n := &RawNeeds{held: map[string]map[string]bool{}, leased: map[string][]rawNeed{}, ids: map[string]rawNeed{}}
	seen := map[[2]string]bool{}
	var unknown []string
	note := func(needs []rawNeed) {
		for _, f := range needs {
			if f.sha256 == "" || f.size <= 0 {
				unknown = append(unknown, f.url)
			}
		}
	}
	err := dbtx.EachRow(ctx, q, `SELECT l.store_id,e.streams_json FROM leases l JOIN execution_requests e ON e.id=l.execution_id
		WHERE l.state IN('reserved','prepared','active') AND l.store_id IS NOT NULL AND l.store_id<>'' AND e.state<>'terminal' AND e.streams_json IS NOT NULL ORDER BY l.id`, nil, func(rows *sql.Rows) error {
		var storeID, body string
		if err := rows.Scan(&storeID, &body); err != nil {
			return err
		}
		var decls []orchestration.StreamDecl
		if err := json.Unmarshal([]byte(body), &decls); err != nil {
			return nil
		}
		for _, f := range streamNeeds(decls) {
			if seen[[2]string{storeID, f.url}] {
				continue
			}
			seen[[2]string{storeID, f.url}] = true
			n.leased[storeID] = append(n.leased[storeID], f)
		}
		note(n.leased[storeID])
		return nil
	})
	if err != nil {
		return nil, err
	}
	some := len(n.leased) != 0
	for _, decls := range waiting {
		needs := streamNeeds(decls)
		some = some || len(needs) != 0
		note(needs)
	}
	if !some {
		return n, nil
	}
	if len(unknown) != 0 {
		err = dbtx.EachRow(ctx, q, `SELECT url,sha256,size FROM raw_identities WHERE url=ANY($1::text[])`, []any{unknown}, func(rows *sql.Rows) error {
			var f rawNeed
			if err := rows.Scan(&f.url, &f.sha256, &f.size); err != nil {
				return err
			}
			n.ids[f.url] = f
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	err = dbtx.EachRow(ctx, q, `SELECT store_id,sha256 FROM raw_placements WHERE state='ready'`, nil, func(rows *sql.Rows) error {
		var storeID, sha string
		if err := rows.Scan(&storeID, &sha); err != nil {
			return err
		}
		if n.held[storeID] == nil {
			n.held[storeID] = map[string]bool{}
		}
		n.held[storeID][sha] = true
		return nil
	})
	return n, err
}

func (n *RawNeeds) toBring(storeID string, f rawNeed) int64 {
	id := n.ids[f.url]
	if f.sha256 == "" {
		f.sha256 = id.sha256
	}
	if f.size <= 0 {
		f.size = id.size
	}
	if f.sha256 != "" && n.held[storeID][f.sha256] {
		return 0
	}
	return max(f.size, 0)
}

func (n *RawNeeds) ToBring(storeID string) int64 {
	if n == nil {
		return 0
	}
	var total int64
	for _, f := range n.leased[storeID] {
		total += n.toBring(storeID, f)
	}
	return total
}

func (n *RawNeeds) Missing(storeID string, decls []orchestration.StreamDecl) int64 {
	if n == nil || len(decls) == 0 {
		return 0
	}
	counted := map[string]bool{}
	for _, f := range n.leased[storeID] {
		counted[f.url] = true
	}
	var total int64
	for _, f := range streamNeeds(decls) {
		if !counted[f.url] {
			total += n.toBring(storeID, f)
		}
	}
	return total
}
