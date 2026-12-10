package store

import (
	"context"
	"database/sql"
	"encoding/json"

	"kairo/internal/orchestration"
	"kairo/internal/store/data"
)

func loadStreamsTx(ctx context.Context, tx *sql.Tx, ids []string) (map[string][]orchestration.StreamDecl, error) {
	out := map[string][]orchestration.StreamDecl{}
	if len(ids) == 0 {
		return out, nil
	}
	err := eachRow(ctx, tx, `SELECT id,streams_json FROM execution_requests WHERE id=ANY($1::text[]) AND streams_json IS NOT NULL`, []any{ids}, func(rows *sql.Rows) error {
		var id, body string
		if err := rows.Scan(&id, &body); err != nil {
			return err
		}
		var decls []orchestration.StreamDecl
		if err := json.Unmarshal([]byte(body), &decls); err == nil && len(decls) != 0 {
			out[id] = decls
		}
		return nil
	})
	return out, err
}

func (m *planModel) loadRawRoom(ctx context.Context, tx *sql.Tx, waiting ...[]orchestration.StreamDecl) error {
	raws, err := data.LoadRawNeedsTx(ctx, tx, waiting...)
	if err != nil {
		return err
	}
	m.raws, m.evictable = raws, nil
	var stores []string
	for _, served := range m.workStores {
		for _, s := range served {
			if len(waiting) != 0 || raws.ToBring(s.id) > 0 {
				stores = append(stores, s.id)
			}
		}
	}
	if len(stores) == 0 {
		return nil
	}
	declared, err := data.DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	m.evictable, err = data.EvictableTx(ctx, tx, declared, stores)
	return err
}

func (m *planModel) rawShort(storeID string, extra int64) int64 {
	return max(0, m.raws.ToBring(storeID)+extra-m.evictable[storeID])
}
