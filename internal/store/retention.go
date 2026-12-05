package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"kairo/internal/store/dbtx"
	"time"
)

var ObservationRetention = time.Hour

const pruneBatch = dbtx.PruneBatch

func (s *Store) PruneObservations(ctx context.Context, olderThan time.Duration) (int, error) {
	cutoff := time.Now().UTC().Add(-olderThan).Format(time.RFC3339Nano)
	removed := 0
	var after int64
	for {
		var gone, old int
		var last sql.NullInt64
		var recent bool
		tx, err := s.beginUnlockedWrite(ctx)
		if err != nil {
			return removed, err
		}
		err = tx.QueryRowContext(ctx, `WITH batch AS (SELECT id,resource_id,observed_at FROM resource_observations WHERE id>$1 ORDER BY id LIMIT $2),
			gone AS (DELETE FROM resource_observations o USING batch b WHERE o.id=b.id AND (b.observed_at)::timestamptz<($3)::timestamptz
				AND b.id<(SELECT MAX(x.id) FROM resource_observations x WHERE x.resource_id=b.resource_id) RETURNING o.id)
			SELECT (SELECT COUNT(*) FROM gone),(SELECT COUNT(*) FROM batch WHERE (observed_at)::timestamptz<($3)::timestamptz),(SELECT MAX(id) FROM batch),
				COALESCE((SELECT MIN((observed_at)::timestamptz) FROM batch)>($3)::timestamptz+interval '10 minutes',TRUE)`,
			after, pruneBatch, cutoff).Scan(&gone, &old, &last, &recent)
		if err == nil {
			err = tx.Commit()
		}
		tx.Rollback()
		if err != nil {
			return removed, err
		}
		removed += gone
		if old == 0 && recent || !last.Valid {
			return removed, nil
		}
		after = last.Int64
		select {
		case <-ctx.Done():
			return removed, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

var DeviceSampleRetention = 72 * time.Hour

func (s *Store) PruneDeviceSamples(ctx context.Context, olderThan time.Duration) (int, error) {
	cutoff := sampleStamp(time.Now().Add(-olderThan))
	type bound struct{ device, before string }
	var bounds []bound
	err := eachRow(ctx, s.db, `SELECT device,MAX(observed_at) FROM device_samples GROUP BY device`, nil, func(rows *sql.Rows) error {
		var b bound
		if err := rows.Scan(&b.device, &b.before); err != nil {
			return err
		}
		b.before = min(b.before, cutoff)
		bounds = append(bounds, b)
		return nil
	})
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, b := range bounds {
		for {
			result, err := s.execUnlocked(ctx, `DELETE FROM device_samples WHERE id IN (SELECT id FROM device_samples WHERE device=$1 AND observed_at<$2 LIMIT $3)`, b.device, b.before, pruneBatch)
			if err != nil {
				return removed, err
			}
			n, err := result.RowsAffected()
			if err != nil {
				return removed, err
			}
			removed += int(n)
			if n < pruneBatch {
				break
			}
			select {
			case <-ctx.Done():
				return removed, ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	return removed, nil
}

func (s *Store) Compact(ctx context.Context) (int, error) {
	removed, err := s.PruneObservations(ctx, ObservationRetention)
	if err != nil {
		return removed, err
	}
	samples, err := s.PruneDeviceSamples(ctx, DeviceSampleRetention)
	removed += samples
	if err != nil {
		return removed, err
	}
	history, err := s.PruneHistory(ctx, HistoryRetention)
	removed += history
	if err != nil {
		return removed, err
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return removed, err
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, `SET statement_timeout=0`); err != nil {
		return removed, err
	}
	_, err = conn.ExecContext(ctx, `VACUUM (ANALYZE) resource_observations, device_samples, resource_history, device_history`)
	if _, resetErr := conn.ExecContext(context.Background(), `RESET statement_timeout`); resetErr != nil {
		conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	return removed, err
}
