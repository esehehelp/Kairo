package hardware

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"kairo/internal/store/dbtx"
	"strings"
)

const (
	AlertDiskHealth = "disk_health"
	wornPercent     = 90
)

type diskReport struct {
	Disk            string `json:"disk"`
	Model           string `json:"model"`
	CriticalWarning *int64 `json:"critical_warning"`
	MediaErrors     *int64 `json:"media_errors"`
	PercentageUsed  *int64 `json:"percentage_used"`
	AvailableSpare  *int64 `json:"available_spare"`
	SpareThreshold  *int64 `json:"spare_threshold"`
	SmartFailed     bool   `json:"smart_failed"`
	Reallocated     *int64 `json:"reallocated_sectors"`
	Pending         *int64 `json:"pending_sectors"`
	Uncorrectable   *int64 `json:"uncorrectable_sectors"`
	IOErrorsDay     int64  `json:"io_errors_day"`
	StallsDay       int64  `json:"stalls_day"`
	LastProblem     string `json:"last_problem"`
	Watched         bool   `json:"watched"`
}

func (d diskReport) judged() bool {
	return d.Watched || d.SmartFailed || d.CriticalWarning != nil || d.MediaErrors != nil || d.PercentageUsed != nil || d.Reallocated != nil || d.Pending != nil || d.Uncorrectable != nil
}

type diskBaseline struct {
	mediaErrors, reallocated, uncorrectable sql.NullInt64
}

func grown(now *int64, first sql.NullInt64) bool {
	return now != nil && first.Valid && *now > first.Int64
}

func (d diskReport) problems(base diskBaseline) []string {
	var out []string
	if d.SmartFailed {
		out = append(out, "its SMART overall health check fails")
	}
	if d.CriticalWarning != nil && *d.CriticalWarning != 0 {
		out = append(out, fmt.Sprintf("critical warning 0x%02x", *d.CriticalWarning))
	}
	if d.PercentageUsed != nil && *d.PercentageUsed >= wornPercent {
		out = append(out, fmt.Sprintf("%d%% of its rated endurance used", *d.PercentageUsed))
	}
	if d.AvailableSpare != nil && d.SpareThreshold != nil && *d.AvailableSpare < *d.SpareThreshold {
		out = append(out, fmt.Sprintf("spare %d%% under its threshold %d%%", *d.AvailableSpare, *d.SpareThreshold))
	}
	if d.Pending != nil && *d.Pending > 0 {
		out = append(out, fmt.Sprintf("%d sectors waiting to be reallocated", *d.Pending))
	}
	if grown(d.MediaErrors, base.mediaErrors) {
		out = append(out, fmt.Sprintf("%d media errors (%d when Kairo first saw it)", *d.MediaErrors, base.mediaErrors.Int64))
	}
	if grown(d.Reallocated, base.reallocated) {
		out = append(out, fmt.Sprintf("%d reallocated sectors (%d when Kairo first saw it)", *d.Reallocated, base.reallocated.Int64))
	}
	if grown(d.Uncorrectable, base.uncorrectable) {
		out = append(out, fmt.Sprintf("%d uncorrectable sectors (%d when Kairo first saw it)", *d.Uncorrectable, base.uncorrectable.Int64))
	}
	if d.IOErrorsDay > 0 {
		out = append(out, fmt.Sprintf("%d I/O errors in the last day", d.IOErrorsDay))
	}
	if d.StallsDay > 0 {
		out = append(out, fmt.Sprintf("%d I/Os took more than 30 s in the last day", d.StallsDay))
	}
	if len(out) != 0 && d.LastProblem != "" && (d.IOErrorsDay > 0 || d.StallsDay > 0) {
		out = append(out, "last: "+d.LastProblem)
	}
	return out
}

func DiskHealthTx(ctx context.Context, tx *sql.Tx, o Observation) error {
	if len(o.Evidence) == 0 {
		return nil
	}
	var evidence struct {
		Disks []diskReport `json:"disks"`
	}
	if json.Unmarshal(o.Evidence, &evidence) != nil || len(evidence.Disks) == 0 {
		return nil
	}
	var kind, nodeID string
	err := tx.QueryRowContext(ctx, `SELECT kind,node_id FROM resource_instances WHERE id=$1`, o.ResourceID).Scan(&kind, &nodeID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && kind != "disk" {
		return nil
	}
	if err != nil {
		return err
	}
	for _, d := range evidence.Disks {
		if d.Disk == "" || !d.judged() {
			continue
		}
		var base diskBaseline
		err := tx.QueryRowContext(ctx, `SELECT media_errors,reallocated,uncorrectable FROM disk_health WHERE node_id=$1 AND disk=$2`, nodeID, d.Disk).
			Scan(&base.mediaErrors, &base.reallocated, &base.uncorrectable)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if _, err = tx.ExecContext(ctx, `INSERT INTO disk_health(node_id,disk,model,media_errors,reallocated,uncorrectable,first_seen) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
				nodeID, d.Disk, d.Model, d.MediaErrors, d.Reallocated, d.Uncorrectable, o.ObservedAt); err != nil {
				return err
			}
			base = diskBaseline{nullInt(d.MediaErrors), nullInt(d.Reallocated), nullInt(d.Uncorrectable)}
		case err != nil:
			return err
		case !base.mediaErrors.Valid && d.MediaErrors != nil || !base.reallocated.Valid && d.Reallocated != nil || !base.uncorrectable.Valid && d.Uncorrectable != nil:
			if _, err = tx.ExecContext(ctx, `UPDATE disk_health SET media_errors=COALESCE(media_errors,$3),reallocated=COALESCE(reallocated,$4),uncorrectable=COALESCE(uncorrectable,$5) WHERE node_id=$1 AND disk=$2`,
				nodeID, d.Disk, d.MediaErrors, d.Reallocated, d.Uncorrectable); err != nil {
				return err
			}
		}
		problems := d.problems(base)
		var current string
		err = tx.QueryRowContext(ctx, `SELECT detail_json FROM node_alerts WHERE node_id=$1 AND kind=$2 AND subject=$3`, nodeID, AlertDiskHealth, d.Disk).Scan(&current)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		existed := err == nil
		if len(problems) == 0 {
			if existed {
				if _, err = tx.ExecContext(ctx, `DELETE FROM node_alerts WHERE node_id=$1 AND kind=$2 AND subject=$3`, nodeID, AlertDiskHealth, d.Disk); err != nil {
					return err
				}
				if err = dbtx.AppendEvent(ctx, tx, "disk_health_cleared", nil, "resource", o.ResourceID, nil, map[string]any{"node_id": nodeID, "disk": d.Disk, "model": d.Model}); err != nil {
					return err
				}
			}
			continue
		}
		name := d.Disk
		if d.Model != "" {
			name += " (" + d.Model + ")"
		}
		detail, _ := json.Marshal(map[string]string{"message": name + ": " + strings.Join(problems, "; ")})
		if existed && current == string(detail) {
			continue
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO node_alerts(node_id,kind,subject,detail_json,since) VALUES($1,$2,$3,$4,$5)
			ON CONFLICT(node_id,kind,subject) DO UPDATE SET detail_json=excluded.detail_json`, nodeID, AlertDiskHealth, d.Disk, string(detail), o.ObservedAt); err != nil {
			return err
		}
		if !existed {
			if err = dbtx.AppendEvent(ctx, tx, "disk_health_problem", nil, "resource", o.ResourceID, nil, map[string]any{"node_id": nodeID, "disk": d.Disk, "model": d.Model, "problems": problems}); err != nil {
				return err
			}
		}
	}
	return nil
}

func nullInt(v *int64) sql.NullInt64 {
	if v == nil {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: *v, Valid: true}
}
