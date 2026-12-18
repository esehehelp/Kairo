package store

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestTheMigrationKeepsTheOldestTaskOfANameAlreadyShared(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	projects := []string{"first", "second", "third"}
	for _, project := range projects {
		if _, err := store.ApplyProject(ctx, projectSpec(t, orchestrationManifestOf(project))); err != nil {
			t.Fatal(err)
		}
	}
	for _, statement := range []string{
		`DROP INDEX orchestration_tasks_name_unique`,
		`ALTER TABLE orchestration_tasks DROP COLUMN name_shared`,
		`UPDATE orchestration_tasks SET created_at='2026-01-03T00:00:00Z' WHERE name='prepare-first'`,
		`UPDATE orchestration_tasks SET created_at='2026-01-01T00:00:00Z' WHERE name='prepare-second'`,
		`UPDATE orchestration_tasks SET created_at='2026-01-02T00:00:00Z' WHERE name='prepare-third'`,
		`UPDATE orchestration_tasks SET name='prepare' WHERE name LIKE 'prepare-%'`,
		`DROP TABLE fabric_data_links`,
		`ALTER TABLE nodes DROP COLUMN build_at`,
		`ALTER TABLE nodes DROP COLUMN build`,
		`DROP TABLE project_removals`,
		`DROP INDEX orchestration_tasks_checkpoint_keep`,
		`DROP INDEX orchestration_tasks_state_idx`,
		`ALTER TABLE yield_terminations DROP COLUMN cause`,
		`DROP INDEX commands_fanned_from_idx`,
		`ALTER TABLE commands DROP COLUMN fanned_from`,
		`ALTER TABLE gang_placements DROP COLUMN stopped_reason`,
		`ALTER TABLE output_landings DROP COLUMN failed_nodes`,
		`ALTER TABLE output_landings DROP COLUMN bringing_at`,
		`ALTER TABLE store_observations DROP COLUMN packs_unrecorded`,
		`ALTER TABLE store_observations DROP COLUMN pack_unrecorded_bytes`,
		`ALTER TABLE audit_log DROP COLUMN harness`,
		`ALTER TABLE audit_log DROP COLUMN model`,
		`ALTER TABLE audit_log DROP COLUMN effort`,
		`ALTER TABLE object_copies DROP COLUMN abandon_ordered_at`,
		`ALTER TABLE data_objects DROP COLUMN pack_deletion_ordered_at`,
		`DROP TABLE landing_parts`,
		`ALTER TABLE executors DROP COLUMN snapshot_landings`,
		`ALTER TABLE machine_gpus DROP COLUMN leaving_at`,
		`DROP TABLE node_declarations`,
		`ALTER TABLE fabric_nodes DROP COLUMN egress`,
		`ALTER TABLE fabric_nodes DROP COLUMN egress_ready`,
		`ALTER TABLE fabric_nodes DROP COLUMN egress_problem`,
		`ALTER TABLE fabric_nodes DROP COLUMN egress_reported_at`,
		`ALTER TABLE fabric_service_addresses DROP CONSTRAINT fabric_service_addresses_kind_check`,
		`ALTER TABLE fabric_service_addresses ADD CONSTRAINT fabric_service_addresses_kind_check CHECK(kind IN ('host','attempt'))`,
		`DROP INDEX fabric_segments_network_name`,
		`ALTER TABLE fabric_segments DROP COLUMN hosts_only`,
		`ALTER TABLE fabric_segments DROP COLUMN name`,
		`ALTER TABLE fabric_segments DROP CONSTRAINT fabric_segments_purpose_check`,
		`ALTER TABLE fabric_segments ADD CONSTRAINT fabric_segments_purpose_check CHECK(purpose IN ('manual','gang','service'))`,
		`DROP TABLE secrets`,
		`ALTER TABLE fabric_nodes DROP COLUMN reflexive_json`,
		`DROP TABLE lan_flows`,
		`DROP TABLE service_flows`,
		`ALTER TABLE audit_log DROP COLUMN caller_json`,
		`ALTER TABLE api_tokens DROP COLUMN scopes`,
		`DROP TABLE audit_log`,
		`ALTER TABLE api_tokens DROP CONSTRAINT api_tokens_agent_for`,
		`ALTER TABLE api_tokens DROP COLUMN on_behalf_of`,
		`ALTER TABLE api_tokens DROP COLUMN kind`,
		`ALTER TABLE source_snapshots DROP COLUMN sent_at`,
		`ALTER TABLE source_snapshots DROP COLUMN pruned_at`,
		`DELETE FROM schema_version WHERE version>=100`,
	} {
		if _, err := store.testExec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	tx, err := store.beginWrite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := MigrateTx(ctx, tx); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var kept []string
	rows, err := store.db.Query(`SELECT p.external_key||'/'||t.name FROM orchestration_tasks t JOIN coordination_scopes p ON p.id=t.project_scope_id WHERE NOT t.name_shared ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		kept = append(kept, name)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"first/train-first", "second/prepare", "second/train-second", "third/train-third"}; !slices.Equal(kept, want) {
		t.Fatalf("tasks counted unique %v, want %v", kept, want)
	}
	fourth := strings.ReplaceAll(orchestrationManifest(), `name = "orchestrated"`, `name = "fourth"`)
	fourth = strings.ReplaceAll(fourth, `"train"`, `"train-fourth"`)
	if _, err := store.ApplyProject(ctx, projectSpec(t, fourth)); !errors.Is(err, ErrTaskNameTaken) || !strings.Contains(err.Error(), "prepare (in first, second, third)") {
		t.Fatalf("a fourth task of a name three projects share err=%v", err)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET name='train-first' WHERE name='train-third'`); err == nil || !strings.Contains(err.Error(), "orchestration_tasks_name_unique") {
		t.Fatalf("a task renamed to a name another project declares err=%v", err)
	}
}
