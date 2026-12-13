package store

import (
	"context"
	"strings"
	"testing"

	"kairo/internal/store/data"
)

func TestTheInputsOfWorkBehindAClosedGateAreNotPinnedNorBroughtUntilItOpens(t *testing.T) {
	store := inputsFixture(t)
	ctx := context.Background()
	objectID := madeInputOnNode(t, store)
	var train, project string
	if err := store.db.QueryRow(`SELECT e.id,t.project_scope_id FROM execution_requests e JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id
		WHERE t.name='train' AND e.state='waiting'`).Scan(&train, &project); err != nil {
		t.Fatal(err)
	}
	if why, err := data.PinnedSourceTx(ctx, store.db, objectID); err != nil || !strings.Contains(why, "train") {
		t.Fatalf("pinned while its readers may start: %q %v", why, err)
	}
	if _, err := store.PauseScope(ctx, project, "test", "pause-chain"); err != nil {
		t.Fatal(err)
	}
	if why, err := data.PinnedSourceTx(ctx, store.db, objectID); err != nil || why != "" {
		t.Fatalf("pinned behind a closed gate: %q %v", why, err)
	}
	if _, err := store.testExec(`UPDATE execution_requests SET executor_selector_json=jsonb_set(executor_selector_json::jsonb,'{node}','"node2"')::text WHERE id=$1`, train); err != nil {
		t.Fatal(err)
	}
	if err := store.OrderInputFetches(ctx); err != nil {
		t.Fatal(err)
	}
	if fetches, err := store.FetchesToMake(ctx, "exec2"); err != nil || len(fetches) != 0 {
		t.Fatalf("brought for work behind a closed gate: %+v %v", fetches, err)
	}
	if _, err := store.ResumeScope(ctx, project, "test"); err != nil {
		t.Fatal(err)
	}
	if why, err := data.PinnedSourceTx(ctx, store.db, objectID); err != nil || !strings.Contains(why, "train") {
		t.Fatalf("not pinned once the gate opened: %q %v", why, err)
	}
	if err := store.OrderInputFetches(ctx); err != nil {
		t.Fatal(err)
	}
	if fetches, err := store.FetchesToMake(ctx, "exec2"); err != nil || len(fetches) != 1 || fetches[0].ObjectID != objectID {
		t.Fatalf("not brought once the gate opened: %+v %v", fetches, err)
	}
}
