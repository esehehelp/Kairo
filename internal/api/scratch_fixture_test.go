package api

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
	"kairo/internal/store/data"
)

func scratchStore(node string) machine.Store {
	return machine.Store{ID: node + "-scratch", Class: machine.StoreVolatile, Node: node, Root: "/scratch-" + node + "/kairo", Filesystem: "/scratch-" + node}
}

func declareScratch(t *testing.T, st *store.Store, node, executorID string) {
	t.Helper()
	scratchDisk(t, st, node)
	if _, err := st.ApplyMachines(context.Background(), machine.Spec{Nodes: []machine.Node{{ID: node}}, Stores: []machine.Store{scratchStore(node)}}, false); err != nil {
		t.Fatal(err)
	}
	reportScratch(t, st, node, executorID)
}

func scratchDisk(t *testing.T, st *store.Store, node string) {
	t.Helper()
	ctx := context.Background()
	s := scratchStore(node)
	if err := st.UpsertProvider(ctx, node+"-fs", node, "filesystem", nil); err != nil {
		t.Fatal(err)
	}
	disk := store.ResourceInstance{ID: node + "-disk-" + s.Filesystem, NodeID: node, ProviderID: node + "-fs", Kind: "disk", StableIdentity: s.Filesystem, Binding: json.RawMessage(`{}`), AdminState: "enabled"}
	total, free := int64(1000<<30), int64(500<<30)
	at := time.Now().UTC()
	observation := store.Observation{ResourceID: disk.ID, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Hour).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}
	if err := st.ApplyObservationBatch(ctx, node+"-fs", []store.ResourceInstance{disk}, []store.Observation{observation}, nil); err != nil {
		t.Fatal(err)
	}
}

func reportScratch(t *testing.T, st *store.Store, node, executorID string) {
	t.Helper()
	s := scratchStore(node)
	total, free := int64(1000<<30), int64(500<<30)
	if err := st.RecordStoreObservation(context.Background(), data.StoreObservation{StoreID: s.ID, ExecutorID: executorID, Root: s.Root, Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
}
