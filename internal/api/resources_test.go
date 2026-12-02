package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"kairo/internal/store"
)

func TestResourceStatusLeavesOutRetiredDisksUnlessAsked(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	if err := d.store.UpsertNode(ctx, store.Node{ID: "n", Name: "n", OS: "windows", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := d.store.UpsertProvider(ctx, "n-fs", "n", "filesystem", nil); err != nil {
		t.Fatal(err)
	}
	report := func(filesystems ...string) {
		t.Helper()
		var resources []store.ResourceInstance
		var observations []store.Observation
		stamp := time.Now().UTC()
		total, free := int64(100<<30), int64(50<<30)
		for _, filesystem := range filesystems {
			id := "n-disk-" + filesystem
			resources = append(resources, store.ResourceInstance{ID: id, NodeID: "n", ProviderID: "n-fs", Kind: "disk", StableIdentity: filesystem, Binding: json.RawMessage(`{}`), AdminState: "enabled"})
			observations = append(observations, store.Observation{ResourceID: id, ObservedAt: stamp.Format(time.RFC3339Nano), ValidUntil: stamp.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free})
		}
		if err := d.store.ApplyObservationBatch(ctx, "n-fs", resources, observations, nil); err != nil {
			t.Fatal(err)
		}
	}
	report("D:", "E:")
	report("D:")
	status, payload := d.call(t, http.MethodGet, "/api/resources", d.admin, nil)
	if status != http.StatusOK || !bytes.Contains(payload, []byte(`"n-disk-D:"`)) || bytes.Contains(payload, []byte(`"n-disk-E:"`)) {
		t.Fatalf("resources: %d %s", status, payload)
	}
	status, payload = d.call(t, http.MethodGet, "/api/resources?retired=1", d.admin, nil)
	if status != http.StatusOK || !bytes.Contains(payload, []byte(`"n-disk-E:"`)) || !bytes.Contains(payload, []byte(`"retired"`)) {
		t.Fatalf("resources with retired: %d %s", status, payload)
	}
}
