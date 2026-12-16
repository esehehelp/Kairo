package api

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"kairo/internal/agentops"
	"kairo/internal/store"
)

func agentOpBodies() map[string]string {
	return map[string]string{
		"register":                    "",
		"observations":                "",
		"reserve-next":                "",
		"ensure-preemption":           "",
		"attempts-absent":             "",
		"stores":                      "",
		"declare":                     "",
		"store-observation":           "",
		"attempt-scratch":             "",
		"scratch-to-settle":           "",
		"settle-scratch":              "",
		"run-output":                  "",
		"packs-to-make":               "",
		"record-pack":                 "",
		"copies-to-make":              "",
		"record-described":            "",
		"abandon-copy":                "",
		"abandon-pack":                "",
		"pack-problem":                "",
		"engine-health":               "",
		"in-place-sources":            "",
		"input-gone":                  "",
		"input-is-file":               "",
		"claim-shed":                  "",
		"keep-identity":               "",
		"record-supersession":         "",
		"checkpoint-removals-to-make": "",
		"settle-checkpoint-removal":   "",
		"raw-placed":                  "",
		"raw-identity":                "",
		"raw-sources":                 "",
		"raw-read":                    "",
		"object-sources":              "",
		"object-read":                 "",
		"database-check":              "",
		"raw-records":                 "",
		"inventory-durable":           "",
		"adopt-copies":                "",
		"record-copy":                 "",
		"fetches-to-make":             "",
		"record-fetch":                "",
		"refuse-fetch":                "",
		"deletions-to-make":           "",
		"settle-deletion":             "",
		"sources-in-use":              "",
		"evictions-to-make":           "",
		"settle-eviction":             "",
		"scrubs-to-make":              "",
		"record-scrub":                "",
		"pack-read":                   "",
		"service-authorize":           "",
		"net-benches":                 "",
		"net-bench-status":            "",
		"net-bench-start":             "",
		"net-bench-points":            "",
		"net-bench-kind":              "",
		"net-bench-finish":            "",
		"net-bench-authorize":         "",
		"unlaunched-leases":           "",
		"validate-reservation":        "",
		"mark-lease-prepared":         "",
		"release-reservation":         "",
		"authorize-launch":            "",
		"activate-launch":             "",
		"set-log-paths":               "",
		"log-problem":                 "",
		"mark-process-exited":         "",
		"record-terminal":             "",
		"quiescence-candidates":       "",
		"finalize-quiescence":         "",
		"quarantine-terminations":     "",
		"quarantine-terminated":       "",
		"force-stop-orders":           "",
		"force-stop-ack":              "",
		"attempt-usage":               "",
		"attempt-streams":             "",
		"fabric":                      "",
		"fabric-links":                "",
		"controller-register":         "",
		"device-settings":             "",
		"device-report":               "",
		"trims-to-make":               "",
		"record-trim":                 "",
		"device-samples":              "",
	}
}

type ownedIDs map[string]string

func fillOwned(v reflect.Value, parent string, ids ownedIDs) {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		fillOwned(v.Elem(), parent, ids)
	case reflect.Struct:
		for i := range v.NumField() {
			f := v.Type().Field(i)
			if !f.IsExported() {
				continue
			}
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if name == "-" {
				continue
			}
			if f.Anonymous && name == "" {
				fillOwned(v.Field(i), parent, ids)
				continue
			}
			if name == "" {
				name = f.Name
			}
			field := v.Field(i)
			switch field.Kind() {
			case reflect.String:
				if id, ok := ids[parent+"."+name]; ok {
					field.SetString(id)
				} else if id, ok := ids[name]; ok {
					field.SetString(id)
				}
			case reflect.Struct:
				fillOwned(field, name, ids)
			case reflect.Pointer:
				if field.Type().Elem().Kind() == reflect.Struct {
					fillOwned(field, name, ids)
				}
			}
		}
	}
}

func TestEveryAgentOperationRefusesWhatAnotherNodeOwns(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	launch := d.workerLaunch(t)
	if err := d.store.UpsertProvider(ctx, "gpu-provider", "node", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	declareScratch(t, d.store, "node", "executor")
	if err := d.store.UpsertNode(ctx, store.Node{ID: "elsewhere", Name: "elsewhere", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	stranger := d.token(t, "agent-elsewhere", store.RoleNode, "elsewhere")
	ids := ownedIDs{
		"node_id": "node", "executor_id": "executor", "attempt_id": launch.Attempt.ID, "lease_id": launch.Lease.ID,
		"store_id": scratchStore("node").ID, "provider_id": "gpu-provider", "node.id": "node", "lease.id": launch.Lease.ID,
	}
	bodies := agentOpBodies()
	for _, op := range agentops.All {
		name := op.OpName()
		custom, listed := bodies[name]
		if !listed {
			t.Errorf("agent operation %s has no body in this test: give it one naming what node \"node\" owns", name)
			continue
		}
		delete(bodies, name)
		body := []byte(custom)
		if custom == "" {
			req := op.(interface{ NewRequest() any }).NewRequest()
			fillOwned(reflect.ValueOf(req), "", ids)
			var err error
			if body, err = json.Marshal(req); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
		status, payload := d.call(t, http.MethodPost, "/api/agent/"+name, stranger, json.RawMessage(body))
		if status != http.StatusForbidden || !strings.Contains(string(payload), "belongs to node node") {
			t.Errorf("%s with the token of node elsewhere, naming what node \"node\" owns (%s): %d %s", name, body, status, payload)
		}
	}
	for name := range bodies {
		t.Errorf("a body for %s, which is no agent operation", name)
	}
}
