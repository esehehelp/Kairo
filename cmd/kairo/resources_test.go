package main

import (
	"net/http"
	"strings"
	"testing"

	"kairo/internal/store"
)

const resourcesPayload = `{"resources":[
 {"id":"host-a-disk-/srv","node_id":"host-a","provider_id":"fs","kind":"disk","stable_identity":"/srv","admin_state":"enabled","derived_state":"available","total_bytes":536870912000,"free_bytes":2147483648,"reserved":10737418240,"temperature_c":72.4,"hot_since":"2026-10-27T01:04:00Z",
  "holders":[{"execution_id":"exe_1","lease_state":"active","quantity":10737418240,"project":"neo","queue":"bench","task":"lora-v4"}]},
 {"id":"host-a-gpu0","node_id":"host-a","provider_id":"nv","kind":"gpu","stable_identity":"GPU-aaaa","admin_state":"enabled","derived_state":"leased","total_bytes":25769803776,"free_bytes":4294967296,"utilization":97,"temperature_c":66,
  "device":{"observed_at":"2026-10-27T01:05:00.000000000Z","power_w":289.4,"power_limit_w":320,"sm_clock_mhz":1905,"pstate":"P2","event_reasons":4,"max_power_limit_w":350},
  "holders":[{"execution_id":"exe_1","lease_state":"active","quantity":1,"project":"neo","queue":"bench","task":"lora-v4"}]},
 {"id":"host-a-cpu","node_id":"host-a","provider_id":"host","kind":"cpu","stable_identity":"logical-cpu","admin_state":"enabled","derived_state":"available","total_bytes":16000,"free_bytes":16000,"utilization":11.444851443968016,"reserved":4500,
  "device":{"observed_at":"2026-10-27T01:05:00.000000000Z","power_w":42.311},
  "holders":[{"execution_id":"exe_1","lease_state":"active","quantity":4000,"project":"neo","queue":"bench","task":"lora-v4"},{"execution_id":"exe_2","lease_state":"reserved","quantity":500,"project":"neo","queue":"bench","task":"lora-v5"}]},
 {"id":"host-gpu0","node_id":"host","provider_id":"nv","kind":"gpu","stable_identity":"GPU-bbbb","admin_state":"quarantined","quarantine_reason":"fan noise","derived_state":"quarantined"},
 {"id":"host-a-gpu1","node_id":"host-a","provider_id":"nv","kind":"gpu","stable_identity":"GPU-cccc","admin_state":"enabled","derived_state":"conflicted","total_bytes":25769803776,"free_bytes":1073741824,"utilization":0,
  "device":{"observed_at":"2026-10-27T01:05:00.000000000Z","power_w":21.7,"pstate":"P8","event_reasons":2113}}
],
"external_claims":[{"id":"claim-1","resource_id":"host-a-gpu1","claim_kind":"external_process","evidence":{"pid":"4242","process_name":"python","gpu_uuid":"GPU-cccc"},"first_observed_at":"2026-10-27T01:02:03Z","last_observed_at":"2026-10-27T01:05:03Z"}],
"undeclared_gpus":[{"uuid":"GPU-dddd","node_id":"host-a","provider_id":"nv","first_observed_at":"2026-10-27T01:02:03Z","last_observed_at":"2026-10-27T01:05:03Z"}]}
`

func TestResourceStatusIsATableByNodeAndJSONOnRequest(t *testing.T) {
	server := fakeAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(resourcesPayload))
	}))
	defer server.Close()
	out, err := captureStdout(t, func() error { return run([]string{"resource", "status", "--api", server.URL}) })
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(out, "\n")
	want := [][]string{
		{"NODE", "KIND", "RESOURCE", "STATE", "TOTAL", "FREE", "RESERVED", "TEMP", "POWER", "CLOCKS", "HELD", "BY"},
		{"host", "gpu", "GPU-bbbb", "quarantined", "(fan", "noise)", "-", "-", "-", "-", "-", "-", "-"},
		{"host-a", "gpu", "GPU-aaaa", "leased", "24.0", "GiB", "4.0", "GiB", "(util", "97%)", "-", "66C", "289/320", "W", "1905", "MHz", "P2", "sw-power", "neo/bench/lora-v4"},
		{"host-a", "gpu", "GPU-cccc", "conflicted", "24.0", "GiB", "1.0", "GiB", "(util", "0%)", "-", "-", "22", "W", "P8", "idle,hw-thermal,0x800", "-"},
		{"host-a", "cpu", "logical-cpu", "available", "16", "cores", "(util", "11%)", "4.5", "cores", "-", "42", "W", "-", "neo/bench/lora-v4,", "neo/bench/lora-v5", "(reserved)"},
		{"host-a", "disk", "/srv", "available", "500.0", "GiB", "2.0", "GiB", "10.0", "GiB", "72C", "HOT", "-", "-", "neo/bench/lora-v4"},
	}
	for i, fields := range want {
		if got := strings.Fields(lines[i]); strings.Join(got, " ") != strings.Join(fields, " ") {
			t.Fatalf("line %d = %q, want %q\n%s", i, lines[i], strings.Join(fields, " "), out)
		}
	}
	for _, part := range []string{
		"\nexternal claims (not Kairo's; the resource is not scheduled while they last):\n  host-a gpu GPU-cccc  external_process pid=4242 process_name=python  since ",
		"\nreported but not declared for the node (not scheduled; kairo machine show):\n  GPU-dddd  on host-a (nv), declared for no node\n",
	} {
		if !strings.Contains(out, part) {
			t.Fatalf("missing %q in\n%s", part, out)
		}
	}

	out, err = captureStdout(t, func() error { return run([]string{"resource", "status", "--json", "--api", server.URL}) })
	if err != nil || out != resourcesPayload {
		t.Fatalf("--json: %v\n%s", err, out)
	}
}

func TestResourceStatusLeavesOutDisabledNodes(t *testing.T) {
	payload := `{"resources":[
 {"id":"live-gpu","node_id":"live","provider_id":"nv","kind":"gpu","stable_identity":"GPU-live","admin_state":"enabled","derived_state":"available","total_bytes":1073741824,"free_bytes":1073741824,"utilization":0},
 {"id":"gone-gpu","node_id":"gone","provider_id":"nv","kind":"gpu","stable_identity":"GPU-gone","admin_state":"enabled","derived_state":"undeclared","total_bytes":1073741824,"free_bytes":1073741824,"utilization":99,"node_disabled":true},
 {"id":"gone-ram","node_id":"gone","provider_id":"host","kind":"ram","stable_identity":"physical-memory","admin_state":"enabled","derived_state":"stale","total_bytes":1073741824,"node_disabled":true}
],
"external_claims":[{"id":"claim-1","resource_id":"gone-gpu","claim_kind":"external_process","evidence":{"pid":"1"},"first_observed_at":"2026-11-24T01:02:03Z","last_observed_at":"2026-11-24T01:05:03Z"}],
"undeclared_gpus":[{"uuid":"GPU-gone","node_id":"gone","provider_id":"nv","first_observed_at":"2026-11-24T01:02:03Z","last_observed_at":"2026-11-24T01:05:03Z"}]}`
	server := fakeAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(payload))
	}))
	defer server.Close()
	out, err := captureStdout(t, func() error { return run([]string{"resource", "status", "--api", server.URL}) })
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "GPU-live") || strings.Contains(out, "gone") || strings.Contains(out, "external claims") || !strings.Contains(out, "(2 resources of 1 disabled nodes not shown: --all)") {
		t.Fatalf("status:\n%s", out)
	}
	out, err = captureStdout(t, func() error { return run([]string{"resource", "status", "--all", "--api", server.URL}) })
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "GPU-gone") || !strings.Contains(out, "external claims") || !strings.Contains(out, "on gone") || strings.Contains(out, "not shown") {
		t.Fatalf("status --all:\n%s", out)
	}
}

func TestNodesThatComeAndGoAreShownHereOrAwaySince(t *testing.T) {
	recent, old := "2026-12-19T07:00:00Z", "2026-12-18T16:48:00Z"
	var b strings.Builder
	if err := renderResources(&b, resourceStatus{ComesAndGoes: []store.NodePresence{{NodeID: "p14s", LastHeard: old, Away: true}, {NodeID: "tablet", LastHeard: recent}, {NodeID: "spare", Away: true}}}); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	for _, want := range []string{"nodes that come and go", "p14s  away since", "tablet  here (last heard", "spare  away: never heard from"} {
		if !strings.Contains(out, want) {
			t.Fatalf("%q not in:\n%s", want, out)
		}
	}
}
