package executor

import (
	"testing"

	"kairo/internal/store"
)

func TestAnAttemptReachesTheDaemonWhereTheLaunchSays(t *testing.T) {
	e := &Local{APIURL: "https://10.200.0.4:7474"}
	if got := e.apiURLFor(&store.Launch{}); got != "https://10.200.0.4:7474" {
		t.Fatalf("without a service: %s", got)
	}
	if got := e.apiURLFor(&store.Launch{Service: &store.ServiceLaunch{Address: "10.201.0.9/24"}}); got != "https://10.200.0.4:7474" {
		t.Fatalf("a service without an API address: %s", got)
	}
	if got := e.apiURLFor(&store.Launch{Service: &store.ServiceLaunch{Address: "10.201.0.9/24", API: "10.201.0.3:7474"}}); got != "https://10.201.0.3:7474" {
		t.Fatalf("the daemon's workload address was not used: %s", got)
	}
}
