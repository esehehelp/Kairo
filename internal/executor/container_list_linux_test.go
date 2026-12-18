package executor

import (
	"context"
	"testing"
)

func TestOnlyAttemptsInstancesAreTakenFromIncussList(t *testing.T) {
	previous := incusCommand
	t.Cleanup(func() { incusCommand = previous })
	incusCommand = func(_ context.Context, _ []byte, args ...string) ([]byte, error) {
		return []byte(`[{"name":"calendar-app","status":"Running"},{"name":"calendar-db","status":"Running"},{"name":"kairo-frr","status":"Running"},` +
			`{"name":"kairo-att-8fb61a04bb8cf1061a991d1075c33ae8","status":"Running"},{"name":"kairo-att-x-y","status":"Stopped"},{"name":"kairo-att-","status":"Stopped"}]`), nil
	}
	list, err := incusRuntime{}.containers(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].attempt != "att_8fb61a04bb8cf1061a991d1075c33ae8" || !list[0].running || list[0].handle != "kairo-att-8fb61a04bb8cf1061a991d1075c33ae8" {
		t.Fatalf("taken from incus's list: %+v", list)
	}
}
