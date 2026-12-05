package agentops

import (
	"encoding/json"
	"reflect"
	"testing"

	"kairo/internal/store"
)

func TestEveryAttemptUsageFieldReachesTheDaemon(t *testing.T) {
	var want store.AttemptUsage
	v := reflect.ValueOf(&want).Elem()
	for i := range v.NumField() {
		n := int64(i + 1)
		v.Field(i).Set(reflect.ValueOf(&n))
	}
	body, err := json.Marshal(UsageOf("att_1", want))
	if err != nil {
		t.Fatal(err)
	}
	var sent AttemptUsage
	if err := json.Unmarshal(body, &sent); err != nil {
		t.Fatal(err)
	}
	if got := sent.Usage(); sent.AttemptID != "att_1" || !reflect.DeepEqual(got, want) {
		t.Fatalf("sent %s, got back %+v", body, got)
	}
}
