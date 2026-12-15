package selectors

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSplitSecretsMovesNamesBothWays(t *testing.T) {
	in := json.RawMessage(`{"container":true,"secrets":["b","a"]}`)
	out, changed, err := SplitSecrets(in, func(name string) bool { return name == "a" })
	if err != nil || !changed {
		t.Fatalf("%s %v %v", out, changed, err)
	}
	if strings.Join(Secrets(out), ",") != "b" || strings.Join(Delivered(out), ",") != "a" {
		t.Fatalf("split %s", out)
	}
	if again, changed, err := SplitSecrets(out, func(name string) bool { return name == "a" }); err != nil || changed || string(again) != string(out) {
		t.Fatalf("split again %s %v %v", again, changed, err)
	}
	back, changed, err := SplitSecrets(out, func(string) bool { return false })
	if err != nil || !changed || strings.Join(Secrets(back), ",") != "a,b" || len(Delivered(back)) != 0 || strings.Contains(string(back), DeliveredSecretsKey) {
		t.Fatalf("back %s %v %v", back, changed, err)
	}
	if none, changed, err := SplitSecrets(json.RawMessage(`{"container":true}`), func(string) bool { return true }); err != nil || changed || string(none) != `{"container":true}` {
		t.Fatalf("none %s %v %v", none, changed, err)
	}
}

func TestADeliveredSecretNeedsAnExecutorThatTakesIt(t *testing.T) {
	selector := `{"container":true,"delivered_secrets":["a"]}`
	if Matches(selector, "n", `{"runtime":"incus"}`) {
		t.Fatal("an executor that takes no delivered secret matched")
	}
	if !Matches(selector, "n", `{"runtime":"incus","secret_delivery":"tmpfs"}`) {
		t.Fatal("an executor that takes delivered secrets did not match")
	}
	if Matches(`{"container":true,"delivered_secrets":["a"],"secrets":["b"]}`, "n", `{"runtime":"incus","secret_delivery":"tmpfs"}`) {
		t.Fatal("a node-local secret the node lacks was overlooked")
	}
}
