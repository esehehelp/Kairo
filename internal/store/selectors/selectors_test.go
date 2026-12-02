package selectors

import (
	"encoding/json"
	"testing"
)

func TestAnExecutionNeedingSecretsGoesOnlyWhereTheyAre(t *testing.T) {
	sel := `{"container":true,"secrets":["kinf-router","other"]}`
	for _, c := range []struct {
		attrs string
		want  bool
	}{
		{`{"runtime":"incus","secrets":"kinf-router,other,third"}`, true},
		{`{"runtime":"incus","secrets":"kinf-router"}`, false},
		{`{"runtime":"incus","secrets":"kinf-router-old,other"}`, false},
		{`{"runtime":"incus"}`, false},
	} {
		if got := Matches(sel, "n1", c.attrs); got != c.want {
			t.Errorf("%s: %v, want %v", c.attrs, got, c.want)
		}
	}
	if !Matches(`{"container":true}`, "n1", `{"runtime":"incus","secrets":"kinf-router"}`) {
		t.Fatal("an execution needing none is kept off a node holding some")
	}
	if got := Secrets(json.RawMessage(sel)); len(got) != 2 || got[0] != "kinf-router" {
		t.Fatalf("secrets %v", got)
	}
}

func TestSecretNames(t *testing.T) {
	got, err := NormalizeSecrets([]string{"b", " a ", "b"})
	if err != nil || len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("%v %v", got, err)
	}
	for _, bad := range []string{"", "A", "-a", "a/b", "a,b", "../x"} {
		if _, err := NormalizeSecrets([]string{bad}); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
