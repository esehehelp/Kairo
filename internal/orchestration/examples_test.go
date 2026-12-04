package orchestration

import (
	"os"
	"testing"
)

func TestTheProjectSpecExampleParses(t *testing.T) {
	body, err := os.ReadFile("../../examples/project-spec.toml")
	if err != nil {
		t.Fatal(err)
	}
	v, err := Parse(body)
	if err != nil {
		t.Fatal(err)
	}
	if v.Manifest.Project.Name != "example-project" || len(v.Manifest.Tasks) == 0 {
		t.Fatalf("manifest %+v", v.Manifest)
	}
}
