package incusproject

import (
	"slices"
	"strings"
	"testing"
)

func TestWithoutAProjectEveryCallIsAsBefore(t *testing.T) {
	for _, args := range [][]string{
		{"init", "oci:img", "kairo-att-1"}, {"list", "--format", "json"}, {"query", "/1.0/instances/kairo-att-1/state"},
		{"config", "get", "images.remote_cache_expiry"}, {"remote", "list"}, {"storage", "create", "kairo-p", "btrfs"},
	} {
		if got := Args("", args); !slices.Equal(got, args) {
			t.Fatalf("%q became %q with no project", args, got)
		}
	}
}

func TestAProjectIsNamedOnTheCallsThatBelongToOne(t *testing.T) {
	for _, c := range []struct{ args, want []string }{
		{[]string{"init", "oci:img", "kairo-att-1"}, []string{"--project", "kairo", "init", "oci:img", "kairo-att-1"}},
		{[]string{"start", "kairo-att-1"}, []string{"--project", "kairo", "start", "kairo-att-1"}},
		{[]string{"stop", "kairo-att-1", "--force"}, []string{"--project", "kairo", "stop", "kairo-att-1", "--force"}},
		{[]string{"delete", "--force", "kairo-att-1"}, []string{"--project", "kairo", "delete", "--force", "kairo-att-1"}},
		{[]string{"list", "--format", "json"}, []string{"--project", "kairo", "list", "--format", "json"}},
		{[]string{"query", "/1.0/instances/kairo-att-1/state"}, []string{"query", "/1.0/instances/kairo-att-1/state?project=kairo"}},
		{[]string{"query", "-X", "GET", "/1.0/instances?recursion=1"}, []string{"query", "-X", "GET", "/1.0/instances?recursion=1&project=kairo"}},
		{[]string{"config", "get", "images.remote_cache_expiry"}, []string{"config", "get", "images.remote_cache_expiry"}},
		{[]string{"config", "set", "images.remote_cache_expiry", "7"}, []string{"config", "set", "images.remote_cache_expiry", "7"}},
		{[]string{"remote", "add", "kairo-docker-io", "https://docker.io", "--protocol=oci"}, []string{"remote", "add", "kairo-docker-io", "https://docker.io", "--protocol=oci"}},
		{[]string{"storage", "create", "kairo-p", "btrfs"}, []string{"storage", "create", "kairo-p", "btrfs"}},
		{[]string{"query", "/1.0/storage-pools/kairo-p"}, []string{"query", "/1.0/storage-pools/kairo-p"}},
		{[]string{"query", "/1.0/storage-pools/kairo-p/volumes/custom/v"}, []string{"query", "/1.0/storage-pools/kairo-p/volumes/custom/v?project=kairo"}},
		{[]string{"query", "/1.0/profiles/default"}, []string{"query", "/1.0/profiles/default?project=kairo"}},
		{[]string{"query", "/1.0"}, []string{"query", "/1.0"}},
		{[]string{"query", "/1.0/instancesX"}, []string{"query", "/1.0/instancesX"}},
	} {
		got := Args("kairo", c.args)
		if !slices.Equal(got, c.want) {
			t.Fatalf("%q became %q, want %q", c.args, got, c.want)
		}
	}
	args := []string{"query", "/1.0/instances/kairo-att-1"}
	Args("kairo", args)
	if args[1] != "/1.0/instances/kairo-att-1" {
		t.Fatalf("the caller's arguments were changed: %q", args)
	}
}

func TestAProjectNameIsOneIncusTakes(t *testing.T) {
	for _, p := range []string{"kairo", "default", "kairo_test-2", strings.Repeat("a", 63)} {
		if err := Valid(p); err != nil {
			t.Fatalf("%q refused: %v", p, err)
		}
	}
	for _, p := range []string{"", "-kairo", "a/b", "../x", "x y", "x?y", "x&project=default", strings.Repeat("a", 64)} {
		if Valid(p) == nil {
			t.Fatalf("%q taken", p)
		}
	}
}
