package processidentity

import (
	"errors"
	"testing"
)

func TestAnAttemptIsKnownByTheCgroupOfItsContainer(t *testing.T) {
	t.Cleanup(func() { SetContainerNames("", "kairo-") })
	for _, c := range []struct{ project, prefix, cgroup, want string }{
		{"", "kairo-", "0::/lxc.payload.kairo-att-0123abcd/init.scope\n", "att_0123abcd"},
		{"", "kairo-", "0::/lxc.payload.kairo-att-0123abcd\n", "att_0123abcd"},
		{"kairo", "kairo-", "0::/lxc.payload.kairo_kairo-att-0123abcd/user.slice\n", "att_0123abcd"},
		{"default", "kairo-", "0::/lxc.payload.kairo-att-ab\n", "att_ab"},
		{"", "kx-", "0::/lxc.payload.kx-att-ab\n", "att_ab"},
		{"kairo", "kairo-", "0::/lxc.payload.kairo-att-0123abcd\n", ""},
		{"", "kx-", "0::/lxc.payload.kairo-att-0123abcd\n", ""},
		{"", "kairo-", "0::/user.slice/user-1000.slice\n", ""},
		{"", "kairo-", "0::/lxc.payload.kairo-router\n", ""},
		{"", "kairo-", "0::/lxc.payload.kairo-att-a-b\n", ""},
		{"", "kairo-", "12:cpu:/lxc.payload.kairo-att-0123abcd\n", ""},
	} {
		SetContainerNames(c.project, c.prefix)
		if got := attemptIDFromCgroup([]byte(c.cgroup)); got != c.want {
			t.Fatalf("project %q, prefix %q, %q: %q, want %q", c.project, c.prefix, c.cgroup, got, c.want)
		}
	}
	SetContainerNames("kairo", "kairo-")
	if g := ContainerCgroupGlob(); g != "lxc.payload.kairo_kairo-*" {
		t.Fatalf("glob %q", g)
	}
	SetContainerNames("", "kairo-")
	if g := ContainerCgroupGlob(); g != "lxc.payload.kairo-*" {
		t.Fatalf("the default glob %q", g)
	}
}

func TestAnAttemptIsTakenFromACgroupOnlyWhileItsProcessIsTheSame(t *testing.T) {
	cgroup := func(int) ([]byte, error) { return []byte("0::/lxc.payload.kairo-att-0a\n"), nil }
	table := map[int]process{40: {identity: "render", parent: 1}}
	if got := attemptFromCgroup(40, "render", fakeProcesses(table), cgroup); got != "att_0a" {
		t.Fatalf("the process itself: %q", got)
	}
	if got := attemptFromCgroup(40, "render-before", fakeProcesses(table), cgroup); got != "" {
		t.Fatalf("a pid used again by another process: %q", got)
	}
	exited := map[int]process{40: {identity: "render", exited: true}}
	if got := attemptFromCgroup(40, "render", fakeProcesses(exited), cgroup); got != "" {
		t.Fatalf("a process that exited: %q", got)
	}
	unreadable := func(int) ([]byte, error) { return nil, errors.New("permission denied") }
	if got := attemptFromCgroup(40, "render", fakeProcesses(table), unreadable); got != "" {
		t.Fatalf("an unreadable cgroup: %q", got)
	}
}
