package fabric

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestTheOSFRRLogsToSyslog(t *testing.T) {
	files := systemFiles(map[string]string{"frr.conf": "hostname a\nlog stdout informational\n neighbor fabric update-source 10.200.0.4\n neighbor fabric bfd\n", "daemons": "zebra=yes\n"})
	if !strings.Contains(files["frr.conf"], "log syslog informational") || strings.Contains(files["frr.conf"], "log stdout") || files["daemons"] != "zebra=yes\n" {
		t.Fatalf("files %q", files)
	}
	if strings.Contains(files["frr.conf"], "bfd") || !strings.Contains(files["frr.conf"], "update-source") {
		t.Fatalf("the OS FRR keeps BFD, which holds its BGP down until a reflector it never reached answers: %q", files["frr.conf"])
	}
}

func TestKairosFRRContainerRunsNoDHCPOnTheHostItShares(t *testing.T) {
	raw := routerRawLXC("pve0")
	lines := strings.Split(raw, "\n")
	if !slices.Contains(lines, "lxc.namespace.share.net=1") || !slices.Contains(lines, "lxc.uts.name=pve0") {
		t.Fatalf("raw.lxc %q", raw)
	}
	if lines[len(lines)-1] != "lxc.hook.start-host =" {
		t.Fatalf("raw.lxc %q does not end by clearing the start-host hooks, so Incus's OCI DHCP client runs on every host interface", raw)
	}
	if routerSpec("pve0") == FRRDigest+" pve0" {
		t.Fatal("the spec of a router made before the hooks were cleared still matches, so it is not made again")
	}
}

func fakeIncus(t *testing.T, failInit bool) *[]string {
	t.Helper()
	previous := incus
	t.Cleanup(func() { incus = previous })
	var calls []string
	incus = func(_ context.Context, args ...string) ([]byte, error) {
		call := strings.Join(args, " ")
		calls = append(calls, call)
		switch {
		case args[0] == "remote" && args[1] == "list":
			return []byte(frrRemote + ",https://quay.io,oci,none,YES,NO,NO\n"), nil
		case args[0] == "init" && failInit:
			return nil, errors.New("Failed getting remote image info: quay.io unreachable")
		}
		return nil, nil
	}
	return &calls
}

func TestARouterOfTheSameImageIsReconfiguredInPlace(t *testing.T) {
	calls := fakeIncus(t, false)
	r := incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
	if err := r.replace(context.Background(), FRRDigest+" pve0", "RUNNING"); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(*calls, "\n")
	for _, want := range []string{"config set kairo-frr raw.lxc " + routerRawLXC("pve0"), "config set kairo-frr user.kairo.spec " + routerSpec("pve0"), "restart kairo-frr"} {
		if !strings.Contains(got, want) {
			t.Fatalf("calls %q lack %q", *calls, want)
		}
	}
	if strings.Contains(got, "delete") || strings.Contains(got, "init") {
		t.Fatalf("a router of the same image was made again: %q", *calls)
	}
}

func TestARouterOfANewImageIsMadeBeforeTheOldOneGoes(t *testing.T) {
	calls := fakeIncus(t, false)
	r := incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
	if err := r.replace(context.Background(), "sha256:old pve0", "RUNNING"); err != nil {
		t.Fatal(err)
	}
	order := []string{"init ", "config set kairo-frr-next user.kairo.spec", "delete --force kairo-frr", "rename kairo-frr-next kairo-frr", "start kairo-frr"}
	at := -1
	for _, want := range order {
		found := slices.IndexFunc(*calls, func(c string) bool { return strings.HasPrefix(c, want) && c != "delete --force kairo-frr-next" })
		if found <= at {
			t.Fatalf("calls %q: %q not after the step before it", *calls, want)
		}
		at = found
	}
	if !strings.Contains((*calls)[slices.IndexFunc(*calls, func(c string) bool { return strings.HasPrefix(c, "init ") })], " kairo-frr-next ") {
		t.Fatalf("the new router was not made under its own name: %q", *calls)
	}
}

func TestARouterWhoseNewImageCannotBeMadeKeepsTheOldOne(t *testing.T) {
	calls := fakeIncus(t, true)
	r := incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
	err := r.replace(context.Background(), "sha256:old pve0", "RUNNING")
	if err == nil || !strings.Contains(err.Error(), "the running one is kept") {
		t.Fatalf("error %v", err)
	}
	if slices.Contains(*calls, "delete --force kairo-frr") || slices.ContainsFunc(*calls, func(c string) bool { return strings.HasPrefix(c, "rename") }) {
		t.Fatalf("the running router was removed though its replacement was not made: %q", *calls)
	}
}
