package fabric

import (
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
