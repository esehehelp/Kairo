package fabric

import (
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
