package fabric

import (
	"strings"
	"testing"
)

func TestTheOSFRRLogsToSyslog(t *testing.T) {
	files := systemFiles(map[string]string{"frr.conf": "hostname a\nlog stdout informational\n", "daemons": "zebra=yes\n"})
	if !strings.Contains(files["frr.conf"], "log syslog informational") || strings.Contains(files["frr.conf"], "log stdout") || files["daemons"] != "zebra=yes\n" {
		t.Fatalf("files %q", files)
	}
}
