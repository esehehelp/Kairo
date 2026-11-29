package executor

import (
	"slices"
	"testing"

	"kairo/internal/store"
)

// A published port is the host's loopback port forwarded into the
// container: wslc's --publish 127.0.0.1:HOST:CONTAINER, an Incus proxy
// device listening there (issue #56).
func TestPortsArePublishedOnTheLoopback(t *testing.T) {
	ports := []store.Port{{Container: 8080, Host: 8180}, {Container: 9000, Host: 9000}}
	args := wslcRunArgs(containerSpec{Instance: "kairo-att-1", Image: "img", Ports: ports})
	for _, want := range []string{"127.0.0.1:8180:8080", "127.0.0.1:9000:9000"} {
		i := slices.Index(args, want)
		if i < 1 || args[i-1] != "--publish" {
			t.Fatalf("no --publish %s in %v", want, args)
		}
	}
	devices := portDevices(ports)
	d := devices["kairo-port-8180"]
	if len(devices) != 2 || d["type"] != "proxy" || d["listen"] != "tcp:127.0.0.1:8180" || d["connect"] != "tcp:127.0.0.1:8080" || d["bind"] != "host" {
		t.Fatalf("devices %v", devices)
	}
}
