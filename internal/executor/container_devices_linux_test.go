package executor

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/netip"
	"testing"

	"golang.org/x/sys/unix"
)

func TestAnIncusInstanceHasTheGangNICAndNoAPIProxy(t *testing.T) {
	previous := incusCommand
	t.Cleanup(func() { incusCommand = previous })
	var body []byte
	incusCommand = func(_ context.Context, stdin []byte, args ...string) ([]byte, error) {
		switch args[0] {
		case "remote":
			return []byte(`{"kairo-docker-io":{"Addr":"https://docker.io","Protocol":"oci"}}`), nil
		case "init":
			body = stdin
			return nil, errors.New("stop here")
		}
		return nil, nil
	}
	spec := containerSpec{
		Instance: "kairo-t-att-1",
		Image:    "docker.io/library/python@sha256:5e2bdb1b0d542d5039cffb8181c65930093949194a65c365dfb1b0fe13a4fa5b",
		Gang:     &containerGang{Device: "kfb100000", MTU: 1370, Address: "192.0.2.2/24", Members: []string{"192.0.2.1/24", "192.0.2.2/24"}, Rank: 1},
		Pool:     "kairo-v",
	}
	if _, err := runInstance(context.Background(), spec, t.Logf, func() {}, func() bool { return true }); err == nil {
		t.Fatal("made past init")
	}
	var made struct {
		Devices map[string]map[string]string `json:"devices"`
	}
	if err := json.Unmarshal(body, &made); err != nil {
		t.Fatalf("init body %s: %v", body, err)
	}
	nic := made.Devices["kairo-gang"]
	if nic["type"] != "nic" || nic["nictype"] != "bridged" || nic["parent"] != "kfb100000" || nic["mtu"] != "1370" || nic["name"] != gangNIC {
		t.Fatalf("gang NIC %v", nic)
	}
	if _, made := made.Devices["kairo-api"]; made {
		t.Fatal("an API proxy made: attempts reach the daemon on the overlay")
	}
	if root := made.Devices["root"]; root["type"] != "disk" || root["path"] != "/" || root["pool"] != "kairo-v" {
		t.Fatalf("root disk %v", root)
	}
}

func TestAnAttemptGivenAGatewayHasNoLANNICAndRoutesThroughTheNodesEgress(t *testing.T) {
	previous := incusCommand
	t.Cleanup(func() { incusCommand = previous })
	var body []byte
	incusCommand = func(_ context.Context, stdin []byte, args ...string) ([]byte, error) {
		switch args[0] {
		case "remote":
			return []byte(`{"kairo-docker-io":{"Addr":"https://docker.io","Protocol":"oci"}}`), nil
		case "init":
			body = stdin
			return nil, errors.New("stop here")
		}
		return nil, nil
	}
	devicesOf := func(gateway string) map[string]map[string]string {
		t.Helper()
		spec := containerSpec{
			Instance: "kairo-t-att-2",
			Image:    "docker.io/library/python@sha256:5e2bdb1b0d542d5039cffb8181c65930093949194a65c365dfb1b0fe13a4fa5b",
			Service:  &containerService{Device: "kfb10000", MTU: 1370, Address: "10.201.0.30/24", Gateway: gateway},
			Pool:     "kairo-v",
		}
		if _, err := runInstance(context.Background(), spec, t.Logf, func() {}, func() bool { return true }); err == nil {
			t.Fatal("made past init")
		}
		var made struct {
			Devices map[string]map[string]string `json:"devices"`
		}
		if err := json.Unmarshal(body, &made); err != nil {
			t.Fatalf("init body %s: %v", body, err)
		}
		return made.Devices
	}
	off := devicesOf("10.201.0.40")
	if off["eth0"]["type"] != "none" || off["kairo-service"]["parent"] != "kfb10000" {
		t.Fatalf("an attempt with a gateway: %v", off)
	}
	if on := devicesOf(""); on["eth0"] != nil {
		t.Fatalf("an attempt without a gateway lost its LAN NIC: %v", on)
	}
	msg := routeMessage(7, netip.MustParseAddr("10.201.0.40"))
	if len(msg) != unix.SizeofRtMsg+8+8 || msg[0] != unix.AF_INET || msg[1] != 0 || msg[4] != unix.RT_TABLE_MAIN || msg[7] != unix.RTN_UNICAST {
		t.Fatalf("route message header %v", msg[:unix.SizeofRtMsg])
	}
	if gw := msg[unix.SizeofRtMsg+4 : unix.SizeofRtMsg+8]; netip.AddrFrom4([4]byte(gw)) != netip.MustParseAddr("10.201.0.40") || binary.NativeEndian.Uint16(msg[unix.SizeofRtMsg+2:]) != unix.RTA_GATEWAY {
		t.Fatalf("route message gateway %v", msg[unix.SizeofRtMsg:])
	}
	if binary.NativeEndian.Uint16(msg[unix.SizeofRtMsg+10:]) != unix.RTA_OIF || binary.NativeEndian.Uint32(msg[unix.SizeofRtMsg+12:]) != 7 {
		t.Fatalf("route message interface %v", msg[unix.SizeofRtMsg+8:])
	}
}
