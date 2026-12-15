//go:build !linux

package fabric

import (
	"context"
	"net"
)

func listenStun(_ context.Context, port int) (*net.UDPConn, error) {
	return net.ListenUDP("udp4", &net.UDPAddr{Port: port})
}
