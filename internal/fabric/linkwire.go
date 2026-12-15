package fabric

import "context"

const LinkArg = "__kairo-fabric-link"

const vmRouterDir = "/var/lib/kairo/fabric/frr"

type vmPeer struct {
	HandshakeUnix int64  `json:"handshake_unix,omitempty"`
	Endpoint      string `json:"endpoint,omitempty"`
}

type vmUnderlay struct {
	Interface string `json:"interface"`
	Address   string `json:"address"`
	MTU       int    `json:"mtu"`
}

type vmProbe struct {
	RTTMillis *float64 `json:"rtt_ms"`
}

type vmSample struct {
	Bytes   int64   `json:"bytes"`
	Seconds float64 `json:"seconds"`
}

type prober interface {
	probeFrom(ctx context.Context, addr string) *float64
}

func HostOnFabric() bool { return hostOnFabric }

func HostReached() bool { return hostReached }
