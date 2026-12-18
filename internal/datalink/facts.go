package datalink

import "net"

type Facts struct {
	Index     int
	Present   bool
	Up        bool
	MTU       int
	MaxMTU    int
	SpeedMbps int64
	MAC       string
	FixedMTU  bool
}

func ReadFacts(iface string) Facts {
	i, err := net.InterfaceByName(iface)
	if err != nil {
		return Facts{}
	}
	f := Facts{Index: i.Index, Present: true, Up: i.Flags&net.FlagUp != 0 && i.Flags&net.FlagRunning != 0, MTU: i.MTU, MAC: i.HardwareAddr.String()}
	deviceFacts(i, &f)
	return f
}
