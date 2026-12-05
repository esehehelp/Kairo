package hardware

import "kairo/internal/machine"

type HostChange struct {
	Host string        `json:"host"`
	From *machine.Host `json:"from,omitempty"`
	To   *machine.Host `json:"to,omitempty"`
}
