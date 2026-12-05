package hardware

import "encoding/json"

type Observation struct {
	ResourceID   string          `json:"resource_id"`
	ObservedAt   string          `json:"observed_at"`
	ValidUntil   string          `json:"valid_until"`
	TotalBytes   *int64          `json:"total_bytes,omitempty"`
	FreeBytes    *int64          `json:"free_bytes,omitempty"`
	Utilization  *float64        `json:"utilization,omitempty"`
	TemperatureC *float64        `json:"temperature_c,omitempty"`
	Evidence     json.RawMessage `json:"evidence"`
	Device       *DeviceSample   `json:"device,omitempty"`
}
