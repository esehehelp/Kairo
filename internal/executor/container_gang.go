package executor

import "time"

const (
	gangNIC            = "gang0"
	serviceNIC         = "svc0"
	serviceAddressWait = 30 * time.Second
	gangBarrierPort    = 29399
	gangAddressWait    = 2 * time.Minute
	gangBarrierWait    = 30 * time.Minute
	segmentWait        = 2 * time.Minute
	shimGangUnmet      = 124
	shimOffLANUnmet    = 125
	offLANRouteWait    = 10 * time.Second
)
