package executor

import "time"

var serviceAddressWait = 30 * time.Second

const (
	gangNIC         = "gang0"
	serviceNIC      = "svc0"
	gangBarrierPort = 29399
	gangAddressWait = 2 * time.Minute
	gangBarrierWait = 30 * time.Minute
	segmentWait     = 2 * time.Minute
	shimGangUnmet   = 124
	shimOffLANUnmet = 125
	offLANRouteWait = 10 * time.Second
)
