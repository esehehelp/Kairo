package executor

import (
	"strconv"

	"kairo/internal/store"
)

func portDevices(ports []store.Port) map[string]map[string]string {
	out := map[string]map[string]string{}
	for _, p := range ports {
		out["kairo-port-"+strconv.Itoa(p.Host)] = map[string]string{
			"type":    "proxy",
			"listen":  "tcp:127.0.0.1:" + strconv.Itoa(p.Host),
			"connect": "tcp:127.0.0.1:" + strconv.Itoa(p.Container),
			"bind":    "host",
		}
	}
	return out
}
