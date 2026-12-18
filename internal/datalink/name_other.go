//go:build !windows

package datalink

import "strings"

const interfaceNameRule = "at most 15 bytes, with no /, : or space"

func interfaceNameFits(name string) bool {
	return len(name) <= 15 && !strings.ContainsAny(name, "/: ") && strings.IndexByte(name, 0xa0) < 0
}
