package executor

import "testing"

func TestOnlyMountsUnderSysAndProcAreTakenAwayWhenTheyCannotBeMadeReadOnly(t *testing.T) {
	for point, want := range map[string]bool{
		"/sys/kernel/debug/tracing": true,
		"/sys/kernel/debug":         true,
		"/proc/sys/fs/binfmt_misc":  true,
		"/sys":                      false,
		"/proc":                     false,
		"/sys/":                     false,
		"/":                         false,
		"/srv/data":                 false,
		"/system/x":                 false,
		"/processes/x":              false,
		"/sys/../etc":               false,
		"sys/kernel":                false,
		"":                          false,
	} {
		if got := detachableWhenRefused(point); got != want {
			t.Errorf("%q taken away %v, want %v", point, got, want)
		}
	}
}
