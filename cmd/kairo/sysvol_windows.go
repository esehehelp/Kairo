package main

import (
	"os"
	"slices"
	"strings"

	"golang.org/x/sys/windows"
)

func systemVolume() string { return os.Getenv("SystemDrive") }

func unownedFilesystems(filesystems []string) []string {
	var out []string
	for _, fs := range filesystems {
		fs = strings.ToUpper(strings.TrimRight(strings.TrimSpace(fs), `\/`))
		if len(fs) != 2 || fs[1] != ':' || slices.Contains(out, fs) {
			continue
		}
		root, err := windows.UTF16PtrFromString(fs + `\`)
		if err != nil {
			continue
		}
		name := make([]uint16, windows.MAX_PATH+1)
		if windows.GetVolumeInformation(root, nil, 0, nil, nil, nil, &name[0], uint32(len(name))) != nil {
			continue
		}
		if !keepsOwners(windows.UTF16ToString(name)) {
			out = append(out, fs)
		}
	}
	return out
}
