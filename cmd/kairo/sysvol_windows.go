//go:build windows

package main

import "os"

func systemVolume() string { return os.Getenv("SystemDrive") }
