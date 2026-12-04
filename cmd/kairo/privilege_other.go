//go:build !windows

package main

import "os"

const privilegeName = "as root"

func privileged() bool { return os.Geteuid() == 0 }
