package main

import "golang.org/x/sys/windows"

const privilegeName = "elevated (as administrator)"

func privileged() bool { return windows.GetCurrentProcessToken().IsElevated() }
