//go:build !windows

package main

import "syscall"

const secretOpenFlags = syscall.O_NOFOLLOW
