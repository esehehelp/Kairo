//go:build !windows

package main

func systemVolume() string { return "" }

func unownedFilesystems([]string) []string { return nil }
