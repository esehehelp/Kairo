package main

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Getenv("KAIRO_REASON") == "" {
		os.Setenv("KAIRO_REASON", "kairo's own tests")
	}
	os.Exit(m.Run())
}
