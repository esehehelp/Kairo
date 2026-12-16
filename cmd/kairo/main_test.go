package main

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	for _, env := range []string{"KAIRO_REASON", "KAIRO_MODEL", "KAIRO_EFFORT", "KAIRO_SESSION"} {
		if os.Getenv(env) == "" {
			os.Setenv(env, "kairo's own tests")
		}
	}
	os.Exit(m.Run())
}
