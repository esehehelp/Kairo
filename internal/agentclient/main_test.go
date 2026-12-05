package agentclient

import (
	"os"
	"testing"

	"kairo/internal/executor"
)

func TestMain(m *testing.M) {
	executor.RunHelper(os.Args)
	os.Exit(m.Run())
}
