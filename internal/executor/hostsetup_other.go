//go:build !linux

package executor

import (
	"context"
	"errors"
)

func SetUpHost(context.Context, HostSetup) ([]string, error) {
	return nil, errors.New("kairo agent setup is for Linux hosts")
}
