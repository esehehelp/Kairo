package executor

import (
	"context"
	"os"
	"time"
)

const (
	renameRetries  = 10
	renameMaxDelay = time.Second
)

func renameSettled(ctx context.Context, dir *os.Root, from, to string, done func() bool) error {
	delay := 50 * time.Millisecond
	for try := 0; ; try++ {
		err := dir.Rename(from, to)
		if err == nil || try == renameRetries || !renameTransient(err) || done != nil && done() {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay):
		}
		if delay *= 2; delay > renameMaxDelay {
			delay = renameMaxDelay
		}
	}
}
