package executor

import "context"

func (e *Local) TickForTest(ctx context.Context) error { return e.tick(ctx) }
