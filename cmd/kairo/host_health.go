package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"os/user"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"kairo/internal/extcmd"
	"kairo/internal/hosthealth"
	"kairo/internal/thinpool"
)

func hostHealthCommand(args []string) error {
	fs := newFlags("host-health")
	out := fs.String("out", hosthealth.DefaultPath, "the report's file")
	positional, err := parseFlags(fs, leafArgs(args))
	if err != nil {
		return err
	}
	if len(positional) != 0 {
		return usageError("host-health accepts no arguments")
	}
	if runtime.GOOS != "linux" {
		return errors.New("host-health runs on Linux hosts")
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(logger)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	w := &hosthealth.Writer{Path: *out, LVSEvery: 15 * time.Second, LVSArgs: append([]string{"--readonly"}, thinpool.ReportArgs()...), Logger: logger,
		Run: func(ctx context.Context, name string, args ...string) ([]byte, error) {
			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			return extcmd.Output(ctx, name, args...)
		},
		Owner: func() (int, bool) {
			g, err := user.LookupGroup("kairo")
			if err != nil {
				return 0, false
			}
			gid, err := strconv.Atoi(g.Gid)
			return gid, err == nil
		}}
	return w.Keep(ctx)
}
