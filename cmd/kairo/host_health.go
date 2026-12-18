package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"os/user"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"kairo/internal/extcmd"
	"kairo/internal/hosthealth"
	"kairo/internal/provider"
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
	kernel := &provider.KernelScanner{}
	w := &hosthealth.Writer{Path: *out, LVSEvery: 15 * time.Second, SmartEvery: 10 * time.Minute, KernelEvery: 5 * time.Minute, LVSArgs: thinpool.ReportArgs(), Logger: logger,
		Disks: provider.HealthDisks, Smart: provider.SmartOutput, Kernel: kernel.Scan,
		Run: func(ctx context.Context, name string, args ...string) ([]byte, error) {
			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			return extcmd.Output(ctx, name, args...)
		},
		Ready: func() {
			socket := os.Getenv("NOTIFY_SOCKET")
			if socket == "" {
				return
			}
			if strings.HasPrefix(socket, "@") {
				socket = "\x00" + socket[1:]
			}
			conn, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: socket, Net: "unixgram"})
			if err != nil {
				logger.Warn("host-health: systemd not told it is ready", "error", err)
				return
			}
			defer conn.Close()
			if _, err := conn.Write([]byte("READY=1")); err != nil {
				logger.Warn("host-health: systemd not told it is ready", "error", err)
			}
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
