package main

import (
	"context"
	"log/slog"
	"time"

	"kairo/internal/agentclient"
	"kairo/internal/dbcheck"
)

func runDatabaseChecks(ctx context.Context, client *agentclient.Client, c dbcheck.Config, nodeID string, every time.Duration, logger *slog.Logger) {
	timer := time.NewTimer(2 * time.Minute)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		started := time.Now()
		check := dbcheck.Check(ctx, c, nodeID)
		result, err := client.RecordDatabaseCheck(ctx, check)
		switch {
		case err != nil:
			logger.Warn("database check not recorded", "error", err)
		case result.Alert != "":
			logger.Error("database check found problems", "alert", result.Alert, "seconds", time.Since(started).Seconds())
		default:
			logger.Info("database checked", "files", check.Files, "empty_zero_pages", result.EmptyZero, "seconds", time.Since(started).Seconds())
		}
		timer.Reset(every)
	}
}
