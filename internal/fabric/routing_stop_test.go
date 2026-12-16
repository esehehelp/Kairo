package fabric

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestARoutingPassCutShortByAStopIsNotAFailure(t *testing.T) {
	var logged bytes.Buffer
	m := &Manager{Logger: slog.New(slog.NewTextHandler(&logged, nil))}
	stopped, stop := context.WithCancel(context.Background())
	stop()
	m.routingNotApplied(stopped, errors.Join(errors.New("signal: killed"), context.Canceled))
	if out := logged.String(); strings.Contains(out, "level=WARN") || !strings.Contains(out, "cut short") {
		t.Fatalf("a pass cut short by a stop logged %q", out)
	}
	logged.Reset()
	late, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	<-late.Done()
	m.routingNotApplied(late, errors.New("signal: killed"))
	if out := logged.String(); !strings.Contains(out, "level=WARN") || !strings.Contains(out, "fabric routing not applied") {
		t.Fatalf("a pass that ran out of time logged %q", out)
	}
	logged.Reset()
	m.routingNotApplied(context.Background(), errors.New("vtysh: exit status 1"))
	if out := logged.String(); !strings.Contains(out, "level=WARN") {
		t.Fatalf("a failed pass logged %q", out)
	}
}
