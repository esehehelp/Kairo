package executor

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"kairo/internal/config"
)

func TestTheWSLCVMsMemoryIsReadFromItsMeminfoInTheBackground(t *testing.T) {
	meminfo := "MemTotal:       31631256 kB\nMemFree:        30000000 kB\nMemAvailable:   30869296 kB\nSwapTotal:      32303100 kB\n"
	if got := memTotalOf([]byte(meminfo)); got != 31631256<<10 {
		t.Fatalf("MemTotal %d", got)
	}
	if got := memTotalOf([]byte("MemFree: 1 kB\n")); got != 0 {
		t.Fatalf("no MemTotal read as %d", got)
	}
	var calls atomic.Int32
	e := &Local{Kind: config.KindWSLC}
	e.engine = &wslcEngine{run: func(_ context.Context, args ...string) ([]byte, error) {
		calls.Add(1)
		if strings.Join(args, " ") != "system session run cat /proc/meminfo" {
			t.Errorf("ran %q", args)
		}
		return []byte(meminfo), nil
	}}
	if _, ok := e.GuestMemory(); ok {
		t.Fatal("a size known before it was read")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if total, ok := e.GuestMemory(); ok {
			if total != 31631256<<10 {
				t.Fatalf("guest memory %d", total)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the VM's memory was never read")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for i := 0; i < 5; i++ {
		e.GuestMemory()
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("read %d times within %s", n, guestMemoryFresh)
	}
	if _, ok := (&Local{Kind: config.KindIncus}).GuestMemory(); ok {
		t.Fatal("an Incus executor reported a VM")
	}
}

func TestAFailedReadOfTheVMsMemoryIsTriedAgainSoon(t *testing.T) {
	e := &Local{Kind: config.KindWSLC}
	done := make(chan struct{}, 1)
	e.engine = &wslcEngine{run: func(context.Context, ...string) ([]byte, error) {
		defer func() { done <- struct{}{} }()
		return nil, errors.New("the session is not up yet")
	}}
	e.GuestMemory()
	<-done
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.engine.memMu.Lock()
		reading, at := e.engine.memReading, e.engine.memAt
		e.engine.memMu.Unlock()
		if !reading && !at.IsZero() {
			if wait := time.Until(at.Add(guestMemoryFresh)); wait > guestMemoryRetry {
				t.Fatalf("a failed read is tried again only in %s", wait)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the failed read never settled")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if total, ok := e.GuestMemory(); ok || total != 0 {
		t.Fatalf("a size reported from a failed read: %d", total)
	}
}
