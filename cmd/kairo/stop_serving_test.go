package main

import (
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestADaemonStoppedWithARequestStillOpenStopsCleanly(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
	})}
	go func() { _ = server.Serve(listener) }()
	go func() { _, _ = http.Get("http://" + listener.Addr().String() + "/") }()
	<-entered
	started := time.Now()
	if err := stopServing(server, 100*time.Millisecond, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("a stop with a request still open failed: %v", err)
	}
	if took := time.Since(started); took > 5*time.Second {
		t.Fatalf("the stop took %s", took)
	}
}
