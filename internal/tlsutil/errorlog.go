package tlsutil

import (
	"bytes"
	"log"
)

func ServerErrorLog() *log.Logger { return log.New(probeFilter{}, "", 0) }

type probeFilter struct{}

func (probeFilter) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("TLS handshake error from")) && bytes.HasSuffix(bytes.TrimSpace(p), []byte(": EOF")) {
		return len(p), nil
	}
	if err := log.Output(2, string(p)); err != nil {
		return 0, err
	}
	return len(p), nil
}
