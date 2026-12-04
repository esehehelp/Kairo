package executor

import (
	"io"
	"net"
	"net/http"
	"strconv"
)

const FabricSamplePath = "/fabric/sample"

const FabricSampleBytes = 32 << 20

const fabricSampleConns = 2

var sampleBlock = func() []byte {
	b := make([]byte, 1<<20)
	x := uint32(2463534242)
	for i := range b {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		b[i] = byte(x)
	}
	return b
}()

func (p *PackServer) serveFabricSample(w http.ResponseWriter, r *http.Request) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || p.FabricPeer == nil || !p.FabricPeer(host) {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	p.mu.Lock()
	full := p.samples >= fabricSampleConns
	if !full {
		p.samples++
	}
	p.mu.Unlock()
	if full {
		http.Error(w, "too many samples at once", http.StatusServiceUnavailable)
		return
	}
	defer func() {
		p.mu.Lock()
		p.samples--
		p.mu.Unlock()
	}()
	if r.Method == http.MethodPost {
		if _, err := io.Copy(io.Discard, io.LimitReader(r.Body, FabricSampleBytes)); err != nil {
			http.Error(w, "sample not read", http.StatusBadRequest)
		}
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(FabricSampleBytes))
	if r.Method == http.MethodHead {
		return
	}
	for sent := 0; sent < FabricSampleBytes; sent += len(sampleBlock) {
		if _, err := w.Write(sampleBlock); err != nil {
			return
		}
	}
}
