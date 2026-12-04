package fabric

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"

	"kairo/internal/store"
)

const samplePath = "/fabric/sample"

const sampleAgain = 10 * time.Minute

type sampler interface {
	sampleFrom(ctx context.Context, url string, send bool) (int64, time.Duration, error)
}

const sampleSize = 32 << 20

func sampleHTTP(ctx context.Context, url string, send bool) (int64, time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	method, n := http.MethodGet, int64(0)
	var body io.Reader
	if send {
		method, n = http.MethodPost, sampleSize
		body = io.LimitReader(sampleBytes{}, n)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return 0, 0, err
	}
	req.ContentLength = n
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, 0, fmt.Errorf("sample %s %s: %s", method, url, resp.Status)
	}
	got, err := io.Copy(io.Discard, resp.Body)
	if send {
		got = n
	}
	return got, time.Since(start), err
}

type sampleBytes struct{}

func (sampleBytes) Read(p []byte) (int, error) {
	x := uint32(2463534242)
	for i := range p {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		p[i] = byte(x)
	}
	return len(p), nil
}

func (m *Manager) sampleAsked(measure []store.FabricMeasure) {
	for _, s := range measure {
		key := s.Node
		if s.Send {
			key += " send"
		}
		m.mu.Lock()
		if m.sampled == nil {
			m.sampled = map[string]time.Time{}
		}
		if at, ok := m.sampled[key]; ok && m.now().Sub(at) < sampleAgain {
			m.mu.Unlock()
			continue
		}
		m.sampled[key] = m.now()
		m.mu.Unlock()
		addr := net.JoinHostPort(s.Address, strconv.Itoa(s.Port))
		url := "https://" + addr + samplePath
		go func() {
			fetch := sampleHTTP
			if sp, ok := m.currentLink().(sampler); ok {
				fetch = sp.sampleFrom
			}
			bytes, took, err := fetch(context.Background(), url, s.Send)
			if err != nil {
				m.logger().Warn("fabric sample not timed", "peer", s.Node, "send", s.Send, "error", err)
				return
			}
			m.logger().Info("fabric sample timed", "peer", s.Node, "send", s.Send, "bytes", bytes, "seconds", took.Seconds())
			if !s.Send {
				m.Received(addr, bytes, took)
				return
			}
			m.mu.Lock()
			m.sent = append(m.sent, store.FabricReceived{From: s.Node, Bytes: bytes, Seconds: took.Seconds()})
			m.mu.Unlock()
		}()
	}
}
