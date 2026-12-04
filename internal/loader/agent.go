package loader

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

const AgentSocket = ".sock"

type EnsureAnswer struct {
	File     File   `json:"file"`
	Name     string `json:"name,omitempty"`
	Fallback bool   `json:"fallback,omitempty"`
	Error    string `json:"error,omitempty"`
	Changed  bool   `json:"changed,omitempty"`
	Units    string `json:"units,omitempty"`
	Records  int64  `json:"records,omitempty"`
}

type EnsureRequest struct {
	URL   string        `json:"url"`
	Units *UnitsReading `json:"units,omitempty"`
}

type UnitsReading struct {
	Format string `json:"format"`
	Field  string `json:"field,omitempty"`
}

type Agent struct {
	Dir      string
	Upstream Origin
	Problem  func(f File, err error)
	client   *http.Client
}

func NewAgent(dir string, upstream Origin) *Agent {
	sock := filepath.Join(dir, AgentSocket)
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", sock)
	}}
	return &Agent{Dir: dir, Upstream: upstream, client: &http.Client{Transport: transport}}
}

var ErrRefused = errors.New("raw file refused")

func (a *Agent) Resolve(ctx context.Context, f File) (File, Origin, error) {
	answer, err := a.asking(ctx, f, nil)
	if err != nil {
		return File{}, nil, err
	}
	if answer.Fallback {
		return answer.File, a.Upstream, nil
	}
	return answer.File, cachedOrigin{path: filepath.Join(a.Dir, answer.Name)}, nil
}

func (a *Agent) Units(ctx context.Context, f File, format, field string) (File, string, int64, error) {
	answer, err := a.asking(ctx, f, &UnitsReading{Format: format, Field: field})
	if err != nil {
		return File{}, "", 0, err
	}
	if answer.Units == "" {
		return answer.File, "", 0, nil
	}
	want, err := UnitsFileName(answer.File.SHA256, format, field, f.Name)
	if err != nil {
		return File{}, "", 0, err
	}
	if answer.Units != want || answer.Records < 0 {
		return File{}, "", 0, fmt.Errorf("%w: the node's agent answered %s's units as %q (%d records)", ErrRefused, f.URL, answer.Units, answer.Records)
	}
	return answer.File, filepath.Join(a.Dir, answer.Units), answer.Records, nil
}

func (a *Agent) asking(ctx context.Context, f File, units *UnitsReading) (EnsureAnswer, error) {
	pause := time.Second
	for {
		answer, err := a.ensure(ctx, f, units)
		if err == nil {
			return answer, nil
		}
		if errors.Is(err, ErrChanged) || errors.Is(err, ErrRefused) || ctx.Err() != nil {
			return EnsureAnswer{}, err
		}
		if a.Problem != nil {
			a.Problem(f, err)
		}
		select {
		case <-ctx.Done():
			return EnsureAnswer{}, ctx.Err()
		case <-time.After(pause):
		}
		pause = min(pause*2, time.Minute)
	}
}

func (a *Agent) ensure(ctx context.Context, f File, units *UnitsReading) (EnsureAnswer, error) {
	body, err := json.Marshal(EnsureRequest{URL: f.URL, Units: units})
	if err != nil {
		return EnsureAnswer{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://agent/ensure", bytes.NewReader(body))
	if err != nil {
		return EnsureAnswer{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return EnsureAnswer{}, fmt.Errorf("the node's agent: %w", err)
	}
	defer resp.Body.Close()
	var answer EnsureAnswer
	if err := json.NewDecoder(io.LimitReader(resp.Body, 256<<20)).Decode(&answer); err != nil {
		if resp.StatusCode/100 == 4 {
			return EnsureAnswer{}, fmt.Errorf("%w: the node's agent: %s", ErrRefused, resp.Status)
		}
		return EnsureAnswer{}, fmt.Errorf("the node's agent: %s: %w", resp.Status, err)
	}
	switch {
	case answer.Changed:
		return EnsureAnswer{}, fmt.Errorf("%w: %s", ErrChanged, answer.Error)
	case resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusBadRequest:
		return EnsureAnswer{}, fmt.Errorf("%w: %s: %s", ErrRefused, f.URL, answer.Error)
	case resp.StatusCode != http.StatusOK || answer.Error != "":
		return EnsureAnswer{}, fmt.Errorf("the node's agent: %s: %s", resp.Status, answer.Error)
	case !answer.File.Identified() || answer.File.URL != f.URL || !answer.Fallback && answer.Name != answer.File.SHA256:
		return EnsureAnswer{}, fmt.Errorf("%w: the node's agent answered %s with %+v", ErrRefused, f.URL, answer)
	}
	g := answer.File
	pinned := g
	pinned.PublishedSHA256, pinned.PublishedSize = f.PublishedSHA256, f.PublishedSize
	if why := pinned.AsPublished(); why != "" {
		return EnsureAnswer{}, fmt.Errorf("%w: %s", ErrChanged, why)
	}
	if f.Identified() && (f.SHA256 != g.SHA256 || f.Size != g.Size || f.ChunkBytes != g.ChunkBytes || len(f.Chunks) != len(g.Chunks)) || !f.Identified() && f.SHA256 != "" && f.SHA256 != g.SHA256 {
		return EnsureAnswer{}, fmt.Errorf("%w: %s is %s (%d bytes), declared %s (%d bytes)", ErrChanged, f.URL, g.SHA256, g.Size, f.SHA256, f.Size)
	}
	if f.Identified() {
		for i := range f.Chunks {
			if f.Chunks[i] != g.Chunks[i] {
				return EnsureAnswer{}, fmt.Errorf("%w: %s chunk %d is not as declared", ErrChanged, f.URL, i)
			}
		}
	}
	return answer, nil
}

type cachedOrigin struct{ path string }

func (c cachedOrigin) ReadFrom(_ context.Context, _ File, offset int64) (io.ReadCloser, error) {
	file, err := os.Open(c.path)
	if err != nil {
		return nil, err
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

func (c cachedOrigin) String() string { return c.path }

func NewFileAgent(dir, requests string, upstream Origin) *Agent {
	a := NewAgent(dir, upstream)
	a.client = &http.Client{Transport: FileTransport{Dir: requests}}
	return a
}

type FileTransport struct{ Dir string }

type FileAnswer struct {
	Status int          `json:"status"`
	Answer EnsureAnswer `json:"answer"`
}

func (t FileTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	var body []byte
	if r.Body != nil {
		b, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		r.Body.Close()
		if err != nil {
			return nil, err
		}
		body = b
	}
	var raw [12]byte
	_, _ = rand.Read(raw[:])
	id := hex.EncodeToString(raw[:])
	tmp, req, resp := filepath.Join(t.Dir, id+".tmp"), filepath.Join(t.Dir, id+".req"), filepath.Join(t.Dir, id+".resp")
	if err := os.WriteFile(tmp, body, 0o666); err != nil {
		return nil, err
	}
	if err := os.Rename(tmp, req); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	defer os.Remove(resp)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		data, err := os.ReadFile(resp)
		if err == nil {
			var a FileAnswer
			if err := json.Unmarshal(data, &a); err != nil {
				return nil, fmt.Errorf("the node's agent answered %s: %w", id, err)
			}
			answer, _ := json.Marshal(a.Answer)
			return &http.Response{StatusCode: a.Status, Status: fmt.Sprintf("%d %s", a.Status, http.StatusText(a.Status)),
				Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(bytes.NewReader(answer)), Request: r}, nil
		}
		select {
		case <-r.Context().Done():
			os.Remove(req)
			return nil, r.Context().Err()
		case <-tick.C:
		}
	}
}
