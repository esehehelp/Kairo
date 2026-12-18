package hosthealth

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"kairo/internal/buildinfo"
)

const (
	Format      = 1
	DefaultPath = "/run/kairo-host-health/host-health.json"
)

type Reading struct {
	At     string          `json:"at"`
	Output json.RawMessage `json:"output,omitempty"`
	Error  string          `json:"error,omitempty"`
}

var ErrFormat = errors.New("host-health's report is of a format this agent does not read")

const clockSkew = time.Minute

func (r *Reading) Fresh(now time.Time, within time.Duration) (time.Duration, error) {
	age, err := r.Age(now)
	switch {
	case err != nil:
		return 0, err
	case age < -clockSkew:
		return age, fmt.Errorf("read at %s, after now: the clock went back", r.At)
	case age > within:
		return age, fmt.Errorf("read %s ago, more than %s", age.Round(time.Second), within)
	}
	return age, nil
}

func (r *Reading) Age(now time.Time) (time.Duration, error) {
	at, err := time.Parse(time.RFC3339Nano, r.At)
	if err != nil {
		return 0, fmt.Errorf("read at %q: %w", r.At, err)
	}
	return now.Sub(at), nil
}

type Report struct {
	Format    int                 `json:"format"`
	Build     string              `json:"build"`
	WrittenAt string              `json:"written_at"`
	LVS       *Reading            `json:"lvs,omitempty"`
	Disks     map[string]*Reading `json:"disks,omitempty"`
	Kernel    *Reading            `json:"kernel,omitempty"`
}

type Cache struct {
	Path   string
	Build  func() string
	Logger func() *slog.Logger

	mu     sync.Mutex
	info   os.FileInfo
	report Report
	err    error
	said   map[string]bool
}

var shared = &Cache{Path: DefaultPath}

func Shared() *Cache { return shared }

func (c *Cache) logger() *slog.Logger {
	if c.Logger != nil {
		return c.Logger()
	}
	return slog.Default()
}

func (c *Cache) build() string {
	if c.Build != nil {
		return c.Build()
	}
	return buildinfo.Version()
}

func (c *Cache) Report() (Report, error) {
	f, err := os.Open(c.Path)
	if err != nil {
		return Report{}, fmt.Errorf("host-health %s: %w (kairo agent setup, run as root, starts kairo-host-health.service)", c.Path, err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return Report{}, fmt.Errorf("host-health %s: %w", c.Path, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.info != nil && os.SameFile(c.info, st) && st.ModTime().Equal(c.info.ModTime()) && st.Size() == c.info.Size() {
		return c.report, c.err
	}
	c.info = st
	c.report, c.err = Report{}, nil
	body, err := io.ReadAll(f)
	if err == nil {
		err = json.Unmarshal(body, &c.report)
	}
	switch {
	case err != nil:
		c.err = fmt.Errorf("host-health %s: %w", c.Path, err)
	case c.report.Format != Format:
		c.err = fmt.Errorf("host-health %s is of format %d, not this agent's %d (kairo agent setup, run again as root, puts the agent's build in its place): %w", c.Path, c.report.Format, Format, ErrFormat)
		c.report = Report{}
	case c.report.Build != c.build():
		c.sayOnce("build "+c.report.Build, "host-health comes from another build than the agent: kairo agent setup, run again as root, puts the agent's build in its place", "host_health_build", c.report.Build, "agent_build", c.build())
	}
	return c.report, c.err
}

func (c *Cache) Forget(prefix string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.said {
		if strings.HasPrefix(key, prefix) {
			delete(c.said, key)
		}
	}
}

func (c *Cache) SayOnce(key, message string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sayOnce(key, message, args...)
}

func (c *Cache) sayOnce(key, message string, args ...any) {
	if c.said == nil {
		c.said = map[string]bool{}
	}
	if c.said[key] {
		return
	}
	c.said[key] = true
	c.logger().Warn(message, args...)
}
