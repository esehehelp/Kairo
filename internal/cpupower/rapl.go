package cpupower

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const DefaultPowercapRoot = "/sys/class/powercap"

var packageZone = regexp.MustCompile(`^[a-z]+-rapl:[0-9]+$`)

type RAPL struct {
	FS  fs.FS
	Now func() time.Time

	mu       sync.Mutex
	found    bool
	disabled bool
	zones    []raplZone
	at       time.Time
}

type raplZone struct {
	dir   string
	max   uint64
	last  uint64
	valid bool
}

func (r *RAPL) readUint(name string) (uint64, error) {
	body, err := fs.ReadFile(r.FS, name)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(string(body)), 10, 64)
}

func (r *RAPL) discover() {
	if r.FS == nil {
		r.FS = os.DirFS(DefaultPowercapRoot)
	}
	entries, _ := fs.ReadDir(r.FS, ".")
	for _, e := range entries {
		if !packageZone.MatchString(e.Name()) {
			continue
		}
		name, err := fs.ReadFile(r.FS, path.Join(e.Name(), "name"))
		if err != nil || !strings.HasPrefix(strings.TrimSpace(string(name)), "package") {
			continue
		}
		zone := raplZone{dir: e.Name()}
		zone.max, _ = r.readUint(path.Join(zone.dir, "max_energy_range_uj"))
		r.zones = append(r.zones, zone)
	}
	r.disabled = len(r.zones) == 0
}

func (r *RAPL) Read() (Reading, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.found {
		r.discover()
		r.found = true
	}
	if r.disabled {
		return Reading{}, false
	}
	now := time.Now
	if r.Now != nil {
		now = r.Now
	}
	at := now()
	elapsed := at.Sub(r.at).Seconds()
	joules, complete := 0.0, true
	for i := range r.zones {
		z := &r.zones[i]
		energy, err := r.readUint(path.Join(z.dir, "energy_uj"))
		if errors.Is(err, fs.ErrPermission) {
			r.disabled = true
			return Reading{}, false
		}
		if err != nil {
			z.valid = false
			complete = false
			continue
		}
		if !z.valid {
			complete = false
		} else if delta, ok := counterDelta(z.last, energy, z.max); ok {
			joules += float64(delta) / 1e6
		} else {
			complete = false
		}
		z.last, z.valid = energy, true
	}
	r.at = at
	if !complete || elapsed <= 0 {
		return Reading{}, false
	}
	return Reading{At: at, Watts: joules / elapsed, Packages: len(r.zones)}, true
}

func counterDelta(last, current, max uint64) (uint64, bool) {
	if current >= last {
		return current - last, true
	}
	if max == 0 || last > max {
		return 0, false
	}
	return max - last + current, true
}
