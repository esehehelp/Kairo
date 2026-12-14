//go:build linux || windows

package provider

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"kairo/internal/processidentity"
	"kairo/internal/store"
)

type OwnerUse struct {
	Disabled                          bool
	KairoFirst                        bool
	GPUSMPercent, GPUSMPercentPresent float64
	CPUPercent, CPUPercentPresent     float64
	RAMFreeBytes, RAMFreeBytesPresent int64
	InputFile                         string
	IgnoreGames                       bool
	GamePaths                         []string
	IgnoreGamePaths                   []string
	GamePath                          func(pid int) (string, error)
	Now                               func() time.Time
}

var DefaultGamePaths = []string{"/steamapps/common/", "/epic games/", "/xboxgames/", "/gog galaxy/games/", "/gog games/", "/riot games/", "/ubisoft game launcher/games/", "/ea games/",
	"/origin games/", "/amazon games/library/", "/itch/apps/", "/rockstar games/"}

var DefaultNotGamePaths = []string{"/epic games/launcher/", "/epic games/epic online services/", "/riot games/riot client/", "/rockstar games/launcher/",
	"/steamapps/common/wallpaper_engine/", "/steamapps/common/steamvr/", "/steamapps/common/steamworks shared/", "/steamapps/common/obs studio/",
	"/steamapps/common/blender/", "/steamapps/common/lossless scaling/", "/steamapps/common/soundpad/"}

const gameActive = ownerWindow

func (o *OwnerUse) watchesGames() bool { return o.enabled() && !o.IgnoreGames }

func gamePathKey(path string) string {
	return strings.ToLower(strings.ReplaceAll(strings.TrimSpace(path), `\`, "/"))
}

func (o *OwnerUse) game(pid int) (string, bool) {
	read := o.GamePath
	if read == nil {
		read = processidentity.ExecutablePath
	}
	path, err := read(pid)
	if err != nil || path == "" {
		return "", false
	}
	key := gamePathKey(path)
	for _, list := range [][]string{DefaultNotGamePaths, o.IgnoreGamePaths} {
		for _, fragment := range list {
			if f := gamePathKey(fragment); f != "" && strings.Contains(key, f) {
				return "", false
			}
		}
	}
	for _, list := range [][]string{DefaultGamePaths, o.GamePaths} {
		for _, fragment := range list {
			if f := gamePathKey(fragment); f != "" && strings.Contains(key, f) {
				return path, true
			}
		}
	}
	return "", false
}

const ownerPresence = 10 * time.Minute

const inputStale = 2 * time.Minute

const ownerCPUBusy = 0.9

const ownerWindow = 2 * time.Minute

const ownerWindowCover = time.Minute

const ClaimOwnerUse = "owner_use"

func (o *OwnerUse) enabled() bool { return o != nil && !o.Disabled }

func (o *OwnerUse) observed() bool { return o.enabled() && !o.KairoFirst }

func (o *OwnerUse) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

type InputRecord struct {
	LastInput string `json:"last_input"`
	Written   string `json:"written"`
}

func DefaultInputFile() string {
	if runtime.GOOS != "windows" {
		return ""
	}
	base := os.Getenv("LOCALAPPDATA")
	if base == "" {
		return ""
	}
	return filepath.Join(base, "kairo", "input.json")
}

func (o *OwnerUse) present() (bool, time.Time) {
	path := o.InputFile
	if path == "" {
		path = DefaultInputFile()
	}
	if path == "" {
		return false, time.Time{}
	}
	body, err := os.ReadFile(path)
	if err != nil || len(body) > 4096 {
		return false, time.Time{}
	}
	var r InputRecord
	if json.Unmarshal(body, &r) != nil {
		return false, time.Time{}
	}
	last, err1 := time.Parse(time.RFC3339Nano, r.LastInput)
	written, err2 := time.Parse(time.RFC3339Nano, r.Written)
	now := o.now()
	if err1 != nil || err2 != nil || now.Sub(written) > inputStale {
		return false, time.Time{}
	}
	return now.Sub(last) <= ownerPresence, last
}

func (o *OwnerUse) gpuThreshold(present bool) float64 {
	if present {
		return orDefault(o.GPUSMPercentPresent, 50)
	}
	return orDefault(o.GPUSMPercent, 50)
}

func (o *OwnerUse) cpuThreshold(present bool) float64 {
	if present {
		return orDefault(o.CPUPercentPresent, 25)
	}
	return orDefault(o.CPUPercent, 50)
}

func (o *OwnerUse) ramFloor(total int64, present bool) int64 {
	if present {
		if o.RAMFreeBytesPresent > 0 {
			return o.RAMFreeBytesPresent
		}
		return max(4<<30, total/10)
	}
	if o.RAMFreeBytes > 0 {
		return o.RAMFreeBytes
	}
	return max(2<<30, total/20)
}

func orDefault(v, d float64) float64 {
	if v > 0 {
		return v
	}
	return d
}

type ownerProcess struct {
	PID  int     `json:"pid"`
	Name string  `json:"name"`
	SM   float64 `json:"sm_percent"`
}

func ownerClaim(resourceID string, evidence map[string]any) store.ExternalClaim {
	body, _ := json.Marshal(evidence)
	return store.ExternalClaim{ID: "owner-" + resourceID, ResourceID: resourceID, ClaimKind: ClaimOwnerUse, Evidence: body}
}

func topProcesses(ps []ownerProcess) []ownerProcess {
	sort.SliceStable(ps, func(i, j int) bool { return ps[i].SM > ps[j].SM })
	if len(ps) > 5 {
		ps = ps[:5]
	}
	return ps
}

type gpuReading struct {
	at        time.Time
	processes []ownerProcess
}

type gpuOwnerReadings struct {
	mu       sync.Mutex
	readings map[string][]gpuReading
}

func (r *gpuOwnerReadings) add(uuid string, now time.Time, processes []ownerProcess) (sum float64, top []ownerProcess, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readings == nil {
		r.readings = map[string][]gpuReading{}
	}
	kept := []gpuReading{}
	for _, reading := range r.readings[uuid] {
		if now.Sub(reading.at) < ownerWindow && !reading.at.After(now) {
			kept = append(kept, reading)
		}
	}
	kept = append(kept, gpuReading{at: now, processes: processes})
	r.readings[uuid] = kept
	if now.Sub(kept[0].at) < ownerWindowCover {
		return 0, nil, false
	}
	type key struct {
		pid  int
		name string
	}
	byProcess := map[key]float64{}
	for _, reading := range kept {
		for _, p := range reading.processes {
			byProcess[key{p.PID, p.Name}] += p.SM
		}
	}
	n := float64(len(kept))
	for k, total := range byProcess {
		top = append(top, ownerProcess{PID: k.pid, Name: k.name, SM: total / n})
		sum += total / n
	}
	sort.Slice(top, func(i, j int) bool { return top[i].PID < top[j].PID })
	return sum, topProcesses(top), true
}

type cpuTimes struct {
	total, idle, kairo float64
	kairoKnown         bool
}

type cpuReading struct {
	at    time.Time
	times cpuTimes
}

type cpuOwnerReadings struct {
	mu       sync.Mutex
	readings []cpuReading
}

func (r *cpuOwnerReadings) add(now time.Time, cur cpuTimes) (base cpuTimes, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	kept := []cpuReading{}
	for _, reading := range r.readings {
		if now.Sub(reading.at) < ownerWindow && !reading.at.After(now) && reading.times.kairoKnown == cur.kairoKnown {
			kept = append(kept, reading)
		}
	}
	if n := len(kept); n > 0 && (cur.total < kept[n-1].times.total || cur.idle < kept[n-1].times.idle || cur.kairo < kept[n-1].times.kairo) {
		kept = nil
	}
	r.readings = append(kept, cpuReading{at: now, times: cur})
	first := r.readings[0]
	if now.Sub(first.at) < ownerWindowCover {
		return cpuTimes{}, false
	}
	return first.times, true
}

func cpuOwnerUse(prev, cur cpuTimes) (busy, kairo, owner float64, ok bool) {
	dt := cur.total - prev.total
	if dt <= 0 || !prev.kairoKnown || !cur.kairoKnown {
		return 0, 0, 0, false
	}
	busy = (dt - (cur.idle - prev.idle)) / dt
	kairo = max(0, cur.kairo-prev.kairo) / dt
	owner = max(0, busy-kairo)
	return busy, kairo, owner, true
}
