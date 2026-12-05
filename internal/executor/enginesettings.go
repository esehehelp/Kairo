package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

const (
	enginePlaceFile = "kairo-place"
	engineOwnerFile = "owner-settings.json"
	engineSeenFresh = 10 * time.Second
)

var engineSettingKeys = []string{engineSettingsKey, engineMaxKey}

var wslcGuard atomic.Pointer[func(context.Context) error]

func readEnginePlace(base string) string {
	body, err := os.ReadFile(filepath.Join(base, enginePlaceFile))
	if err != nil {
		return ""
	}
	place := strings.TrimSpace(string(body))
	if place == "" || !enginePlace(place, base) {
		return ""
	}
	return filepath.Clean(place)
}

func writeEnginePlace(base, place string) error {
	return os.WriteFile(filepath.Join(base, enginePlaceFile), []byte(place+"\n"), 0o644)
}

type ownerSettings map[string]*string

func readSettingValues(path string) (ownerSettings, error) {
	out := ownerSettings{}
	for _, key := range engineSettingKeys {
		v, err := readEngineSetting(path, key)
		if err != nil {
			return nil, err
		}
		if v != "" {
			out[key] = &v
		}
	}
	return out, nil
}

func (g *wslcEngine) ownerSettings(base string) (ownerSettings, error) {
	p := filepath.Join(base, engineOwnerFile)
	if body, err := os.ReadFile(p); err == nil {
		owner := ownerSettings{}
		if err := json.Unmarshal(body, &owner); err != nil {
			return nil, fmt.Errorf("the owner's wslc settings %s: %w", p, err)
		}
		return owner, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	owner, err := readSettingValues(g.settings)
	if err != nil {
		return nil, err
	}
	if v := owner[engineSettingsKey]; v != nil && g.agentsPlace(*v, base) {
		owner = ownerSettings{}
	}
	body, err := json.Marshal(owner)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(p, body, 0o644); err != nil {
		return nil, err
	}
	return owner, nil
}

func (g *wslcEngine) giveBack(owner ownerSettings) error {
	set := map[string]string{}
	var unset []string
	for _, key := range engineSettingKeys {
		if v := owner[key]; v != nil {
			set[key] = *v
		} else {
			unset = append(unset, key)
		}
	}
	if len(set) != 0 {
		if err := writeEngineSettings(g.settings, set); err != nil {
			return err
		}
	}
	return removeEngineSettings(g.settings, unset...)
}

func (g *wslcEngine) withOurs(base string, start func() error) error {
	owner, err := g.ownerSettings(base)
	if err != nil {
		return err
	}
	g.mu.Lock()
	total := g.total
	g.mu.Unlock()
	if err := writeEngineSettings(g.settings, map[string]string{engineSettingsKey: g.placeOf(base), engineMaxKey: engineMaxSize(total)}); err != nil {
		return fmt.Errorf("wslc settings %s: %w", g.settings, err)
	}
	err = start()
	if berr := g.giveBack(owner); berr != nil {
		err = errors.Join(err, fmt.Errorf("wslc settings %s not given back to their owner: %w", g.settings, berr))
	}
	return err
}

func (g *wslcEngine) ensure(ctx context.Context) error {
	g.mu.Lock()
	base, seen := g.base, g.seenAt
	g.mu.Unlock()
	if base == "" || time.Since(seen) < engineSeenFresh {
		return nil
	}
	name := readEngineSession(base)
	if name == "" {
		return nil
	}
	g.making.Lock()
	defer g.making.Unlock()
	running, err := g.sessions(ctx)
	if err != nil {
		return nil
	}
	up := false
	for _, n := range running {
		up = up || n == name
	}
	if !up {
		err = g.withOurs(base, func() error {
			return g.tracked(base, func() error {
				_, err := g.run(ctx, "list", "--all", "--format", "json")
				return err
			})
		})
		if err != nil {
			return fmt.Errorf("its session %s not started under %s: %w", name, g.placeOf(base), err)
		}
	}
	g.mu.Lock()
	g.seenAt = time.Now()
	g.mu.Unlock()
	return nil
}

func (g *wslcEngine) settled(base string, total int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.base, g.total = base, total
}

func (g *wslcEngine) servedBases(bases []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.bases = bases
}

func (g *wslcEngine) agentsPlace(p, base string) bool {
	g.mu.Lock()
	bases := append([]string{base}, g.bases...)
	g.mu.Unlock()
	for _, b := range bases {
		if b != "" && within(p, b) {
			return true
		}
	}
	return false
}

func within(p, dir string) bool {
	cp, cd := filepath.Clean(p), filepath.Clean(dir)
	if filepath.Separator == '\\' {
		cp, cd = strings.ToLower(cp), strings.ToLower(cd)
	}
	return cp == cd || strings.HasPrefix(cp, strings.TrimSuffix(cd, string(filepath.Separator))+string(filepath.Separator))
}

func guardWslc(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "system" {
		return nil
	}
	if guard := wslcGuard.Load(); guard != nil {
		return (*guard)(ctx)
	}
	return nil
}
