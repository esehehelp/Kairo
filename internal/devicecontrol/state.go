package devicecontrol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"

	"kairo/internal/store"
)

type State struct {
	path string
	mu   sync.Mutex
	data stateData
}

type stateData struct {
	Devices          []StateDevice                `json:"devices"`
	ProcessorSchemes map[string]map[string]uint32 `json:"processor_schemes,omitempty"`
}

type StateDevice struct {
	HostID   string `json:"host_id"`
	DeviceID string `json:"device_id"`
	Kind     string `json:"kind"`
}

func OpenState(path string) (*State, error) {
	s := &State{path: path}
	body, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read controller state %s: %w", path, err)
	}
	if err = json.Unmarshal(body, &s.data); err != nil {
		return nil, fmt.Errorf("controller state %s is unreadable (%w): it may hold the processor settings to restore; fix or remove it by hand", path, err)
	}
	return s, nil
}

func (s *State) Devices() []StateDevice {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]StateDevice(nil), s.data.Devices...)
}

func (s *State) SetDevices(devices []StateDevice) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sort.Slice(devices, func(i, j int) bool {
		a, b := devices[i], devices[j]
		return a.HostID < b.HostID || a.HostID == b.HostID && a.DeviceID < b.DeviceID
	})
	s.data.Devices = devices
	return s.save()
}

func (s *State) ProcessorScheme(scheme string) map[string]uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.data.ProcessorSchemes[scheme])
}

func (s *State) ProcessorSchemes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(maps.Keys(s.data.ProcessorSchemes))
}

func (s *State) RecordProcessorScheme(scheme string, original map[string]uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, recorded := s.data.ProcessorSchemes[scheme]; recorded {
		return nil
	}
	if s.data.ProcessorSchemes == nil {
		s.data.ProcessorSchemes = map[string]map[string]uint32{}
	}
	s.data.ProcessorSchemes[scheme] = maps.Clone(original)
	return s.save()
}

func (s *State) ForgetProcessorScheme(scheme string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, recorded := s.data.ProcessorSchemes[scheme]; !recorded {
		return nil
	}
	delete(s.data.ProcessorSchemes, scheme)
	return s.save()
}

func (s *State) save() error {
	if s.path == "" {
		return nil
	}
	body, err := json.MarshalIndent(s.data, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.path), filepath.Base(s.path)+".*")
	if err != nil {
		return fmt.Errorf("write controller state: %w", err)
	}
	if _, err = tmp.Write(append(body, '\n')); err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), s.path)
	}
	if err != nil {
		os.Remove(tmp.Name())
		return fmt.Errorf("write controller state %s: %w", s.path, err)
	}
	return nil
}

func ResetFromState(ctx context.Context, state *State, actuators map[string]Actuator, logger *slog.Logger) error {
	var errs []error
	for _, d := range state.Devices() {
		actuator := actuators[d.Kind]
		if actuator == nil {
			errs = append(errs, fmt.Errorf("%s/%s: no actuator for a %q device", d.HostID, d.DeviceID, d.Kind))
			continue
		}
		if err := actuator.Apply(ctx, d.DeviceID, store.DeviceSettings{}); err != nil {
			errs = append(errs, fmt.Errorf("%s/%s: %w", d.HostID, d.DeviceID, err))
			continue
		}
		logger.Info("device returned to its defaults", "device", d.HostID+"/"+d.DeviceID, "reason", "controller reset")
	}
	return errors.Join(errs...)
}
