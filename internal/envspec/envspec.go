package envspec

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

func Validate(env map[string]string, exclusiveGPU bool) error {
	for _, name := range Names(env) {
		switch {
		case name == "" || strings.TrimSpace(name) != name:
			return fmt.Errorf("env name %q is empty or has surrounding spaces", name)
		case strings.ContainsAny(name, "=\x00"):
			return fmt.Errorf("env name %q contains '=' or NUL", name)
		case strings.Contains(env[name], "\x00"):
			return fmt.Errorf("env %s value contains NUL", name)
		case Reserved(name):
			return fmt.Errorf("env %s is set by Kairo", name)
		case exclusiveGPU && strings.ToUpper(name) == "CUDA_VISIBLE_DEVICES":
			return errors.New("env CUDA_VISIBLE_DEVICES is set by Kairo from the GPU lease")
		}
	}
	return nil
}

func Normalize(env map[string]string, exclusiveGPU bool) (map[string]string, error) {
	if len(env) == 0 {
		return nil, nil
	}
	if err := Validate(env, exclusiveGPU); err != nil {
		return nil, err
	}
	return env, nil
}

func Reserved(name string) bool {
	return strings.HasPrefix(strings.ToUpper(name), "KAIRO_")
}

func Names(env map[string]string) []string {
	return slices.Sorted(maps.Keys(env))
}

func Merge(base, over map[string]string) map[string]string {
	if len(base) == 0 && len(over) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(over))
	maps.Copy(out, base)
	maps.Copy(out, over)
	return out
}
