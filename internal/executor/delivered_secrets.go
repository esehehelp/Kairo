package executor

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"kairo/internal/store/selectors"
)

func attemptSecretsDir(attemptID string) string {
	if secretsRoot == "" || attemptID == "" || filepath.Base(attemptID) != attemptID {
		return ""
	}
	return filepath.Join(secretsRoot, attemptID)
}

func removeAttemptSecrets(attemptID string) {
	if dir := attemptSecretsDir(attemptID); dir != "" {
		_ = os.RemoveAll(dir)
	}
}

func validDeliveredFile(name string) bool {
	return name != "" && name != "." && name != ".." && filepath.Base(name) == name
}

func deliverSecrets(attemptID string, selector json.RawMessage, delivered map[string]map[string][]byte) ([]containerMount, error) {
	names := selectors.Delivered(selector)
	if len(names) == 0 {
		return nil, nil
	}
	base := attemptSecretsDir(attemptID)
	if base == "" {
		return nil, errors.New("secrets the daemon delivers are written to a tmpfs, which only a Linux container executor has here")
	}
	if err := os.MkdirAll(secretsRoot, 0o700); err != nil {
		return nil, err
	}
	if err := secretsOnTmpfs(secretsRoot); err != nil {
		return nil, fmt.Errorf("delivered secrets are never written to a disk: %w", err)
	}
	var mounts []containerMount
	for _, name := range names {
		files, ok := delivered[name]
		if !ok || !selectors.ValidSecretName(name) {
			removeAttemptSecrets(attemptID)
			return nil, fmt.Errorf("secret %s was not delivered with the launch", name)
		}
		dir := filepath.Join(base, name)
		if err := os.RemoveAll(dir); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
		for file, body := range files {
			if !validDeliveredFile(file) {
				removeAttemptSecrets(attemptID)
				return nil, fmt.Errorf("secret %s: file name %q", name, file)
			}
			if err := os.WriteFile(filepath.Join(dir, file), body, 0o400); err != nil {
				removeAttemptSecrets(attemptID)
				return nil, err
			}
		}
		mounts = append(mounts, containerMount{Source: dir, Path: containerSecrets + "/" + name, ReadOnly: true, Secret: true})
	}
	return mounts, nil
}

func (e *storeWorker) sweepSecrets() {
	if secretsRoot == "" {
		return
	}
	entries, err := os.ReadDir(secretsRoot)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() && !e.attemptRunsHere(entry.Name()) {
			removeAttemptSecrets(entry.Name())
		}
	}
}
