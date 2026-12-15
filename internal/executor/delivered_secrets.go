package executor

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"kairo/internal/store/selectors"
)

func pathElement(s string) bool {
	return s != "" && s != "." && s != ".." && filepath.Base(s) == s
}

func executorSecretsDir(executorID string) string {
	if secretsRoot == "" || !pathElement(executorID) {
		return ""
	}
	return filepath.Join(secretsRoot, executorID)
}

func attemptSecretsDir(executorID, attemptID string) string {
	dir := executorSecretsDir(executorID)
	if dir == "" || !pathElement(attemptID) {
		return ""
	}
	return filepath.Join(dir, attemptID)
}

func removeAttemptSecrets(executorID, attemptID string) {
	if dir := attemptSecretsDir(executorID, attemptID); dir != "" {
		_ = os.RemoveAll(dir)
	}
}

func privateDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is no directory", dir)
	}
	return os.Chmod(dir, 0o700)
}

func deliverSecrets(executorID, attemptID string, selector json.RawMessage, delivered map[string]map[string][]byte) ([]containerMount, error) {
	names := selectors.Delivered(selector)
	if len(names) == 0 {
		return nil, nil
	}
	base := attemptSecretsDir(executorID, attemptID)
	if base == "" {
		return nil, errors.New("secrets the daemon delivers are written to a tmpfs, which only a Linux container executor has here")
	}
	for _, dir := range []string{secretsRoot, executorSecretsDir(executorID)} {
		if err := privateDir(dir); err != nil {
			return nil, err
		}
	}
	if err := secretsOnTmpfs(secretsRoot); err != nil {
		return nil, fmt.Errorf("delivered secrets are never written to a disk: %w", err)
	}
	var mounts []containerMount
	for _, name := range names {
		files, ok := delivered[name]
		if !ok || !selectors.ValidSecretName(name) {
			removeAttemptSecrets(executorID, attemptID)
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
			parts := strings.Split(file, "/")
			valid := len(parts) <= 4
			for _, part := range parts {
				valid = valid && pathElement(part)
			}
			if !valid {
				removeAttemptSecrets(executorID, attemptID)
				return nil, fmt.Errorf("secret %s: file name %q", name, file)
			}
			p := filepath.Join(append([]string{dir}, parts...)...)
			if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
				removeAttemptSecrets(executorID, attemptID)
				return nil, err
			}
			if err := os.WriteFile(p, body, 0o400); err != nil {
				removeAttemptSecrets(executorID, attemptID)
				return nil, err
			}
		}
		mounts = append(mounts, containerMount{Source: dir, Path: containerSecrets + "/" + name, ReadOnly: true, Secret: true})
	}
	return mounts, nil
}

func (e *storeWorker) sweepSecrets() {
	dir := executorSecretsDir(e.ID)
	if dir == "" {
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() && !e.attemptRunsHere(entry.Name()) {
			removeAttemptSecrets(e.ID, entry.Name())
		}
	}
}
