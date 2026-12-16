package executor

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"kairo/internal/store/selectors"
)

func pathElement(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.ContainsAny(s, "/\\\x00") && filepath.Base(s) == s
}

func executorSecretsDir(executorID string) string {
	if secretsRoot == "" || !pathElement(executorID) {
		return ""
	}
	return filepath.Join(secretsRoot, executorID)
}

func attemptSecretsDir(executorID, attemptID string) string {
	dir := executorSecretsDir(executorID)
	if dir == "" || !validScratchID(attemptID) {
		return ""
	}
	return filepath.Join(dir, attemptID)
}

var secretsLock sync.RWMutex

var secretsMountChecked = func() {}

var mountIDOf = entryMountID

func changeSecretsMount(change func(inUse bool, err error)) {
	secretsLock.Lock()
	defer secretsLock.Unlock()
	unlock, err := lockSecretsFile(true)
	if err != nil {
		change(false, err)
		return
	}
	defer unlock()
	inUse, err := secretsInUse(secretsRoot)
	secretsMountChecked()
	change(inUse, err)
}

func removeAttemptSecrets(executorID, attemptID string) error {
	if attemptSecretsDir(executorID, attemptID) == "" {
		return nil
	}
	secretsLock.RLock()
	defer secretsLock.RUnlock()
	unlock, err := lockSecretsFile(false)
	if err != nil {
		return fmt.Errorf("secrets of attempt %s not removed: %w", attemptID, err)
	}
	defer unlock()
	return removeAttemptSecretsLocked(executorID, attemptID)
}

func removeAttemptSecretsLocked(executorID, attemptID string) error {
	path := attemptSecretsDir(executorID, attemptID)
	if path == "" {
		return nil
	}
	dir, err := openDirPath(executorSecretsDir(executorID), false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("secrets of attempt %s not removed: %w", attemptID, err)
	}
	defer dir.Close()
	if _, err = dir.Lstat(attemptID); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	mounted, err := mountsUnderFn(path)
	if err != nil {
		return fmt.Errorf("secrets of attempt %s not removed: %w", attemptID, err)
	}
	if len(mounted) > 0 {
		return fmt.Errorf("secrets of attempt %s not removed: %s is mounted there", attemptID, strings.Join(mounted, ", "))
	}
	mount, err := mountIDOf(dir, ".")
	if err != nil {
		return fmt.Errorf("secrets of attempt %s not removed: %w", attemptID, err)
	}
	if err = removeOnOneMount(dir, attemptID, mount); err != nil {
		return fmt.Errorf("secrets of attempt %s not removed: %w", attemptID, err)
	}
	return nil
}

func removeOnOneMount(parent *os.Root, name string, mount uint64) error {
	fi, err := parent.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if id, err := mountIDOf(parent, name); err != nil {
		return err
	} else if id != mount {
		return fmt.Errorf("%s is on another mount", filepath.Join(parent.Name(), name))
	}
	if fi.IsDir() && !isLink(fi) {
		sub, err := openPlainDir(parent, name)
		if err != nil {
			return err
		}
		f, err := sub.Open(".")
		var names []string
		if err == nil {
			names, err = f.Readdirnames(-1)
			f.Close()
		}
		for _, n := range names {
			if err != nil {
				break
			}
			err = removeOnOneMount(sub, n, mount)
		}
		sub.Close()
		if err != nil {
			return err
		}
	}
	return parent.Remove(name)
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

func deliverSecrets(executorID, attemptID string, selector json.RawMessage, delivered map[string]map[string][]byte) (mounts []containerMount, err error) {
	names := selectors.Delivered(selector)
	if len(names) == 0 {
		return nil, nil
	}
	secretsLock.RLock()
	defer secretsLock.RUnlock()
	unlockFile, err := lockSecretsFile(false)
	if err != nil {
		return nil, fmt.Errorf("secrets not delivered: %w", err)
	}
	defer unlockFile()
	if secretsRoot == "" {
		return nil, errors.New("secrets the daemon delivers are written to a tmpfs, which only a Linux container executor has here")
	}
	base := attemptSecretsDir(executorID, attemptID)
	if base == "" {
		return nil, fmt.Errorf("executor %q or attempt %q cannot name a secrets directory", executorID, attemptID)
	}
	for _, dir := range []string{secretsRoot, executorSecretsDir(executorID)} {
		if err := privateDir(dir); err != nil {
			return nil, err
		}
	}
	parent, err := openDirPath(executorSecretsDir(executorID), false)
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	if err = parent.Mkdir(attemptID, 0o700); errors.Is(err, fs.ErrExist) {
		if err = removeAttemptSecretsLocked(executorID, attemptID); err != nil {
			return nil, err
		}
		err = parent.Mkdir(attemptID, 0o700)
	}
	if err != nil {
		return nil, fmt.Errorf("secrets directory of attempt %s: %w", attemptID, err)
	}
	defer func() {
		if err != nil {
			mounts = nil
			if cleanup := removeAttemptSecretsLocked(executorID, attemptID); cleanup != nil {
				err = errors.Join(err, cleanup)
			}
		}
	}()
	att, err := openPlainDir(parent, attemptID)
	if err != nil {
		return nil, err
	}
	defer att.Close()
	here, err := att.Open(".")
	if err != nil {
		return nil, err
	}
	defer here.Close()
	if err = secretsDirOwned(here); err != nil {
		return nil, fmt.Errorf("secrets directory of attempt %s: %w", attemptID, err)
	}
	if err = secretsOnTmpfs(here); err != nil {
		return nil, fmt.Errorf("delivered secrets are never written to a disk: %w", err)
	}
	for _, name := range names {
		files, ok := delivered[name]
		if !ok || !selectors.ValidSecretName(name) {
			return nil, fmt.Errorf("secret %s was not delivered with the launch", name)
		}
		if err = writeSecret(att, name, files); err != nil {
			return nil, err
		}
		mounts = append(mounts, containerMount{Source: filepath.Join(base, name), Path: containerSecrets + "/" + name, ReadOnly: true, Secret: true})
	}
	return mounts, nil
}

func writeSecret(att *os.Root, name string, files map[string][]byte) error {
	if err := att.Mkdir(name, 0o700); err != nil {
		return fmt.Errorf("secret %s: %w", name, err)
	}
	dir, err := openPlainDir(att, name)
	if err != nil {
		return fmt.Errorf("secret %s: %w", name, err)
	}
	defer dir.Close()
	for file, body := range files {
		parts := strings.Split(file, "/")
		valid := len(parts) <= 4
		for _, part := range parts {
			valid = valid && pathElement(part)
		}
		if !valid {
			return fmt.Errorf("secret %s: file name %q", name, file)
		}
		if err := writeSecretFile(dir, parts, body); err != nil {
			return fmt.Errorf("secret %s: file %s: %w", name, file, err)
		}
	}
	return nil
}

func writeSecretFile(dir *os.Root, parts []string, body []byte) error {
	cur := dir
	for _, part := range parts[:len(parts)-1] {
		if err := cur.Mkdir(part, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
		next, err := openPlainDir(cur, part)
		if cur != dir {
			cur.Close()
		}
		if err != nil {
			return err
		}
		cur = next
	}
	if cur != dir {
		defer cur.Close()
	}
	f, err := cur.OpenFile(parts[len(parts)-1], os.O_WRONLY|os.O_CREATE|os.O_EXCL|secretNoFollow, 0o400)
	if err != nil {
		return err
	}
	_, err = f.Write(body)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (e *storeWorker) sweepSecrets() {
	dir := executorSecretsDir(e.ID)
	if dir == "" {
		return
	}
	defer ensureSecretsMount(e.Logger)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !e.attemptRunsHere(entry.Name()) {
			if err := removeAttemptSecrets(e.ID, entry.Name()); err != nil {
				e.Logger.Warn("secrets of an attempt no longer here not removed", "executor_id", e.ID, "attempt_id", entry.Name(), "error", err)
			}
		}
	}
}
