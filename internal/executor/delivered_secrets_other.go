//go:build !linux

package executor

import (
	"errors"
	"log/slog"
	"os"
)

var secretsRoot = ""

const secretNoFollow = 0

var secretsOnTmpfs = func(*os.File) error { return errors.New("no tmpfs here") }

func secretsDirOwned(*os.File) error { return nil }

func ensureSecretsMount(*slog.Logger) {}

func lockSecretsFile(bool) (func(), error) { return func() {}, nil }

func entryMountID(*os.Root, string) (uint64, error) { return 0, nil }
