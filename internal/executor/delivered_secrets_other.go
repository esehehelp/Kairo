//go:build !linux

package executor

import "errors"

var secretsRoot = ""

var secretsOnTmpfs = func(string) error { return errors.New("no tmpfs here") }
