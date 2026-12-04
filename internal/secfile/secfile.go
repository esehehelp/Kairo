package secfile

import (
	"errors"
	"io/fs"
)

func RestrictExisting(paths ...string) error {
	for _, path := range paths {
		if err := Restrict(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}
