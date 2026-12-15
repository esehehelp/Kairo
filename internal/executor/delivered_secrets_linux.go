package executor

import (
	"fmt"

	"golang.org/x/sys/unix"
)

var secretsRoot = "/run/kairo/secrets"

var secretsOnTmpfs = func(dir string) error {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return err
	}
	if st.Type != unix.TMPFS_MAGIC {
		return fmt.Errorf("%s is not on a tmpfs", dir)
	}
	return nil
}
