package executor

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func hashUncachedFile(dir *os.Root, name, fullPath string) (string, int64, os.FileInfo, error) {
	fi, err := dir.Lstat(name)
	if err != nil {
		return "", 0, nil, err
	}
	if !fi.Mode().IsRegular() {
		return "", 0, nil, errors.New(fullPath + " is not a regular file")
	}
	f, err := dir.OpenFile(name, os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return "", 0, nil, err
	}
	defer f.Close()
	read, err := f.Stat()
	if err != nil {
		return "", 0, nil, err
	}
	if err = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED); err != nil {
		return "", 0, nil, err
	}
	sum, n, err := hashOf(f)
	return sum, n, read, err
}
