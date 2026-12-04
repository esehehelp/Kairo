package executor

import "os"

func hashUncached(dir *os.Root, name, fullPath string) (string, int64, error) {
	sum, n, _, err := hashUncachedFile(dir, name, fullPath)
	return sum, n, err
}
