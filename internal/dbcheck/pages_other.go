//go:build !linux

package dbcheck

import "errors"

func zeroPagesOf(string) ([]int64, int64, error) {
	return nil, 0, errors.New("a database's pages are read past the page cache on Linux only")
}
