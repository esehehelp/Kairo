package dbcheck

import (
	"bytes"
	"syscall"
)

const readBlock = PageSize * 256

func zeroPagesOf(path string) ([]int64, int64, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_DIRECT|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, 0, err
	}
	defer syscall.Close(fd)
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return nil, 0, err
	}
	if st.Size%PageSize != 0 {
		return nil, 0, nil
	}
	buf, err := syscall.Mmap(-1, 0, readBlock, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		return nil, 0, err
	}
	defer syscall.Munmap(buf)
	zero := make([]byte, PageSize)
	var zeros []int64
	for offset := int64(0); offset < st.Size; {
		n, err := syscall.Pread(fd, buf, offset)
		if err != nil {
			return nil, 0, err
		}
		if n <= 0 {
			break
		}
		for i := 0; i+PageSize <= n; i += PageSize {
			if bytes.Equal(buf[i:i+PageSize], zero) {
				zeros = append(zeros, (offset+int64(i))/PageSize)
			}
		}
		offset += int64(n)
	}
	return zeros, st.Size / PageSize, nil
}
