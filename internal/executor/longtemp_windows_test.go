package executor

import (
	"os"
	"path/filepath"
)

func init() {
	temp := os.TempDir()
	if long, err := filepath.EvalSymlinks(temp); err == nil && long != temp {
		os.Setenv("TMP", long)
		os.Setenv("TEMP", long)
	}
}
