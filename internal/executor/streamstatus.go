package executor

import (
	"encoding/json"
	"os"
	"path/filepath"

	"kairo/internal/loader"
	"kairo/internal/store"
)

const StreamStatusFile = "status.json"

const StreamOrderStateDir = ".kairo-streams"

const streamStatusLimit = 1 << 20

func (e *Local) streamStatuses(attemptID string) []store.AttemptStream {
	dir := filepath.Join(e.containerDir(attemptID), "run", "streams")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var out []store.AttemptStream
	for _, d := range entries {
		if !d.IsDir() {
			continue
		}
		body, err := readRegular(filepath.Join(dir, d.Name(), StreamStatusFile), streamStatusLimit)
		var st loader.Status
		if err != nil || json.Unmarshal(body, &st) != nil {
			continue
		}
		out = append(out, store.AttemptStream{Stream: d.Name(), Status: st})
	}
	return out
}
