package executor

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"time"

	"kairo/internal/store"
)

const (
	harnessWorker = "__test-harness-worker"
	harnessSleep  = "__test-harness-sleep"
)

func runHarnessHelper(args []string) {
	if len(args) < 2 {
		return
	}
	switch args[1] {
	case harnessWorker:
		os.Exit(harnessWork())
	case harnessSleep:
		beat := ""
		if len(args) > 2 {
			beat = args[2]
		}
		for deadline := time.Now().Add(2 * time.Minute); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
			if beat != "" {
				if os.WriteFile(beat+".next", []byte(strconv.Itoa(os.Getpid())+" "+time.Now().UTC().Format(time.RFC3339Nano)), 0o600) == nil {
					_ = os.Rename(beat+".next", beat)
				}
			}
		}
		os.Exit(0)
	}
}

func harnessWork() int {
	if os.Getenv("KAIRO_CONTINUATION_REF") != "" {
		return 0
	}
	api, token := os.Getenv("KAIRO_API_URL"), os.Getenv("KAIRO_ATTEMPT_TOKEN")
	call := func(method, path string, body any) (*http.Response, error) {
		var payload []byte
		if body != nil {
			payload, _ = json.Marshal(body)
		}
		req, err := http.NewRequest(method, api+path, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		return http.DefaultClient.Do(req)
	}
	for deadline := time.Now().Add(2 * time.Minute); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		resp, err := call(http.MethodGet, "/api/worker/commands", nil)
		if err != nil {
			continue
		}
		var polled struct {
			Commands []store.Command `json:"commands"`
		}
		err = json.NewDecoder(resp.Body).Decode(&polled)
		resp.Body.Close()
		if err != nil {
			continue
		}
		for _, c := range polled.Commands {
			if c.Kind != "suspend" {
				continue
			}
			for _, phase := range []string{"accepted", "checkpointing"} {
				if resp, err := call(http.MethodPost, "/api/worker/commands/"+c.ID+"/acks", map[string]any{"phase": phase}); err == nil {
					resp.Body.Close()
				}
			}
			resp, err := call(http.MethodPost, "/api/worker/commands/"+c.ID+"/acks", map[string]any{"phase": "checkpointed", "payload": map[string]string{"continuation_ref": "/kairo/output/ckpt/" + os.Getenv("KAIRO_ATTEMPT_ID")}})
			if err != nil {
				return 3
			}
			resp.Body.Close()
			return 75
		}
	}
	return 4
}
