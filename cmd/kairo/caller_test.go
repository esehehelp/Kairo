package main

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"testing"

	"kairo/internal/processidentity"
)

func TestTheCallersRootIsTheFirstAgentAboveIt(t *testing.T) {
	chain := []processidentity.Process{
		{PID: 1, Name: "kairo.exe", Path: `C:\bin\kairo.exe`},
		{PID: 2, Name: "bash.exe", Path: `C:\Program Files\Git\usr\bin\bash.exe`},
		{PID: 3, Name: "agy.exe", Path: `C:\Users\me\AppData\Local\agy\agy.exe`},
		{PID: 4, Name: "WindowsTerminal.exe"},
		{PID: 5, Name: "explorer.exe"},
	}
	info := describeCaller(append([]processidentity.Process(nil), chain...))
	if info.PID != 1 || info.Root == nil || info.Root.PID != 3 || info.RootKind != "agent" || info.Root.Path == "" {
		t.Fatalf("root of a CLI run by agy: %+v", info)
	}
	if info.Chain[0].Path == "" || info.Chain[1].Path != "" {
		t.Fatalf("only the CLI's own path is kept in the chain: %+v", info.Chain)
	}
	person := describeCaller([]processidentity.Process{{PID: 1, Name: "kairo.exe"}, {PID: 2, Name: "pwsh.exe"}, {PID: 4, Name: "WindowsTerminal.exe"}, {PID: 5, Name: "explorer.exe"}})
	if person.Root == nil || person.Root.Name != "WindowsTerminal.exe" || person.RootKind != "outermost" {
		t.Fatalf("root of a CLI run in a terminal: %+v", person)
	}
}

func TestEveryRequestCarriesItsCaller(t *testing.T) {
	h := http.Header{}
	setKairoHeaders(h, "kairo_admin_x")
	body, err := base64.RawURLEncoding.DecodeString(h.Get(callerHeader))
	if err != nil {
		t.Fatal(err)
	}
	var info callerInfo
	if err := json.Unmarshal(body, &info); err != nil || info.PID == 0 || len(info.Chain) == 0 {
		t.Fatalf("caller sent: %s %v", body, err)
	}
}
