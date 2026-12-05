package executor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"kairo/internal/store"
	"kairo/internal/thinpool"
)

func TestTranslatePaths(t *testing.T) {
	paths := map[string]string{
		"/srv/store/scratch/att_1":       "/kairo/scratch",
		"/srv/store/outputs/exe_1":       "/kairo/output",
		"/srv/store/outputs/exe_1-inner": "/kairo/inputs/inner",
		"/srv/store/cache/p":             "/kairo/cache",
	}
	got := translatePaths([]string{
		"KAIRO_SCRATCH=/srv/store/scratch/att_1",
		"KAIRO_CONTINUATION_REF=/srv/store/outputs/exe_1/ckpt/step_10.pt",
		"KAIRO_INPUT_INNER=/srv/store/outputs/exe_1-inner",
		"KAIRO_CACHE_DIR=/srv/store/cache/p/",
		"X=/srv/store/cache/p/torch",
		"OTHER=/srv/store/outputs/exe_10",
		"PLAIN=value",
	}, paths)
	want := []string{
		"KAIRO_SCRATCH=/kairo/scratch",
		"KAIRO_CONTINUATION_REF=/kairo/output/ckpt/step_10.pt",
		"KAIRO_INPUT_INNER=/kairo/inputs/inner",
		"KAIRO_CACHE_DIR=/kairo/cache/",
		"X=/kairo/cache/torch",
		"OTHER=/srv/store/outputs/exe_10",
		"PLAIN=value",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	got = translatePaths([]string{
		`HOME=C:\_kairo-volatile\scratch\att_1\home`,
		`KAIRO_CONTINUATION_REF=C:\_kairo-volatile\outputs\exe_1\ckpt\step_10.pt`,
		"X=C:/_kairo-volatile/scratch/att_1/tmp",
		`KAIRO_SCRATCH=C:\_kairo-volatile\scratch\att_1`,
		`OTHER=C:\_kairo-volatile\scratch\att_10`,
	}, map[string]string{`C:\_kairo-volatile\scratch\att_1`: "/kairo/scratch", `C:\_kairo-volatile\outputs\exe_1`: "/kairo/output"})
	want = []string{
		"HOME=/kairo/scratch/home",
		"KAIRO_CONTINUATION_REF=/kairo/output/ckpt/step_10.pt",
		"X=/kairo/scratch/tmp",
		"KAIRO_SCRATCH=/kairo/scratch",
		`OTHER=C:\_kairo-volatile\scratch\att_10`,
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("Windows: got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestContainerEnv(t *testing.T) {
	image := []string{"PATH=/usr/local/bin:/usr/bin", "LANG=C.UTF-8", "LD_LIBRARY_PATH=/opt/lib", "container=lxc"}
	attempt := []string{"LANG=ja_JP.UTF-8", "KAIRO_ATTEMPT_ID=att_1"}
	got := containerEnv(image, attempt, false)
	if containerEnvValue(got, "LANG") != "ja_JP.UTF-8" || containerEnvValue(got, "PATH") != "/usr/local/bin:/usr/bin" || len(got) != 5 {
		t.Fatalf("env %v", got)
	}
	got = containerEnv(image, attempt, true)
	if containerEnvValue(got, "LD_LIBRARY_PATH") != "/kairo/nvidia/lib:/opt/lib" || containerEnvValue(got, "PATH") != "/usr/local/bin:/usr/bin:/kairo/nvidia/bin" {
		t.Fatalf("gpu env %v", got)
	}
	if got := containerEnv(nil, nil, true); containerEnvValue(got, "LD_LIBRARY_PATH") != "/kairo/nvidia/lib" || !strings.HasSuffix(containerEnvValue(got, "PATH"), ":/kairo/nvidia/bin") {
		t.Fatalf("gpu env without the image's %v", got)
	}
}

func TestContainerLaunchesAreRefusedElsewhere(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	host := NewLocal("host", nil, t.TempDir(), logger)
	host.Kind = "linux"
	launch := &store.Launch{Attempt: store.Attempt{ID: "att_0123"}, Image: "docker.io/library/python@sha256:" + strings.Repeat("a", 64), Argv: []string{"python"}, CWD: "/"}
	if _, err := host.backend().launcher(launch); err == nil || !strings.Contains(err.Error(), "runs no containers") {
		t.Fatalf("a host executor: %v", err)
	}
	ctr := NewLocal("ctr", nil, t.TempDir(), logger)
	ctr.Kind = "incus"
	launch.Image = ""
	if _, err := ctr.containerCommand(launch, containerOptions{runArg: containerRunArg}); err == nil || !strings.Contains(err.Error(), "names no image") {
		t.Fatalf("no image: %v", err)
	}
	if got := containerInstance("att_0123abcd"); got != "kairo-att-0123abcd" {
		t.Fatalf("instance %q", got)
	}
}

func TestFindOCIRemote(t *testing.T) {
	list := `{"images":{"Addrs":["https://images.linuxcontainers.org"],"Protocol":"simplestreams"},
		"kairo-docker-io":{"Addrs":["https://docker.io"],"Protocol":"oci"},
		"docker":{"Addrs":["https://docker.io/"],"Protocol":"oci"},
		"old":{"Addr":"https://ghcr.io","Protocol":"oci"}}`
	for addr, want := range map[string]string{"https://docker.io": "docker", "https://ghcr.io": "old", "https://quay.io": ""} {
		if got, err := findOCIRemote([]byte(list), addr); err != nil || got != want {
			t.Errorf("findOCIRemote(%s) = %q, %v; want %q", addr, got, err, want)
		}
	}
}

func TestAnIncusProbeFindsTheRootDisksPoolFullOrBroken(t *testing.T) {
	answers := map[string]string{
		"/1.0/profiles/default":                `{"devices":{"eth0":{"type":"nic"},"root":{"type":"disk","path":"/","pool":"default"}}}`,
		"/1.0/storage-pools/default":           `{"driver":"lvm","config":{"lvm.vg_name":"pve","lvm.thinpool_name":"data"}}`,
		"/1.0/storage-pools/default/resources": `{"space":{"used":600,"total":1000}}`,
	}
	query := func(_ context.Context, path string) ([]byte, error) {
		body, ok := answers[path]
		if !ok {
			return nil, errors.New("incus query: not found: " + path)
		}
		return []byte(body), nil
	}
	state, stateErr, asked := "", error(nil), ""
	var usage *thinpool.Usage
	health := func(_ context.Context, thin string) (string, *thinpool.Usage, error) {
		asked = thin
		return state, usage, stateErr
	}
	ctx := context.Background()
	if err := incusProbe(ctx, query, health); err != nil || asked != "pve/data" {
		t.Fatalf("a healthy pool: %v (thin pool asked %q)", err, asked)
	}
	state = "out_of_data"
	if err := incusProbe(ctx, query, health); err == nil || !strings.Contains(err.Error(), "pve/data") || !strings.Contains(err.Error(), "out_of_data") {
		t.Fatalf("a thin pool out of data: %v", err)
	}
	state, stateErr = "", errors.New("lvs: not found")
	if err := incusProbe(ctx, query, health); err != nil {
		t.Fatalf("a thin pool whose health is not read is not taken as failing: %v", err)
	}
	stateErr = nil
	usage = &thinpool.Usage{Size: 1000, Data: 94.9, Metadata: 3}
	if err := incusProbe(ctx, query, health); err != nil {
		t.Fatalf("a thin pool below its limits: %v", err)
	}
	for _, u := range []thinpool.Usage{{Size: 1000, Data: 96, Metadata: 3}, {Size: 1000, Data: 40, Metadata: 91}} {
		usage = &u
		if err := incusProbe(ctx, query, health); err == nil || !strings.Contains(err.Error(), "nearly full") || !strings.Contains(err.Error(), "pve/data") {
			t.Fatalf("a thin pool at data %.0f%%, metadata %.0f%%: %v", u.Data, u.Metadata, err)
		}
	}
	usage = nil
	answers["/1.0/storage-pools/default/resources"] = `{"space":{"used":960,"total":1000}}`
	if err := incusProbe(ctx, query, health); err == nil || !strings.Contains(err.Error(), "is full") {
		t.Fatalf("a full pool: %v", err)
	}
	answers["/1.0/storage-pools/default/resources"] = `{"space":{"used":10,"total":1000}}`
	answers["/1.0/storage-pools/default"] = `{"driver":"dir","config":{"source":"/var/lib/incus/storage-pools/default"}}`
	asked = ""
	if err := incusProbe(ctx, query, health); err != nil || asked != "" {
		t.Fatalf("a dir pool: %v (thin pool asked %q)", err, asked)
	}
	answers["/1.0/profiles/default"] = `{"devices":{"eth0":{"type":"nic"}}}`
	if err := incusProbe(ctx, query, health); err == nil || !strings.Contains(err.Error(), "no root disk") {
		t.Fatalf("a profile without a root disk: %v", err)
	}
	delete(answers, "/1.0/profiles/default")
	if err := incusProbe(ctx, query, health); err == nil {
		t.Fatal("an incus that does not answer is taken as working")
	}
}

func TestTheAttemptUserIsNamedInTheImage(t *testing.T) {
	base := "root:x:0:0:root:/root:/bin/bash\nnobody:x:65534:65534:nobody:/nonexistent:/usr/sbin/nologin\n"
	groups := "root:x:0:\nnogroup:x:65534:\n"
	for _, tc := range []struct {
		name, passwd, group, want, wantPasswd, wantGroup string
	}{
		{"none", base, groups, "kairo", "kairo:x:1000:1000:Kairo attempt:/kairo/scratch/home:/bin/sh", "kairo:x:1000:"},
		{"the image's", base + "ubuntu:x:1000:1000:Ubuntu:/home/ubuntu:/bin/bash\n", groups + "ubuntu:x:1000:\n", "ubuntu", "", ""},
		{"its name taken", base + "kairo:x:999:999::/:/bin/sh", groups + "kairo:x:999:", "kairo-attempt",
			"kairo-attempt:x:1000:1000:Kairo attempt:/kairo/scratch/home:/bin/sh", "kairo-attempt:x:1000:"},
		{"no files", "", "", "kairo", "kairo:x:1000:1000:Kairo attempt:/kairo/scratch/home:/bin/sh", "kairo:x:1000:"},
	} {
		name, passwd, group := attemptAccount(tc.passwd, tc.group)
		if name != tc.want || passwd != tc.wantPasswd || group != tc.wantGroup {
			t.Errorf("%s: %q %q %q", tc.name, name, passwd, group)
		}
	}
}

func TestStreamStagesRunWhereTheCheckpointsRan(t *testing.T) {
	program, stages := &store.LaunchSource{ID: "src_new"}, &store.LaunchSource{ID: "src_old"}
	streams := []store.LaunchStream{{Name: "mix"}}
	for _, c := range []struct {
		launch store.Launch
		want   *store.LaunchSource
	}{
		{store.Launch{Source: program, StreamSource: stages, Streams: streams}, stages},
		{store.Launch{StreamSource: stages, Streams: streams}, stages},
		{store.Launch{Source: program, StreamSource: &store.LaunchSource{ID: "src_new"}, Streams: streams}, nil},
		{store.Launch{Source: program, StreamSource: stages}, nil},
		{store.Launch{Source: program, Streams: streams}, nil},
	} {
		if got := streamSourceOf(&c.launch); got != c.want {
			t.Fatalf("%+v: %+v, want %+v", c.launch, got, c.want)
		}
	}
	env := []string{"KAIRO_SOURCE_DIR=/kairo/src", "KAIRO_SOURCE_ID=src_new", "PATH=/usr/bin"}
	dir, got := stagePlace(containerSpec{CWD: "/kairo/src/train"}, env)
	if dir != "/kairo/src/train" || strings.Join(got, " ") != strings.Join(env, " ") {
		t.Fatalf("with the argv: %s %v", dir, got)
	}
	dir, got = stagePlace(containerSpec{CWD: "/kairo/src/train", StreamCWD: "/kairo/stream-src/train", StreamSource: "src_old"}, env)
	if dir != "/kairo/stream-src/train" || !slices.Contains(got, "KAIRO_SOURCE_DIR=/kairo/stream-src") || !slices.Contains(got, "KAIRO_SOURCE_ID=src_old") ||
		!slices.Contains(got, "PATH=/usr/bin") || slices.Contains(got, "KAIRO_SOURCE_DIR=/kairo/src") {
		t.Fatalf("where the checkpoint's ran: %s %v", dir, got)
	}
	if env[0] != "KAIRO_SOURCE_DIR=/kairo/src" {
		t.Fatalf("the argv's environment changed: %v", env)
	}
}
