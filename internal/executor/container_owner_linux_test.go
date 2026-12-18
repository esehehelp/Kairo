package executor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestAnAgentThatIsNotRootMapsItselfToTheAttemptsUserAndAsksForNoRawLXC(t *testing.T) {
	root := instanceConfig(containerSpec{}, false)
	if !strings.Contains(root["raw.lxc"], "tmpfs dev/shm tmpfs") || root["raw.idmap"] != "" {
		t.Fatalf("a root agent's container: %v", root)
	}
	if nested := instanceConfig(containerSpec{Owner: &containerOwner{UID: 960, GID: 960}}, true); nested["security.privileged"] != "false" {
		t.Fatalf("an agent that is not root, itself in a user namespace, asked for a privileged container: %v", nested)
	}
	same := instanceConfig(containerSpec{Owner: &containerOwner{UID: 960, GID: 960}}, false)
	if same["raw.idmap"] != "both 960 1000" || same["raw.lxc"] != "" || same["security.privileged"] != "false" {
		t.Fatalf("an agent of uid and gid 960: %v", same)
	}
	apart := instanceConfig(containerSpec{Owner: &containerOwner{UID: 960, GID: 961}}, false)
	if apart["raw.idmap"] != "uid 960 1000\ngid 961 1000" {
		t.Fatalf("an agent of uid 960 and gid 961: %q", apart["raw.idmap"])
	}
}

func TestAnAgentThatIsNotRootReadsNoIDMapAndChownsNothingItHandsTheContainer(t *testing.T) {
	previous := incusCommand
	t.Cleanup(func() { incusCommand = previous })
	var asked []string
	incusCommand = func(_ context.Context, stdin []byte, args ...string) ([]byte, error) {
		asked = append(asked, args[0])
		if args[0] == "remote" {
			return []byte(`{"kairo-docker-io":{"Addr":"https://docker.io","Protocol":"oci"}}`), nil
		}
		return nil, nil
	}
	work := t.TempDir()
	spec := containerSpec{Instance: "kairo-t-att-1", Image: "docker.io/library/python@sha256:5e2bdb1b0d542d5039cffb8181c65930093949194a65c365dfb1b0fe13a4fa5b",
		Mounts: []containerMount{{Source: work, Path: containerRoot + "/scratch"}}, Owner: &containerOwner{UID: 960, GID: 960}}
	code, err := runInstance(context.Background(), spec, t.Logf, func() {}, func() bool { return false })
	if err != nil || code != exitStoppedBeforeStart {
		t.Fatalf("%d %v", code, err)
	}
	for _, a := range asked {
		if a == "query" {
			t.Fatalf("the instance's id map was read: %q", asked)
		}
	}
}

func TestAGPUIsHandedAsAGPUDeviceByItsPCIAddressToAContainerOfAnAgentThatIsNotRoot(t *testing.T) {
	proc := t.TempDir()
	for pci, info := range map[string]string{"0000:01:00.0": "GPU UUID: GPU-aaa\nDevice Minor: 0\n", "0000:02:00.0": "Model: x\nGPU UUID: GPU-bbb\nDevice Minor: 1\n"} {
		dir := filepath.Join(proc, "driver/nvidia/gpus", pci)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "information"), []byte(info), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	gpus, err := nvidiaGPUsIn(proc)
	if err != nil || gpus["GPU-bbb"] != (nvidiaGPU{minor: "1", pci: "0000:02:00.0"}) || len(gpus) != 2 {
		t.Fatalf("%+v %v", gpus, err)
	}
	asGPU, err := gpuNodeDevices([]string{"GPU-bbb"}, gpus, true)
	if d := asGPU["kairo-gpu-0"]; err != nil || d["type"] != "gpu" || d["gputype"] != "physical" || d["pci"] != "0000:02:00.0" || d["mode"] != "0666" {
		t.Fatalf("as a gpu device: %v %v", asGPU, err)
	}
	asChar, err := gpuNodeDevices([]string{"GPU-aaa"}, gpus, false)
	if d := asChar["kairo-gpu-0"]; err != nil || d["type"] != "unix-char" || d["source"] != "/dev/nvidia0" {
		t.Fatalf("as a character device: %v %v", asChar, err)
	}
	if _, err := gpuNodeDevices([]string{"GPU-ccc"}, gpus, true); err == nil {
		t.Fatal("a GPU not on the node handed")
	}
	if _, err := nvidiaGPUsIn(t.TempDir()); err == nil {
		t.Fatal("GPUs read from a node without any")
	}
}

func TestTheContainersSharedMemoryIsATmpfsWithoutSetuidOrDevices(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("mounting needs root")
	}
	dir := filepath.Join(t.TempDir(), "shm")
	if err := mountShm(dir); errors.Is(err, unix.EPERM) {
		t.Skip("root here may not mount:", err)
	} else if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Unmount(dir, unix.MNT_DETACH) })
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil || st.Type != unix.TMPFS_MAGIC || st.Flags&unix.ST_NOSUID == 0 || st.Flags&unix.ST_NODEV == 0 {
		t.Fatalf("%+v %v", st, err)
	}
}
