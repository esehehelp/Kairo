package executor

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"debug/elf"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"kairo/internal/imageref"
	"kairo/internal/incusproject"
	"kairo/internal/thinpool"
)

func runContainerHelpers(args []string) {
	if len(args) < 3 {
		return
	}
	if args[1] == containerInitArg {
		os.Exit(containerInit(args[2]))
	}
	runOCIHelper(args)
}

var incusCommand = func(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
	limit := incusCallTimeout
	if args[0] == "init" {
		limit = incusInitTimeout
	}
	ctx, cancel := withDefaultTimeout(ctx, limit)
	defer cancel()
	out, stderr, err := incusExec(ctx, stdin, incusproject.Args(incusproject.Name, args)...)
	if err != nil {
		if ctx.Err() != nil {
			err = fmt.Errorf("%w (%w)", err, context.Cause(ctx))
		}
		return out, fmt.Errorf("incus %s: %w: %s", strings.Join(args[:min(2, len(args))], " "), err, stderr)
	}
	return out, nil
}

var incusExec = func(ctx context.Context, stdin []byte, args ...string) ([]byte, string, error) {
	cmd := boundCommand(ctx, "incus", args...)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	err := cmd.Run()
	return out.Bytes(), strings.TrimSpace(stderr.String()), err
}

func incusNotFound(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "not found")
}

type incusRuntime struct{}

func (incusRuntime) run(ctx context.Context, spec containerSpec, logf func(string, ...any), starting func(string) bool) (string, int, error) {
	handle := ""
	exit, err := runInstance(ctx, spec, logf, func() { handle = spec.Instance }, func() bool { return starting(spec.Instance) })
	return handle, exit, err
}

func (incusRuntime) probe(ctx context.Context) error {
	return incusProbe(ctx, func(ctx context.Context, path string) ([]byte, error) {
		return incusCommand(ctx, nil, "query", path)
	}, func(ctx context.Context, thin string) (string, *thinpool.Usage, error) {
		state, err := thinpool.Health(ctx, thin)
		if err != nil || state != "" {
			return state, nil, err
		}
		u, err := thinpool.Read(ctx, thin)
		if err != nil {
			return "", nil, nil
		}
		return "", &u, nil
	})
}

func (incusRuntime) stop(ctx context.Context, name string) error {
	_, err := incusCommand(ctx, nil, "stop", name, "--timeout", strconv.Itoa(wslcStopSeconds))
	return err
}

func (incusRuntime) kill(ctx context.Context, name string) error {
	if _, err := incusCommand(ctx, nil, "stop", name, "--force"); err != nil && !incusNotFound(err) {
		return err
	}
	return nil
}

func (incusRuntime) stats(ctx context.Context, name string) (usageSample, error) {
	out, err := incusCommand(ctx, nil, "query", "/1.0/instances/"+name+"/state")
	if err != nil {
		return usageSample{}, err
	}
	return incusUsage(out)
}

func (incusRuntime) remove(ctx context.Context, name string) error {
	if _, err := incusCommand(ctx, nil, "delete", "--force", name); err != nil && !incusNotFound(err) {
		return err
	}
	return nil
}

func (incusRuntime) containers(ctx context.Context) ([]ociContainer, error) {
	out, err := incusCommand(ctx, nil, "list", "--format", "json")
	if err != nil {
		return nil, err
	}
	var instances []struct {
		Name   string `json:"name"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(out, &instances); err != nil {
		return nil, err
	}
	var list []ociContainer
	for _, in := range instances {
		if id, ok := attemptOfInstance(in.Name); ok {
			list = append(list, ociContainer{attempt: id, running: in.Status != "Stopped", handle: in.Name})
		}
	}
	return list, nil
}

func runInstance(ctx context.Context, spec containerSpec, logf func(string, ...any), made func(), starting func() bool) (int, error) {
	ref, err := imageref.ParsePinned(spec.Image)
	if err != nil {
		return shimNotStarted, err
	}
	remote, err := ociRemote(ctx, ref.Registry)
	if err != nil {
		return shimNotStarted, err
	}
	nested := inUserNamespace()
	devices := map[string]map[string]string{}
	for i, m := range spec.Mounts {
		devices[fmt.Sprintf("kairo-%d", i)] = map[string]string{"type": "disk", "source": m.Source, "path": m.Path, "readonly": strconv.FormatBool(m.ReadOnly)}
	}
	if len(spec.GPUs) > 0 {
		gpus, driver, err := gpuDevices(spec.GPUs, spec.DriverRoot, spec.Owner != nil)
		if err != nil {
			return shimNotStarted, err
		}
		for name, d := range gpus {
			devices[name] = d
		}
		devices["kairo-nvidia"] = map[string]string{"type": "disk", "source": driver, "path": containerNVIDIA, "readonly": "true"}
	}

	if spec.Pool != "" {
		devices["root"] = map[string]string{"type": "disk", "path": "/", "pool": spec.Pool}
	}
	if g := spec.Gang; g != nil {
		devices["kairo-gang"] = map[string]string{"type": "nic", "nictype": "bridged", "parent": g.Device, "mtu": strconv.Itoa(g.MTU), "name": gangNIC}
	}
	if s := spec.Service; s != nil {
		devices["kairo-service"] = map[string]string{"type": "nic", "nictype": "bridged", "parent": s.Device, "mtu": strconv.Itoa(s.MTU), "name": serviceNIC}
		if s.Gateway != "" {
			devices["eth0"] = map[string]string{"type": "none"}
		}
	}
	for name, d := range portDevices(spec.Ports) {
		devices[name] = d
	}
	body, err := json.Marshal(map[string]any{"config": instanceConfig(spec, nested), "devices": devices})
	if err != nil {
		return shimNotStarted, err
	}
	logf("instance %s of %s", spec.Instance, spec.Image)
	if _, err := incusCommand(ctx, body, "init", remote+":"+ref.Repository+"@"+ref.Digest, spec.Instance, "--quiet"); err != nil {
		return shimNotStarted, poolTooSmall(err)
	}
	made()
	for _, m := range spec.Mounts {
		if m.Secret && nested && spec.Owner == nil {
			if err := chownTree(m.Source, toAttemptUserHere); err != nil {
				return shimNotStarted, fmt.Errorf("hand secret %s to the container: %w", m.Path, err)
			}
		}
	}
	if !nested && spec.Owner == nil {
		ids, err := instanceIDMap(ctx, spec.Instance)
		if err != nil {
			return shimNotStarted, err
		}
		for _, m := range spec.Mounts {
			if m.Secret {
				if err := chownTree(m.Source, ids.toAttemptUser); err != nil {
					return shimNotStarted, fmt.Errorf("hand secret %s to the container: %w", m.Path, err)
				}
				continue
			}
			if !m.ReadOnly {
				to := ids.toAttemptUser
				if m.Path == containerRunDir {
					to = ids.toContainerRoot
				}
				if err := chownTree(m.Source, to); err != nil {
					return shimNotStarted, fmt.Errorf("hand %s to the container: %w", m.Source, err)
				}
			}
		}
	}
	if !starting() {
		logf("asked to stop before %s started: not started", spec.Instance)
		return exitStoppedBeforeStart, nil
	}
	if _, err := incusCommand(ctx, nil, "start", spec.Instance); err != nil {
		return shimNotStarted, err
	}
	warned, failures := false, 0
	for {
		st, err := instanceState(ctx, spec.Instance)
		if incusNotFound(err) {
			break
		}
		if err != nil {
			failures++
		} else {
			failures = 0
		}
		if failures >= 30 && !warned {
			logf("state of %s not read: %v", spec.Instance, err)
			warned = true
		}
		if failures >= instanceUnreadLimit {
			logf("state of %s not read for %d tries: taken as gone", spec.Instance, failures)
			return -1, fmt.Errorf("state of %s not read: %w", spec.Instance, err)
		}
		if err == nil && st.Status == "Stopped" {
			break
		}
		time.Sleep(time.Second)
	}
	code, ok := readExitFile(filepath.Join(spec.RunDir, "exit"))
	if !ok {
		logf("the container stopped without writing its exit")
		return -1, nil
	}
	return code, nil
}

func instanceConfig(spec containerSpec, nested bool) map[string]string {
	config := map[string]string{
		"security.privileged": strconv.FormatBool(nested && spec.Owner == nil),
		"oci.entrypoint":      containerRoot + "/bin/kairo " + containerInitArg + " " + containerSpecIn,
		"boot.autostart":      "false",
	}
	if o := spec.Owner; o != nil {
		config["raw.idmap"] = ownerIDMap(*o)
	} else {
		config["raw.lxc"] = "lxc.mount.entry = tmpfs dev/shm tmpfs rw,nosuid,nodev,size=" + containerShm + ",create=dir 0 0"
	}
	return config
}

func ownerIDMap(o containerOwner) string {
	if o.UID == o.GID && containerUID == containerGID {
		return fmt.Sprintf("both %d %d", o.UID, containerUID)
	}
	return fmt.Sprintf("uid %d %d\ngid %d %d", o.UID, containerUID, o.GID, containerGID)
}

func mountShm(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return unix.Mount("tmpfs", dir, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "mode=1777,size="+containerShm)
}

type idMap struct {
	uid, gid       uint32
	uidLen, gidLen uint32
}

func (m idMap) ownsUID(id uint32) bool { return id >= m.uid && id-m.uid < m.uidLen }
func (m idMap) ownsGID(id uint32) bool { return id >= m.gid && id-m.gid < m.gidLen }

func instanceIDMap(ctx context.Context, instance string) (idMap, error) {
	out, err := incusCommand(ctx, nil, "query", "/1.0/instances/"+instance)
	if err != nil {
		return idMap{}, err
	}
	var inst struct {
		Config map[string]string `json:"config"`
	}
	if err := json.Unmarshal(out, &inst); err != nil {
		return idMap{}, err
	}
	var entries []struct {
		Isuid  bool   `json:"Isuid"`
		Isgid  bool   `json:"Isgid"`
		Hostid uint32 `json:"Hostid"`
		Nsid   uint32 `json:"Nsid"`
		Range  uint32 `json:"Maprange"`
	}
	if err := json.Unmarshal([]byte(inst.Config["volatile.idmap.next"]), &entries); err != nil {
		return idMap{}, fmt.Errorf("instance %s: id map: %w", instance, err)
	}
	var m idMap
	for _, e := range entries {
		if e.Nsid != 0 || e.Range == 0 {
			continue
		}
		if e.Isuid && m.uidLen == 0 {
			m.uid, m.uidLen = e.Hostid, e.Range
		}
		if e.Isgid && m.gidLen == 0 {
			m.gid, m.gidLen = e.Hostid, e.Range
		}
	}
	if m.uidLen <= containerUID || m.gidLen <= containerGID {
		return idMap{}, fmt.Errorf("instance %s: no map of its root's and its attempt user's uid and gid", instance)
	}
	return m, nil
}

func ownerKept(p string) (bool, string) {
	return ownerKeptBy(p, func(p string) error {
		return unix.Fchownat(unix.AT_FDCWD, p, containerUID, containerGID, unix.AT_SYMLINK_NOFOLLOW)
	}, func(p string) (uint32, uint32, error) {
		var st unix.Stat_t
		err := unix.Stat(p, &st)
		return st.Uid, st.Gid, err
	})
}

func ownerKeptBy(p string, give func(string) error, owner func(string) (uint32, uint32, error)) (bool, string) {
	if give(p) != nil {
		return true, ""
	}
	uid, gid, err := owner(p)
	if err != nil || uid == containerUID && gid == containerGID {
		return true, ""
	}
	return false, fmt.Sprintf("still %d:%d after it was given", uid, gid)
}

func chownTree(root string, to ownerFor) error {
	var lst unix.Stat_t
	if err := unix.Lstat(root, &lst); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return &os.PathError{Op: "stat", Path: root, Err: err}
	}
	if lst.Mode&unix.S_IFMT != unix.S_IFDIR {
		if err := hand(lst, to, func(uid, gid int) error {
			return unix.Fchownat(unix.AT_FDCWD, root, uid, gid, unix.AT_SYMLINK_NOFOLLOW)
		}); err != nil {
			return &os.PathError{Op: "chown", Path: root, Err: err}
		}
		return nil
	}
	fd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return &os.PathError{Op: "open", Path: root, Err: err}
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return &os.PathError{Op: "stat", Path: root, Err: err}
	}
	if err := hand(st, to, func(uid, gid int) error { return unix.Fchown(fd, uid, gid) }); err != nil {
		_ = unix.Close(fd)
		return &os.PathError{Op: "chown", Path: root, Err: err}
	}
	if uid, gid := to(st); uid != -1 || gid != -1 {
		var after unix.Stat_t
		if err := unix.Fstat(fd, &after); err == nil && after.Uid == st.Uid && after.Gid == st.Gid {
			_ = unix.Close(fd)
			return nil
		}
	}
	return chownDir(fd, root, to)
}

func chownDir(fd int, dir string, to ownerFor) error {
	f := os.NewFile(uintptr(fd), dir)
	defer f.Close()
	names, err := f.Readdirnames(-1)
	if err != nil {
		return err
	}
	for _, name := range names {
		p := filepath.Join(dir, name)
		var st unix.Stat_t
		if err := unix.Fstatat(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if errors.Is(err, unix.ENOENT) {
				continue
			}
			return &os.PathError{Op: "stat", Path: p, Err: err}
		}
		if err := hand(st, to, func(uid, gid int) error { return unix.Fchownat(fd, name, uid, gid, unix.AT_SYMLINK_NOFOLLOW) }); err != nil && !errors.Is(err, unix.ENOENT) {
			return &os.PathError{Op: "chown", Path: p, Err: err}
		}
		if st.Mode&unix.S_IFMT != unix.S_IFDIR {
			continue
		}
		child, err := unix.Openat(fd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
				continue
			}
			return &os.PathError{Op: "open", Path: p, Err: err}
		}
		if err := chownDir(child, p, to); err != nil {
			return err
		}
	}
	return nil
}

type ownerFor func(st unix.Stat_t) (uid, gid int)

func hand(st unix.Stat_t, to ownerFor, chown func(uid, gid int) error) error {
	uid, gid := to(st)
	if uid == -1 && gid == -1 {
		return nil
	}
	return chown(uid, gid)
}

func (m idMap) toAttemptUser(st unix.Stat_t) (int, int) {
	uid, gid := -1, -1
	if st.Uid != m.uid+containerUID {
		uid = int(m.uid + containerUID)
	}
	if st.Gid != m.gid+containerGID {
		gid = int(m.gid + containerGID)
	}
	return uid, gid
}

func toRootHere(st unix.Stat_t) (int, int) {
	uid, gid := -1, -1
	if st.Uid != 0 {
		uid = 0
	}
	if st.Gid != 0 {
		gid = 0
	}
	return uid, gid
}

func (m idMap) toContainerRoot(st unix.Stat_t) (int, int) {
	uid, gid := -1, -1
	if st.Uid != m.uid {
		uid = int(m.uid)
	}
	if st.Gid != m.gid {
		gid = int(m.gid)
	}
	return uid, gid
}

func toAttemptUserHere(st unix.Stat_t) (int, int) {
	uid, gid := -1, -1
	if st.Uid != containerUID {
		uid = containerUID
	}
	if st.Gid != containerGID {
		gid = containerGID
	}
	return uid, gid
}

func cgroupController(name string) bool {
	b, err := os.ReadFile("/sys/fs/cgroup/cgroup.subtree_control")
	return err == nil && slices.Contains(strings.Fields(string(b)), name)
}

func inUserNamespace() bool {
	b, err := os.ReadFile("/proc/self/uid_map")
	if err != nil {
		return false
	}
	f := strings.Fields(string(b))
	return !(len(f) == 3 && f[0] == "0" && f[1] == "0" && f[2] == "4294967295")
}

type incusState struct {
	Status string `json:"status"`
}

func instanceState(ctx context.Context, instance string) (incusState, error) {
	var st incusState
	out, err := incusCommand(ctx, nil, "query", "/1.0/instances/"+instance+"/state")
	if err != nil {
		return st, err
	}
	return st, json.Unmarshal(out, &st)
}

func SetImageCacheDays(ctx context.Context, days int) error {
	ctx, cancel := context.WithTimeout(ctx, imageCacheSetTimeout)
	defer cancel()
	want := strconv.Itoa(days)
	if out, err := incusCommand(ctx, nil, "config", "get", "images.remote_cache_expiry"); err == nil && strings.TrimSpace(string(out)) == want {
		return nil
	}
	_, err := incusCommand(ctx, nil, "config", "set", "images.remote_cache_expiry", want)
	return err
}

func ociRemote(ctx context.Context, registry string) (string, error) {
	want := "https://" + registry
	find := func() (string, error) {
		out, err := incusCommand(ctx, nil, "remote", "list", "--format", "json")
		if err != nil {
			return "", err
		}
		return findOCIRemote(out, want)
	}
	if name, err := find(); err != nil || name != "" {
		return name, err
	}
	name := "kairo-" + strings.NewReplacer(".", "-", ":", "-").Replace(registry)
	if _, err := incusCommand(ctx, nil, "remote", "add", name, want, "--protocol=oci"); err != nil {
		if found, ferr := find(); ferr == nil && found != "" {
			return found, nil
		}
		return "", err
	}
	return name, nil
}

func gpuDevices(uuids []string, driverRoot string, asGPU bool) (map[string]map[string]string, string, error) {
	gpus, err := nvidiaGPUsIn("/proc")
	if err != nil {
		return nil, "", err
	}
	devices, err := gpuNodeDevices(uuids, gpus, asGPU)
	if err != nil {
		return nil, "", err
	}
	if !asGPU {
		for _, name := range []string{"nvidiactl", "nvidia-uvm", "nvidia-uvm-tools"} {
			if _, err := os.Stat("/dev/" + name); err == nil {
				devices["kairo-"+name] = map[string]string{"type": "unix-char", "source": "/dev/" + name, "path": "/dev/" + name, "mode": "0666"}
			}
		}
	}
	dir, err := driverDir(driverRoot)
	if err != nil {
		return nil, "", err
	}
	return devices, dir, nil
}

type nvidiaGPU struct{ minor, pci string }

func gpuNodeDevices(uuids []string, gpus map[string]nvidiaGPU, asGPU bool) (map[string]map[string]string, error) {
	devices := map[string]map[string]string{}
	for i, u := range uuids {
		g, ok := gpus[u]
		if !ok {
			return nil, fmt.Errorf("GPU %s is not on this node", u)
		}
		name := fmt.Sprintf("kairo-gpu-%d", i)
		if asGPU {
			devices[name] = map[string]string{"type": "gpu", "gputype": "physical", "pci": g.pci, "mode": "0666"}
			continue
		}
		dev := "/dev/nvidia" + g.minor
		devices[name] = map[string]string{"type": "unix-char", "source": dev, "path": dev, "mode": "0666"}
	}
	return devices, nil
}

func nvidiaGPUsIn(proc string) (map[string]nvidiaGPU, error) {
	infos, _ := filepath.Glob(filepath.Join(proc, "driver/nvidia/gpus/*/information"))
	if len(infos) == 0 {
		return nil, errors.New("no NVIDIA GPU on this node (/proc/driver/nvidia/gpus)")
	}
	out := map[string]nvidiaGPU{}
	for _, p := range infos {
		f, err := os.Open(p)
		if err != nil {
			return nil, err
		}
		var uuid, minor string
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			key, value, ok := strings.Cut(sc.Text(), ":")
			if !ok {
				continue
			}
			switch strings.TrimSpace(key) {
			case "GPU UUID":
				uuid = strings.TrimSpace(value)
			case "Device Minor":
				minor = strings.TrimSpace(value)
			}
		}
		f.Close()
		if uuid != "" && minor != "" {
			out[uuid] = nvidiaGPU{minor: minor, pci: filepath.Base(filepath.Dir(p))}
		}
	}
	return out, nil
}

var driverVersion = regexp.MustCompile(`Kernel Module(?:\s+for\s+\S+)?\s+([0-9]+(?:\.[0-9]+)+)`)

func driverDir(root string) (string, error) {
	body, err := os.ReadFile("/proc/driver/nvidia/version")
	if err != nil {
		return "", fmt.Errorf("NVIDIA driver version: %w", err)
	}
	m := driverVersion.FindSubmatch(body)
	if m == nil {
		return "", fmt.Errorf("NVIDIA driver version not found in %q", strings.TrimSpace(string(body)))
	}
	dir := filepath.Join(root, string(m[1]))
	if _, err := os.Stat(filepath.Join(dir, ".complete")); err == nil {
		return dir, nil
	}
	list := func(what string) ([]string, error) {
		out, err := exec.Command("nvidia-container-cli", "list", what).Output()
		if err != nil {
			return nil, fmt.Errorf("nvidia-container-cli list %s (GPU containers need libnvidia-container-tools): %w", what, err)
		}
		return strings.Fields(string(out)), nil
	}
	libs, err := list("--libraries")
	if err != nil {
		return "", err
	}
	bins, err := list("--binaries")
	if err != nil {
		return "", err
	}
	tmp := fmt.Sprintf("%s.partial-%d", dir, os.Getpid())
	_ = os.RemoveAll(tmp)
	for _, d := range []string{filepath.Join(tmp, "lib"), filepath.Join(tmp, "bin")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return "", err
		}
	}
	for _, lib := range libs {
		base := filepath.Base(lib)
		if err := linkOrCopy(lib, filepath.Join(tmp, "lib", base)); err != nil {
			return "", err
		}
		soname := elfSoname(lib)
		for _, name := range []string{soname, devName(soname)} {
			if name == "" || name == base {
				continue
			}
			if _, err := os.Lstat(filepath.Join(tmp, "lib", name)); err == nil {
				continue
			}
			if err := os.Symlink(base, filepath.Join(tmp, "lib", name)); err != nil {
				return "", err
			}
		}
	}
	for _, bin := range bins {
		if err := linkOrCopy(bin, filepath.Join(tmp, "bin", filepath.Base(bin))); err != nil {
			return "", err
		}
	}
	if err := os.WriteFile(filepath.Join(tmp, ".complete"), []byte(string(m[1])+"\n"), 0o644); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, dir); err != nil {
		_ = os.RemoveAll(tmp)
		if _, serr := os.Stat(filepath.Join(dir, ".complete")); serr == nil {
			return dir, nil
		}
		return "", err
	}
	return dir, nil
}

func elfSoname(p string) string {
	f, err := elf.Open(p)
	if err != nil {
		return ""
	}
	defer f.Close()
	names, err := f.DynString(elf.DT_SONAME)
	if err != nil || len(names) == 0 {
		return ""
	}
	return names[0]
}

func devName(soname string) string {
	if i := strings.Index(soname, ".so."); i >= 0 {
		return soname[:i+3]
	}
	return ""
}

func containerInit(specPath string) int {
	spec, err := readContainerSpec(specPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "kairo container:", err)
		return writeShimExit(containerExitIn, shimNotStarted)
	}
	_ = writeRunFile(containerRunDir, initBeganName, nil)
	stdout, stderr := openContainerLog(containerStdout, os.Stdout), openContainerLog(containerStderr, os.Stderr)
	user := nameAttemptUser(stderr)
	if spec.Owner != nil {
		if err := mountShm("/dev/shm"); err != nil {
			fmt.Fprintln(stderr, "kairo container: /dev/shm of", containerShm, "not mounted:", err)
		}
	}
	if spec.Runtime != "wslc" {
		if err := confineMounts(spec.Writable, spec.Tmp); err != nil {
			fmt.Fprintln(stderr, "kairo container: confine:", err)
			return writeShimExit(containerExitIn, shimNotConfined)
		}
	}
	var unowned []string
	for _, p := range spec.Writable {
		if slices.Contains(spec.Unowned, p) {
			continue
		}
		if p == containerRunDir {
			if spec.Owner != nil {
				continue
			}
			if err := chownTree(p, toRootHere); err == nil {
				err = os.Chmod(p, 0o755)
			} else {
				fmt.Fprintf(stderr, "kairo container: keep %s the init's: %v\n", p, err)
			}
			continue
		}
		var st unix.Stat_t
		if unix.Stat(p, &st) == nil && st.Uid == containerUID && st.Gid == containerGID {
			continue
		}
		if kept, why := ownerKept(p); !kept {
			fmt.Fprintf(stderr, "kairo container: %s does not keep an owner given (%s): not handed to the attempt's user file by file\n", p, why)
			unowned = append(unowned, p)
			continue
		}
		if err := chownTree(p, toAttemptUserHere); err != nil {
			fmt.Fprintf(stderr, "kairo container: hand %s to the attempt's user: %v\n", p, err)
		}
	}
	if len(unowned) != 0 {
		_ = writeRunFile(containerRunDir, unownedName, []byte(strings.Join(unowned, "\n")+"\n"))
	}
	offLAN := spec.Service != nil && spec.Service.Gateway != ""
	if !offLAN && !waitForNetwork("/sys/class/net", "/proc/net/route", "/proc/net/ipv6_route", networkWait) {
		fmt.Fprintln(stderr, "kairo container: no default route after", networkWait, "(starting without one)")
	}
	sigs := make(chan os.Signal, 8)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGPWR)
	gangIface := ""
	if spec.Gang != nil {
		iface, err := gangJoin(spec.Gang, stderr, sigs)
		if err != nil {
			fmt.Fprintln(stderr, "kairo container: gang:", err)
			if errors.Is(err, errStoppedAtBarrier) {
				return writeShimExit(containerExitIn, exitStoppedBeforeStart)
			}
			return writeShimExit(containerExitIn, shimGangUnmet)
		}
		gangIface = iface
	}
	if spec.Service != nil {
		if err := serviceJoin(spec.Service, stderr); err != nil {
			fmt.Fprintln(stderr, "kairo container: service segment:", err)
			if offLAN {
				return writeShimExit(containerExitIn, shimOffLANUnmet)
			}
		}
	}
	env := containerEnv(os.Environ(), spec.Env, len(spec.GPUs) > 0)
	env = replaceEnv(replaceEnv(env, "USER", user), "LOGNAME", user)
	if gangIface != "" {
		env = replaceEnv(replaceEnv(env, "NCCL_SOCKET_IFNAME", gangIface), "GLOO_SOCKET_IFNAME", gangIface)
	}
	_ = os.Setenv("PATH", containerEnvValue(env, "PATH"))
	argv0, err := exec.LookPath(spec.Argv[0])
	if err != nil && !errors.Is(err, exec.ErrDot) {
		fmt.Fprintln(stderr, "kairo container:", err)
		return writeShimExit(containerExitIn, shimNotStarted)
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		fmt.Fprintln(stderr, "kairo container: no new privileges:", err)
		return writeShimExit(containerExitIn, shimNotConfined)
	}
	cgroup, err := ownCgroup()
	if err != nil {
		fmt.Fprintf(stderr, "kairo container: own cgroup: %v; reading %s\n", err, cgroupRoot)
		cgroup = cgroupRoot
	}
	if spec.OOMScoreAdj > 0 {
		if err := os.WriteFile("/proc/self/oom_score_adj", []byte(strconv.Itoa(spec.OOMScoreAdj)), 0); err != nil {
			fmt.Fprintln(stderr, "kairo container: oom_score_adj:", err)
		}
	}
	oomBefore := cgroupOOMs(cgroup)
	loaders, env, err := startLoaders(spec, env, stderr)
	finish := func(end shimExit) int {
		stopLoaders(loaders)
		endTheRest()
		return writeShimEnd(containerExitIn, end)
	}
	if err != nil {
		fmt.Fprintln(stderr, "kairo container:", err)
		return finish(shimExit{ExitCode: shimNotStarted})
	}
	cmd := &exec.Cmd{Path: argv0, Args: spec.Argv, Dir: spec.CWD, Env: env, Stdout: stdout, Stderr: stderr,
		SysProcAttr: &syscall.SysProcAttr{Setpgid: true, Credential: attemptCredential()}}
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(stderr, "kairo container: start:", err)
		return finish(shimExit{ExitCode: shimNotStarted})
	}
	ramDone, ramWatched := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ramWatched)
		watchRAM(cgroup, containerRunDir, stderr, ramDone)
	}()
	var stopping atomic.Bool
	go func() {
		for sig := range sigs {
			stopping.Store(true)
			s := sig.(syscall.Signal)
			if s == syscall.SIGPWR {
				s = syscall.SIGTERM
			}
			_ = syscall.Kill(-cmd.Process.Pid, s)
		}
	}()
	exit, sig := reapUntil(cmd.Process.Pid, func(pid int) { loaders.ended(pid, !stopping.Load()) })
	close(ramDone)
	<-ramWatched
	if sig != 0 {
		fmt.Fprintf(stderr, "kairo container: %s ended by signal %d (%v)\n", spec.Argv[0], int(sig), sig)
	}
	if (exit != 0 || sig != 0) && !stopping.Load() && !ramMarked(containerRunDir) && cgroupOOMKilled(cgroup, oomBefore) {
		heldAtOOM(cgroup, containerRunDir)
		why := "a process was killed by the kernel when the node ran out of memory"
		if _, peak, ok := readRAMHeld(filepath.Dir(containerRunDir)); ok {
			why += fmt.Sprintf(" (it held %s at its peak)", formatBytes(peak))
		}
		markRAMExceeded(containerRunDir, why)
		fmt.Fprintln(stderr, "kairo container:", why)
	}
	if sig != 0 {
		return finish(signalExit(sig))
	}
	return finish(shimExit{ExitCode: exit})
}

func watchRAM(cgroup, runDir string, logs io.Writer, done <-chan struct{}) {
	tick := time.NewTicker(ramWatchEvery)
	defer tick.Stop()
	var peak int64
	unread := false
	for n := 0; ; n++ {
		select {
		case <-done:
			return
		case <-tick.C:
		}
		used, err := cgroupRAM(cgroup)
		if err != nil {
			if !unread {
				fmt.Fprintln(logs, "kairo container: the RAM held not read:", err)
			}
			unread = true
			continue
		}
		unread = false
		if used > peak || n%ramHeldEvery == 0 {
			peak = max(peak, used)
			writeRAMHeld(runDir, used, peak)
		}
	}
}

func attemptCredential() *syscall.Credential {
	return &syscall.Credential{Uid: containerUID, Gid: containerGID, Groups: []uint32{}}
}

func nameAttemptUser(logs io.Writer) string {
	passwd, _ := os.ReadFile("/etc/passwd")
	group, _ := os.ReadFile("/etc/group")
	name, passwdLine, groupLine := attemptAccount(string(passwd), string(group))
	add := func(p string, body []byte, line string) {
		if line == "" {
			return
		}
		if len(body) > 0 && body[len(body)-1] != '\n' {
			line = "\n" + line
		}
		f, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
		if err == nil {
			_, err = f.WriteString(line + "\n")
			if cerr := f.Close(); err == nil {
				err = cerr
			}
		}
		if err != nil {
			fmt.Fprintf(logs, "kairo container: name the attempt's user in %s: %v\n", p, err)
		}
	}
	add("/etc/passwd", passwd, passwdLine)
	add("/etc/group", group, groupLine)
	return name
}

const containerRestGrace = 10 * time.Second

func endTheRest() {
	if os.Getpid() == 1 || !inOwnPIDNamespace() {
		return
	}
	_ = syscall.Kill(-1, syscall.SIGTERM)
	for deadline := time.Now().Add(containerRestGrace); time.Now().Before(deadline) && othersLeft(); {
		for {
			if pid, _ := syscall.Wait4(-1, nil, syscall.WNOHANG, nil); pid <= 0 {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	_ = syscall.Kill(-1, syscall.SIGKILL)
}

func inOwnPIDNamespace() bool {
	if _, err := os.Stat("/proc/self/stat"); err != nil {
		return false
	}
	b, err := os.ReadFile("/proc/2/comm")
	return err != nil || strings.TrimSpace(string(b)) != "kthreadd"
}

func othersLeft() bool {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false
	}
	me := os.Getpid()
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == 1 || pid == me {
			continue
		}
		if b, err := os.ReadFile("/proc/" + e.Name() + "/stat"); err == nil {
			if i := bytes.LastIndexByte(b, ')'); i > 0 && i+2 < len(b) && b[i+2] == 'Z' {
				continue
			}
			return true
		}
	}
	return false
}

const loaderReady = 30 * time.Second

const loaderRestarts = 5

type loaderProc struct {
	stream   string
	args     []string
	dir      string
	env      []string
	logs     *os.File
	as       *syscall.Credential
	pid      int
	restarts int
}

type loaderProcs []*loaderProc

func (p *loaderProc) start() error {
	cmd := &exec.Cmd{Path: p.args[0], Args: p.args, Dir: p.dir, Env: p.env, Stdout: p.logs, Stderr: p.logs, SysProcAttr: &syscall.SysProcAttr{Setpgid: true, Credential: p.as}}
	if err := cmd.Start(); err != nil {
		return err
	}
	p.pid = cmd.Process.Pid
	return nil
}

func ownedByAttempt(paths ...string) error {
	for _, p := range paths {
		if err := os.Lchown(p, containerUID, containerGID); err != nil {
			return err
		}
	}
	return nil
}

func (l loaderProcs) ended(pid int, again bool) {
	for _, p := range l {
		if p.pid != pid {
			continue
		}
		p.pid = 0
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		if !again {
			return
		}
		if p.restarts >= loaderRestarts {
			fmt.Fprintf(p.logs, "kairo container: the loader of stream %s ended %d times: not started again\n", p.stream, p.restarts+1)
			return
		}
		p.restarts++
		if err := p.start(); err != nil {
			fmt.Fprintf(p.logs, "kairo container: the loader of stream %s ended and did not start again: %v\n", p.stream, err)
			return
		}
		fmt.Fprintf(p.logs, "kairo container: the loader of stream %s ended; started again (%d)\n", p.stream, p.restarts)
	}
}

func startLoaders(spec containerSpec, env []string, logs *os.File) (loaderProcs, []string, error) {
	if len(spec.Streams) == 0 {
		return nil, env, nil
	}
	self, err := os.Executable()
	if err != nil {
		return nil, env, err
	}
	stageDir, stageEnv := stagePlace(spec, env)
	var procs loaderProcs
	for _, s := range spec.Streams {
		streams := path.Join(containerRoot, "run", "streams")
		dir := path.Join(streams, s.Name)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return procs, env, err
		}
		ls := s.Spec
		for i := range ls.Stages {
			if ls.Stages[i].Dir == "" {
				ls.Stages[i].Dir = stageDir
			}
		}
		specPath, sock := path.Join(dir, "spec.json"), path.Join(dir, "socket")
		body, err := json.Marshal(ls)
		if err != nil {
			return procs, env, err
		}
		if err := os.WriteFile(specPath, body, 0o600); err != nil {
			return procs, env, err
		}
		var session [16]byte
		_, _ = rand.Read(session[:])
		args := []string{self, "loader", "serve", "--spec", specPath, "--listen", "unix:" + sock, "--session", hex.EncodeToString(session[:]), "--state", filepath.Dir(specPath),
			"--status", path.Join(dir, StreamStatusFile), "--order-state", path.Join(containerRoot, "output", StreamOrderStateDir, s.Name)}
		if len(s.Positions) > 0 {
			positions, _ := json.Marshal(s.Positions)
			p := path.Join(dir, "positions.json")
			if err := os.WriteFile(p, positions, 0o600); err != nil {
				return procs, env, err
			}
			args = append(args, "--positions", p, "--world", strconv.Itoa(s.World))
			if err := ownedByAttempt(p); err != nil {
				return procs, env, err
			}
		}
		if err := ownedByAttempt(streams, dir, specPath); err != nil {
			return procs, env, err
		}
		if spec.RawDir != "" {
			args = append(args, "--raw", spec.RawDir)
		}
		if spec.RawRequests != "" {
			args = append(args, "--raw-requests", spec.RawRequests)
		}
		p := &loaderProc{stream: s.Name, args: args, dir: stageDir, env: stageEnv, logs: logs, as: attemptCredential()}
		if err := p.start(); err != nil {
			return procs, env, fmt.Errorf("stream %s: start its loader: %w", s.Name, err)
		}
		procs = append(procs, p)
		deadline := time.Now().Add(loaderReady)
		for {
			if _, err := os.Stat(sock); err == nil {
				break
			}
			if time.Now().After(deadline) {
				return procs, env, fmt.Errorf("stream %s: its loader did not listen within %s", s.Name, loaderReady)
			}
			time.Sleep(50 * time.Millisecond)
		}
		env = append(env, s.Env+"=unix:"+sock)
	}
	return procs, env, nil
}

func stopLoaders(procs loaderProcs) {
	var groups []int
	for _, p := range procs {
		if p.pid > 0 {
			groups = append(groups, p.pid)
			p.restarts = loaderRestarts
		}
	}
	if len(groups) == 0 {
		return
	}
	for _, g := range groups {
		_ = syscall.Kill(-g, syscall.SIGTERM)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		alive := false
		for _, g := range groups {
			if syscall.Kill(-g, 0) == nil {
				alive = true
			}
		}
		if !alive {
			return
		}
		var ws syscall.WaitStatus
		_, _ = syscall.Wait4(-1, &ws, syscall.WNOHANG, nil)
		time.Sleep(50 * time.Millisecond)
	}
	for _, g := range groups {
		_ = syscall.Kill(-g, syscall.SIGKILL)
	}
}

const networkWait = 30 * time.Second

func waitForNetwork(netDir, route4, route6 string, limit time.Duration) bool {
	ifaces, _ := os.ReadDir(netDir)
	if !slices.ContainsFunc(ifaces, func(e os.DirEntry) bool { return e.Name() != "lo" }) {
		return true
	}
	deadline := time.Now().Add(limit)
	for {
		if hasDefaultRoute(route4, route6) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func hasDefaultRoute(route4, route6 string) bool {
	if body, err := os.ReadFile(route4); err == nil {
		for _, line := range strings.Split(string(body), "\n")[1:] {
			if f := strings.Fields(line); len(f) > 1 && f[1] == "00000000" {
				return true
			}
		}
	}
	if body, err := os.ReadFile(route6); err == nil {
		for _, line := range strings.Split(string(body), "\n") {
			if f := strings.Fields(line); len(f) == 10 && f[0] == strings.Repeat("0", 32) && f[1] == "00" && f[9] != "lo" {
				return true
			}
		}
	}
	return false
}

func reapUntil(pid int, other func(pid int)) (int, syscall.Signal) {
	for {
		var ws syscall.WaitStatus
		wpid, err := syscall.Wait4(-1, &ws, 0, nil)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			return -1, 0
		}
		if wpid != pid && other != nil {
			other(wpid)
		}
		if wpid == pid {
			if ws.Exited() {
				return ws.ExitStatus(), 0
			}
			return -1, ws.Signal()
		}
	}
}

func openContainerLog(p string, fallback *os.File) *os.File {
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		fmt.Fprintf(fallback, "kairo container: %s: %v\n", p, err)
		return fallback
	}
	return f
}

const (
	containerSweepInterval = 10 * time.Minute
	containerSweepTimeout  = 5 * time.Minute
)
