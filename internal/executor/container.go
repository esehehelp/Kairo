package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"kairo/internal/incusproject"
	"kairo/internal/store"
	"kairo/internal/store/selectors"
	"kairo/internal/thinpool"
)

const (
	containerRunArg       = "__kairo-incus-run"
	containerInitArg      = "__kairo-container-init"
	containerRoot         = "/kairo"
	containerRunDir       = "/kairo/run"
	containerSpecIn       = "/kairo/run/spec.json"
	containerExitIn       = "/kairo/run/exit"
	containerStdout       = "/kairo/log/stdout"
	containerStderr       = "/kairo/log/stderr"
	containerNVIDIA       = "/kairo/nvidia"
	containerStreamSource = containerRoot + "/stream-src"
	containerSecrets      = containerRoot + "/secrets"
	containerShm          = "50%"
)

type containerSpec struct {
	Instance    string           `json:"instance"`
	Project     string           `json:"project,omitempty"`
	AttemptID   string           `json:"attempt_id"`
	Image       string           `json:"image"`
	Mounts      []containerMount `json:"mounts"`
	GPUs        []string         `json:"gpus,omitempty"`
	DriverRoot  string           `json:"driver_root,omitempty"`
	RunDir      string           `json:"run_dir"`
	Ports       []store.Port     `json:"ports,omitempty"`
	OOMScoreAdj int              `json:"oom_score_adj,omitempty"`

	Argv         []string             `json:"argv"`
	CWD          string               `json:"cwd"`
	Env          []string             `json:"env"`
	Writable     []string             `json:"writable"`
	Tmp          string               `json:"tmp"`
	Streams      []store.LaunchStream `json:"streams,omitempty"`
	RawDir       string               `json:"raw_dir,omitempty"`
	RawRequests  string               `json:"raw_requests,omitempty"`
	StreamCWD    string               `json:"stream_cwd,omitempty"`
	StreamSource string               `json:"stream_source,omitempty"`
	Runtime      string               `json:"runtime,omitempty"`
	Gang         *containerGang       `json:"gang,omitempty"`
	Service      *containerService    `json:"service,omitempty"`
	Pool         string               `json:"pool,omitempty"`
	Unowned      []string             `json:"unowned,omitempty"`
	Owner        *containerOwner      `json:"owner,omitempty"`
}

type containerOwner struct {
	UID int `json:"uid"`
	GID int `json:"gid"`
}

func agentOwner() *containerOwner {
	uid := os.Geteuid()
	if uid <= 0 {
		return nil
	}
	return &containerOwner{UID: uid, GID: os.Getegid()}
}

type containerGang struct {
	Device    string   `json:"device"`
	MTU       int      `json:"mtu"`
	Address   string   `json:"address"`
	Members   []string `json:"members"`
	Rank      int      `json:"rank"`
	Placement string   `json:"placement"`
}

type containerService struct {
	Device     string `json:"device"`
	MTU        int    `json:"mtu"`
	Address    string `json:"address"`
	Nameserver string `json:"nameserver,omitempty"`
	Gateway    string `json:"gateway,omitempty"`
}

func serviceOf(s *store.ServiceLaunch, device string, servesNames func(string) bool) *containerService {
	out := &containerService{Device: device, MTU: s.MTU, Address: s.Address, Gateway: s.Gateway}
	if s.Nameserver != "" && servesNames != nil && servesNames(s.Nameserver) {
		out.Nameserver = s.Nameserver
	}
	return out
}

const resolvNameservers = 3

func resolvWithNameserver(old []byte, nameserver string) []byte {
	out := "nameserver " + nameserver + "\n"
	servers := 1
	for _, line := range strings.Split(strings.ReplaceAll(string(old), "\r\n", "\n"), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if fields[0] == "nameserver" {
			if len(fields) < 2 || fields[1] == nameserver || servers == resolvNameservers {
				continue
			}
			servers++
		}
		out += line + "\n"
	}
	return []byte(out)
}

func streamSourceOf(launch *store.Launch) *store.LaunchSource {
	s := launch.StreamSource
	if s == nil || len(launch.Streams) == 0 || (launch.Source != nil && s.ID == launch.Source.ID) {
		return nil
	}
	return s
}

func stagePlace(spec containerSpec, env []string) (string, []string) {
	if spec.StreamCWD == "" {
		return spec.CWD, env
	}
	return spec.StreamCWD, setEnv(setEnv(env, "KAIRO_SOURCE_DIR", containerStreamSource), "KAIRO_SOURCE_ID", spec.StreamSource)
}

type containerMount struct {
	Source   string `json:"source"`
	Path     string `json:"path"`
	ReadOnly bool   `json:"read_only,omitempty"`
	Secret   bool   `json:"secret,omitempty"`
}

const (
	containerUID  = 1000
	containerGID  = 1000
	containerHome = containerRoot + "/scratch/home"
)

const containerUserName = "kairo"

func attemptAccount(passwd, group string) (name, passwdLine, groupLine string) {
	names := map[string]bool{}
	for line := range strings.SplitSeq(passwd, "\n") {
		f := strings.Split(line, ":")
		if len(f) < 3 {
			continue
		}
		if f[2] == strconv.Itoa(containerUID) && name == "" {
			name = f[0]
		}
		names[f[0]] = true
	}
	groupNames := map[string]bool{}
	hasGroup := false
	for line := range strings.SplitSeq(group, "\n") {
		f := strings.Split(line, ":")
		if len(f) < 3 {
			continue
		}
		if f[2] == strconv.Itoa(containerGID) {
			hasGroup = true
		}
		groupNames[f[0]] = true
	}
	if name == "" {
		name = containerUserName
		if names[name] {
			name = containerUserName + "-attempt"
		}
		passwdLine = fmt.Sprintf("%s:x:%d:%d:Kairo attempt:%s:/bin/sh", name, containerUID, containerGID, containerHome)
	}
	if !hasGroup {
		g := name
		if groupNames[g] {
			g = containerUserName + "-attempt"
		}
		groupLine = fmt.Sprintf("%s:x:%d:", g, containerGID)
	}
	return name, passwdLine, groupLine
}

const DefaultContainerPrefix = "kairo-"

var ContainerPrefix = DefaultContainerPrefix

var containerPrefixPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,30}-$`)

func ValidContainerPrefix(p string) error {
	if !containerPrefixPattern.MatchString(p) {
		return fmt.Errorf("container prefix %q: a lower-case letter, then letters, digits or dashes, ending in a dash (32 at most)", p)
	}
	return nil
}

func containerInstance(attemptID string) string {
	return ContainerPrefix + strings.ReplaceAll(attemptID, "_", "-")
}

func (e *Local) containerDir(attemptID string) string {
	return filepath.Join(e.LogDir, "containers", attemptID)
}

const benchDiskDir = ".kairo-bench"

type containerOptions struct {
	runArg   string
	dirsOnly bool
	runtime  string
	vm       bool
}

func (e *Local) containerCommand(launch *store.Launch, opts containerOptions) (*exec.Cmd, error) {
	if launch.Image == "" {
		return nil, fmt.Errorf("executor %s runs attempts in containers: the execution names no image", e.ID)
	}
	id := launch.Attempt.ID
	env := e.attemptEnv(launch)
	scratch, output, cache := confinedDirs(env)
	if scratch == "" || output == "" {
		return nil, fmt.Errorf("%w: a container needs a scratch and an output directory (no usable volatile store)", errConfineHere)
	}
	tmp := filepath.Join(scratch, "tmp")
	if err := os.Mkdir(tmp, 0o777); err != nil && !os.IsExist(err) {
		return nil, fmt.Errorf("make %s: %w", tmp, err)
	}
	if err := os.Chmod(tmp, 0o777|os.ModeSticky); err != nil {
		return nil, err
	}
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	initBinary := self
	if opts.vm {
		initBinary = filepath.Join(filepath.Dir(self), wslcLinuxBinary)
		if _, err := os.Stat(initBinary); err != nil {
			return nil, fmt.Errorf("a wslc container's init is the Linux build of kairo beside the agent: %w", err)
		}
	}
	dir := e.containerDir(id)
	runDir := filepath.Join(dir, "run")
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		return nil, err
	}
	logs := [2]string{filepath.Join(e.LogDir, id+".stdout.log"), filepath.Join(e.LogDir, id+".stderr.log")}
	for _, p := range logs {
		f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, err
		}
		f.Close()
	}
	binMount := containerMount{Source: initBinary, Path: containerRoot + "/bin/kairo", ReadOnly: true}
	logMounts := []containerMount{{Source: logs[0], Path: containerStdout}, {Source: logs[1], Path: containerStderr}}
	writableLogs := []string{containerStdout, containerStderr}
	if opts.dirsOnly {
		binDir := filepath.Join(dir, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			return nil, err
		}
		if _, err := os.Stat(filepath.Join(binDir, "kairo")); err != nil {
			if err := linkOrCopy(initBinary, filepath.Join(binDir, "kairo")); err != nil {
				return nil, fmt.Errorf("hand the binary to the container: %w", err)
			}
		}
		binMount = containerMount{Source: binDir, Path: containerRoot + "/bin", ReadOnly: true}
		logDir, err := linkLogs(filepath.Join(dir, "log"), logs)
		if err != nil {
			return nil, err
		}
		logMounts = []containerMount{{Source: logDir, Path: path.Dir(containerStdout)}}
		writableLogs = []string{path.Dir(containerStdout)}
	}
	spec := containerSpec{
		Instance:  containerInstance(id),
		AttemptID: id,
		Image:     launch.Image,
		RunDir:    runDir,
		Project:   incusproject.Name,
		Mounts: append(append([]containerMount{
			binMount,
			{Source: runDir, Path: containerRunDir},
		}, logMounts...),
			containerMount{Source: scratch, Path: containerRoot + "/scratch"},
			containerMount{Source: output, Path: containerRoot + "/output"},
		),
		Writable:    append(append([]string{containerRunDir}, writableLogs...), containerRoot+"/scratch", containerRoot+"/output"),
		Tmp:         containerRoot + "/scratch/tmp",
		Argv:        launch.Argv,
		Streams:     launch.Streams,
		Ports:       launch.Ports,
		OOMScoreAdj: oomScoreAdj(launch.RAMUnknown),
	}
	spec.Runtime = opts.runtime
	if opts.runtime == "incus" {
		spec.Pool = e.incusPool()
		spec.Owner = agentOwner()
	}
	if g := launch.Gang; g != nil {
		if e.Segments == nil || g.VNI == 0 {
			return nil, fmt.Errorf("a gang member: node %s carries no fabric segments (an agent on the fabric that routes)", e.NodeID)
		}
		ctx, cancel := context.WithTimeout(context.Background(), segmentWait)
		device, err := e.Segments(ctx, store.FabricSegment{VNI: g.VNI, Subnet: g.Subnet, MTU: g.MTU})
		cancel()
		if err != nil {
			return nil, fmt.Errorf("the gang's segment %d on this node: %w", g.VNI, err)
		}
		spec.Gang = &containerGang{Device: device, MTU: g.MTU, Address: g.Address, Members: g.Addresses, Rank: g.Rank, Placement: g.PlacementID}
	}
	if s := launch.Service; s != nil && e.Segments != nil {
		ctx, cancel := context.WithTimeout(context.Background(), segmentWait)
		device, err := e.Segments(ctx, store.FabricSegment{VNI: s.VNI, Subnet: s.Subnet, MTU: s.MTU})
		cancel()
		if err != nil {
			e.Logger.Warn("attempt starts off the service segment", "attempt_id", launch.Attempt.ID, "vni", s.VNI, "error", err)
		} else {
			spec.Service = serviceOf(s, device, e.ServesNames)
		}
	}
	if _, declared := launch.Env["HOME"]; !declared {
		home := filepath.Join(scratch, "home")
		if err := os.MkdirAll(home, 0o777); err != nil {
			return nil, err
		}
		env = setEnv(env, "HOME", home)
	}
	paths := map[string]string{scratch: containerRoot + "/scratch", output: containerRoot + "/output"}
	if cache != "" {
		spec.Mounts = append(spec.Mounts, containerMount{Source: cache, Path: containerRoot + "/cache"})
		spec.Writable = append(spec.Writable, containerRoot+"/cache")
		paths[cache] = containerRoot + "/cache"
	}
	if launch.BenchDisk != "" {
		dir := filepath.Join(launch.BenchDisk+string(filepath.Separator), benchDiskDir)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("the storage bench's directory on %s: %w", launch.BenchDisk, err)
		}
		spec.Mounts = append(spec.Mounts, containerMount{Source: dir, Path: containerRoot + "/bench-disk"})
		spec.Writable = append(spec.Writable, containerRoot+"/bench-disk")
		env = setEnv(env, "KAIRO_BENCH_DISK", containerRoot+"/bench-disk")
	}
	if len(launch.Streams) > 0 {
		s, ok := e.storeWork().storeFor(launch)
		if !ok {
			return nil, fmt.Errorf("%w: streams are read through a volatile store's raw cache (none here)", errConfineHere)
		}
		raw, err := e.storeWork().rawCacheFor(s)
		if err != nil {
			return nil, fmt.Errorf("the raw cache of store %s: %w", s.decl.ID, err)
		}
		view, requests, err := raw.attach(launch, opts.vm)
		if err != nil {
			return nil, fmt.Errorf("the raw cache of store %s: %w", s.decl.ID, err)
		}
		spec.Mounts = append(spec.Mounts, containerMount{Source: view, Path: containerRoot + "/raw", ReadOnly: true})
		spec.RawDir = containerRoot + "/raw"
		if requests != "" {
			spec.Mounts = append(spec.Mounts, containerMount{Source: requests, Path: containerRoot + "/raw-requests"})
			spec.Writable = append(spec.Writable, containerRoot+"/raw-requests")
			spec.RawRequests = containerRoot + "/raw-requests"
		}
	}
	for _, in := range launch.Inputs {
		if in.Path == "" {
			continue
		}
		p := containerRoot + "/inputs/" + strings.ToLower(in.Name)
		spec.Mounts = append(spec.Mounts, containerMount{Source: in.Path, Path: p, ReadOnly: true})
		paths[in.Path] = p
	}
	secrets, err := secretMounts(e.Secrets, launch.Execution.ExecutorSelector, e.NodeID)
	if err != nil {
		return nil, err
	}
	spec.Mounts = append(spec.Mounts, secrets...)
	delivered, err := deliverSecrets(e.ID, id, launch.Execution.ExecutorSelector, launch.Secrets)
	if err != nil {
		return nil, err
	}
	spec.Mounts = append(spec.Mounts, delivered...)
	spec.CWD = launch.CWD
	if launch.Source != nil {
		src, err := e.storeWork().ensureSource(context.Background(), launch.Source, launch.Store)
		if err != nil {
			return nil, fmt.Errorf("code snapshot %s: %w", launch.Source.ID, err)
		}
		spec.Mounts = append(spec.Mounts, containerMount{Source: src, Path: containerRoot + "/src", ReadOnly: true})
		paths[src] = containerRoot + "/src"
		spec.CWD = path.Join(containerRoot+"/src", filepath.ToSlash(launch.CWD))
		env = append(env, "KAIRO_SOURCE_DIR="+src, "KAIRO_SOURCE_ID="+launch.Source.ID)
		if !hasEnv(env, "PYTHONDONTWRITEBYTECODE") && !hasEnv(env, "PYTHONPYCACHEPREFIX") {
			env = append(env, "PYTHONDONTWRITEBYTECODE=1")
		}
	} else if !path.IsAbs(spec.CWD) {
		return nil, fmt.Errorf("cwd %q is no absolute path in the image", spec.CWD)
	}
	if s := streamSourceOf(launch); s != nil {
		src, err := e.storeWork().ensureSource(context.Background(), s, launch.Store)
		if err != nil {
			return nil, fmt.Errorf("code snapshot %s (of its streams' stages): %w", s.ID, err)
		}
		spec.Mounts = append(spec.Mounts, containerMount{Source: src, Path: containerStreamSource, ReadOnly: true})
		spec.StreamCWD = path.Join(containerStreamSource, filepath.ToSlash(launch.CWD))
		spec.StreamSource = s.ID
	}
	for _, name := range []string{"TMPDIR", "TMP", "TEMP"} {
		env = setEnv(env, name, scratch)
	}
	spec.Env = translatePaths(env, paths)
	for _, r := range launch.Resources {
		if r.Kind == "gpu" {
			spec.GPUs = append(spec.GPUs, resourceBinding(r))
		}
	}
	if len(spec.GPUs) > 0 && !opts.vm {
		spec.DriverRoot = filepath.Join(e.LogDir, "containers", "nvidia")
	}
	spec.Unowned = e.unownedFor(launch, spec.Writable)
	body, err := json.Marshal(spec)
	if err != nil {
		return nil, err
	}
	specPath := filepath.Join(runDir, "spec.json")
	if err := os.WriteFile(specPath, body, 0o600); err != nil {
		return nil, err
	}
	cmd := exec.Command(self, opts.runArg, specPath)
	cmd.Dir = runDir
	for _, kv := range os.Environ() {
		if name := envName(kv); !strings.HasPrefix(strings.ToUpper(name), "KAIRO_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, "KAIRO_ATTEMPT_ID="+id)
	return cmd, nil
}

func linkLogs(dir string, logs [2]string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	for i, name := range []string{"stdout", "stderr"} {
		link := filepath.Join(dir, name)
		if fi, err := os.Stat(link); err == nil {
			if li, lerr := os.Stat(logs[i]); lerr == nil && os.SameFile(fi, li) {
				continue
			}
			_ = os.Remove(link)
		}
		if err := os.Link(logs[i], link); err != nil {
			return "", fmt.Errorf("link the attempt's log: %w", err)
		}
	}
	return dir, nil
}

func linkOrCopy(src, dst string) error {
	if err := os.Link(src, dst); err == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	fi, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, fi.Mode().Perm())
	if err != nil {
		return err
	}
	if _, err = io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

func translatePaths(env []string, paths map[string]string) []string {
	nodes := make([]string, 0, len(paths))
	for p := range paths {
		nodes = append(nodes, p)
	}
	sort.Slice(nodes, func(i, j int) bool { return len(nodes[i]) > len(nodes[j]) })
	out := make([]string, len(env))
	for i, kv := range env {
		name, value, _ := strings.Cut(kv, "=")
		out[i] = kv
		for _, node := range nodes {
			v, n := value, node
			if len(node) >= 2 && node[1] == ':' {
				v, n = strings.ReplaceAll(value, `\`, "/"), strings.ReplaceAll(node, `\`, "/")
			}
			if v == n {
				out[i] = name + "=" + paths[node]
				break
			}
			if rest, ok := strings.CutPrefix(v, strings.TrimSuffix(n, "/")+"/"); ok {
				out[i] = name + "=" + paths[node] + "/" + rest
				break
			}
		}
	}
	return out
}

func containerEnv(image, attempt []string, gpu bool) []string {
	var out []string
	index := map[string]int{}
	for which, list := range [][]string{image, attempt} {
		for _, kv := range list {
			name := envName(kv)
			if which == 0 && strings.HasPrefix(name, "KAIRO_") {
				continue
			}
			if i, ok := index[name]; ok {
				out[i] = kv
				continue
			}
			index[name] = len(out)
			out = append(out, kv)
		}
	}
	if gpu {
		lib := containerNVIDIA + "/lib"
		if v := containerEnvValue(out, "LD_LIBRARY_PATH"); v != "" {
			lib += ":" + v
		}
		bin := containerEnvValue(out, "PATH")
		if bin == "" {
			bin = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
		}
		out = replaceEnv(out, "LD_LIBRARY_PATH", lib)
		out = replaceEnv(out, "PATH", bin+":"+containerNVIDIA+"/bin")
	}
	return out
}

func containerEnvValue(env []string, name string) string {
	for i := len(env) - 1; i >= 0; i-- {
		if n, v, _ := strings.Cut(env[i], "="); n == name {
			return v
		}
	}
	return ""
}

func replaceEnv(env []string, name, value string) []string {
	for i, kv := range env {
		if envName(kv) == name {
			env[i] = name + "=" + value
			return env
		}
	}
	return append(env, name+"="+value)
}

func findOCIRemote(list []byte, addr string) (string, error) {
	var remotes map[string]struct {
		Addr     string   `json:"Addr"`
		Addrs    []string `json:"Addrs"`
		Protocol string   `json:"Protocol"`
	}
	if err := json.Unmarshal(list, &remotes); err != nil {
		return "", fmt.Errorf("incus remote list: %w", err)
	}
	names := make([]string, 0, len(remotes))
	for name := range remotes {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		r := remotes[name]
		if r.Protocol != "oci" {
			continue
		}
		for _, a := range append(r.Addrs, r.Addr) {
			if a != "" && strings.TrimSuffix(a, "/") == addr {
				return name, nil
			}
		}
	}
	return "", nil
}

func readContainerSpec(p string) (containerSpec, error) {
	var spec containerSpec
	body, err := os.ReadFile(p)
	if err != nil {
		return spec, err
	}
	if err := json.Unmarshal(body, &spec); err != nil {
		return spec, fmt.Errorf("%s: %w", p, err)
	}
	if spec.Instance == "" || len(spec.Argv) == 0 {
		return spec, fmt.Errorf("%s: no instance or argv", p)
	}
	return spec, nil
}

const (
	oomScoreKnown   = 500
	oomScoreUnknown = 1000
)

func oomScoreAdj(ramUnknown bool) int {
	if ramUnknown {
		return oomScoreUnknown
	}
	return oomScoreKnown
}

func incusUsage(out []byte) (usageSample, error) {
	var st struct {
		Memory struct {
			Usage int64 `json:"usage"`
		} `json:"memory"`
		CPU struct {
			Usage int64 `json:"usage"`
		} `json:"cpu"`
	}
	if err := json.Unmarshal(out, &st); err != nil {
		return usageSample{}, err
	}
	ram, cpu := st.Memory.Usage, st.CPU.Usage
	u := usageSample{ram: &ram}
	if cpu > 0 {
		u.cpuNanos = &cpu
	}
	return u, nil
}

const (
	incusPoolFullPercent = 95
	thinDataFullPercent  = 95
	thinMetaFullPercent  = 90
)

func incusProbe(ctx context.Context, query func(ctx context.Context, path string) ([]byte, error), look func(ctx context.Context, thin string) (string, *thinpool.Usage, error)) error {
	profile, err := query(ctx, "/1.0/profiles/default")
	if err != nil {
		return err
	}
	pool, err := incusRootPool(profile)
	if err != nil {
		return err
	}
	resources, err := query(ctx, "/1.0/storage-pools/"+pool+"/resources")
	if err != nil {
		return err
	}
	if err := incusPoolFull(pool, resources); err != nil {
		return err
	}
	described, err := query(ctx, "/1.0/storage-pools/"+pool)
	if err != nil {
		return err
	}
	thin := incusThinPool(described)
	if thin == "" {
		return nil
	}
	state, usage, err := look(ctx, thin)
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("thin pool %s of incus storage pool %s: %w", thin, pool, ctx.Err())
		}
		return nil
	}
	if state != "" {
		return fmt.Errorf("thin pool %s of incus storage pool %s, where the containers' root disks are, is %s", thin, pool, state)
	}
	if usage != nil && (usage.Data >= thinDataFullPercent || usage.Metadata >= thinMetaFullPercent) {
		return fmt.Errorf("thin pool %s of incus storage pool %s, where the containers' root disks are, is nearly full: data %.1f%%, metadata %.1f%% (no more than %d%% and %d%%)",
			thin, pool, usage.Data, usage.Metadata, thinDataFullPercent, thinMetaFullPercent)
	}
	return nil
}

func incusRootPool(profile []byte) (string, error) {
	var p struct {
		Devices map[string]map[string]string `json:"devices"`
	}
	if err := json.Unmarshal(profile, &p); err != nil {
		return "", fmt.Errorf("incus default profile: %w", err)
	}
	names := make([]string, 0, len(p.Devices))
	for name := range p.Devices {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if d := p.Devices[name]; d["type"] == "disk" && d["path"] == "/" && d["pool"] != "" {
			return d["pool"], nil
		}
	}
	return "", fmt.Errorf("incus default profile gives containers no root disk on a storage pool")
}

func incusPoolFull(pool string, resources []byte) error {
	var r struct {
		Space struct {
			Used  int64 `json:"used"`
			Total int64 `json:"total"`
		} `json:"space"`
	}
	if err := json.Unmarshal(resources, &r); err != nil {
		return fmt.Errorf("incus storage pool %s: %w", pool, err)
	}
	if total := r.Space.Total; total > 0 && float64(r.Space.Used) >= float64(total)*incusPoolFullPercent/100 {
		return fmt.Errorf("incus storage pool %s, where the containers' root disks are, is full (%s of %s used)", pool, formatBytes(r.Space.Used), formatBytes(total))
	}
	return nil
}

func incusThinPool(described []byte) string {
	var p struct {
		Driver string            `json:"driver"`
		Config map[string]string `json:"config"`
	}
	if json.Unmarshal(described, &p) != nil || p.Driver != "lvm" || p.Config["lvm.use_thinpool"] == "false" {
		return ""
	}
	vg, thin := p.Config["lvm.vg_name"], p.Config["lvm.thinpool_name"]
	if vg == "" || thin == "" {
		return ""
	}
	return vg + "/" + thin
}

func secretMounts(held map[string]string, selector json.RawMessage, node string) ([]containerMount, error) {
	var mounts []containerMount
	for _, name := range selectors.Secrets(selector) {
		dir, ok := held[name]
		if !ok {
			return nil, fmt.Errorf("secret %s is not on node %s (the agent's [secrets])", name, node)
		}
		mounts = append(mounts, containerMount{Source: dir, Path: containerSecrets + "/" + name, ReadOnly: true, Secret: true})
	}
	return mounts, nil
}
