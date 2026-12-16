package fabric

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"kairo/internal/store"
)

var vxlanDevice = regexp.MustCompile(`^\d+:\s+([^:@\s]+)[@:]`)

func (nlLink) segments(ctx context.Context, names string) ([]int, error) {
	return linuxSegments(ctx, names)
}

func linuxSegments(ctx context.Context, names string) ([]int, error) {
	out, err := run(ctx, "ip", "-o", "link", "show", "type", "vxlan")
	if err != nil {
		return nil, err
	}
	var vnis []int
	for _, line := range strings.Split(string(out), "\n") {
		m := vxlanDevice.FindStringSubmatch(line)
		if m == nil || !strings.HasPrefix(m[1], names+"v") {
			continue
		}
		if vni, err := strconv.Atoi(strings.TrimPrefix(m[1], names+"v")); err == nil {
			vnis = append(vnis, vni)
		}
	}
	sort.Ints(vnis)
	return vnis, nil
}

func (nlLink) ensureSegment(ctx context.Context, names string, seg store.FabricSegment, local string, port int) error {
	return linuxEnsureSegment(ctx, names, seg.VNI, seg.MTU, local, port, suppressesARP(seg))
}

func noIPv6(dev string) {
	_ = os.WriteFile("/proc/sys/net/ipv6/conf/"+dev+"/disable_ipv6", []byte("1\n"), 0o644)
}

func linuxEnsureSegment(ctx context.Context, names string, vni, mtu int, local string, port int, suppress bool) error {
	bridge, vxlan := segmentDevices(names, vni)
	m := strconv.Itoa(mtu)
	if _, err := run(ctx, "ip", "link", "show", "dev", bridge); err != nil {
		if _, err := run(ctx, "ip", "link", "add", "dev", bridge, "type", "bridge"); err != nil {
			return err
		}
	}
	noIPv6(bridge)
	if _, err := run(ctx, "ip", "link", "set", "dev", bridge, "mtu", m, "up"); err != nil {
		return err
	}
	if out, err := run(ctx, "ip", "-d", "-o", "link", "show", "dev", vxlan); err == nil {
		d := string(out)
		if !strings.Contains(d, "vxlan id "+strconv.Itoa(vni)+" ") || !strings.Contains(d, "local "+local+" ") || !strings.Contains(d, "dstport "+strconv.Itoa(port)+" ") {
			if _, err := run(ctx, "ip", "link", "del", "dev", vxlan); err != nil {
				return err
			}
		}
	}
	if _, err := run(ctx, "ip", "link", "show", "dev", vxlan); err != nil {
		if _, err := run(ctx, "ip", "link", "add", "dev", vxlan, "type", "vxlan", "id", strconv.Itoa(vni), "local", local, "dstport", strconv.Itoa(port), "nolearning"); err != nil {
			return err
		}
	}
	noIPv6(vxlan)
	if _, err := run(ctx, "ip", "link", "set", "dev", vxlan, "master", bridge, "mtu", m, "up"); err != nil {
		return err
	}
	neigh := "off"
	if suppress {
		neigh = "on"
	}
	_, err := run(ctx, "bridge", "link", "set", "dev", vxlan, "neigh_suppress", neigh, "learning", "off")
	return err
}

func (nlLink) hostOnSegment(ctx context.Context, names string, seg store.FabricSegment) error {
	bridge, _ := segmentDevices(names, seg.VNI)
	noIPv6(bridge)
	_, err := run(ctx, "ip", "addr", "replace", seg.HostAddress, "dev", bridge)
	return err
}

func (nlLink) hostOffSegment(ctx context.Context, names string, vni int, down bool) error {
	bridge, _ := segmentDevices(names, vni)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if _, err := os.Stat("/sys/class/net/" + bridge); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	var downErr error
	if down {
		_, downErr = run(ctx, "ip", "link", "set", "dev", bridge, "down")
	}
	_, flushErr := run(ctx, "ip", "addr", "flush", "dev", bridge)
	return errors.Join(downErr, flushErr)
}

func (nlLink) removeSegment(ctx context.Context, names string, vni int) error {
	return linuxRemoveSegment(ctx, names, vni, true)
}

func linuxRemoveSegment(ctx context.Context, names string, vni int, bridgeToo bool) error {
	bridge, vxlan := segmentDevices(names, vni)
	if ports, err := os.ReadDir("/sys/class/net/" + bridge + "/brif"); err == nil {
		for _, p := range ports {
			if p.Name() != vxlan {
				return errSegmentInUse
			}
		}
	}
	if _, err := run(ctx, "ip", "link", "show", "dev", vxlan); err == nil {
		if _, err := run(ctx, "ip", "link", "del", "dev", vxlan); err != nil {
			return err
		}
	}
	if bridgeToo {
		if _, err := run(ctx, "ip", "link", "show", "dev", bridge); err == nil {
			if _, err := run(ctx, "ip", "link", "del", "dev", bridge); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeFiles(dir string, files map[string]string) (bool, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return false, err
	}
	changed := false
	for name, content := range files {
		p := filepath.Join(dir, name)
		if old, err := os.ReadFile(p); err == nil && bytes.Equal(old, []byte(content)) {
			continue
		}
		if err := os.WriteFile(p+".new", []byte(content), 0o644); err != nil {
			return false, err
		}
		if err := os.Rename(p+".new", p); err != nil {
			return false, err
		}
		changed = true
	}
	return changed, nil
}

type incusRouter struct {
	name, hostname, dir string
}

func (nlLink) router(name, hostname, keyFile string) router {
	if _, err := exec.LookPath("incus"); err == nil {
		return incusRouter{name: name, hostname: hostname, dir: filepath.Join(filepath.Dir(keyFile), "frr")}
	}
	if _, err := os.Stat(systemFRRInit); err == nil {
		return &systemRouter{dir: systemFRRDir}
	}
	return nil
}

const (
	systemFRRDir  = "/etc/frr"
	systemFRRInit = "/usr/lib/frr/frrinit.sh"
)

type systemRouter struct {
	dir     string
	checked bool
}

const (
	systemFRROwned    = ".kairo-owns-frr"
	systemFRRPending  = ".kairo-frr-pending"
	systemFRRStarting = ".kairo-starts-frr"
)

func (r *systemRouter) marked(name string) bool {
	_, err := os.Stat(filepath.Join(r.dir, name))
	return err == nil
}

func (r *systemRouter) mark(name string, on bool) error {
	p := filepath.Join(r.dir, name)
	if !on {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	return os.WriteFile(p, []byte("kairo\n"), 0o644)
}

func systemFRRActive(ctx context.Context) (bool, error) {
	out, _ := exec.CommandContext(ctx, "systemctl", "is-active", "frr").Output()
	switch state := strings.TrimSpace(string(out)); state {
	case "active", "activating", "reloading", "deactivating":
		return true, nil
	case "inactive", "failed":
		return false, nil
	default:
		return false, fmt.Errorf("the frr service's state is not known (systemctl is-active frr: %q)", state)
	}
}

func systemFiles(files map[string]string) map[string]string {
	out := make(map[string]string, len(files))
	for name, content := range files {
		if name == "frr.conf" {
			content = strings.Replace(content, "log stdout informational", "log syslog informational", 1)
			content = strings.Replace(content, " neighbor fabric bfd\n", "", 1)
		}
		out[name] = content
	}
	return out
}

func (r *systemRouter) apply(ctx context.Context, files map[string]string) error {
	active, err := systemFRRActive(ctx)
	if err != nil {
		return err
	}
	owned := r.marked(systemFRROwned) || r.marked(systemFRRStarting)
	if active && !owned {
		return fmt.Errorf("the host's own frr service is active and was not started by Kairo: Kairo does not take it over (stop it, or remove it, to let Kairo run FRR here)")
	}
	if err := os.MkdirAll(r.dir, 0o755); err != nil {
		return err
	}
	pendingBefore := r.marked(systemFRRPending)
	if err := r.mark(systemFRRPending, true); err != nil {
		return err
	}
	changed, err := writeFiles(r.dir, systemFiles(files))
	if err != nil {
		return err
	}
	if !changed && !pendingBefore {
		if err := r.mark(systemFRRPending, false); err != nil {
			return err
		}
	}
	if !active {
		if err := r.mark(systemFRRStarting, true); err != nil {
			return err
		}
		if _, err := run(ctx, "systemctl", "start", "frr"); err != nil {
			_ = r.mark(systemFRRStarting, false)
			return err
		}
	} else {
		pending := r.marked(systemFRRPending)
		if !pending && !r.checked {
			_, err := run(ctx, "vtysh", "-c", "show bgp summary")
			pending = err != nil
		}
		if pending {
			if _, err := run(ctx, "systemctl", "restart", "frr"); err != nil {
				return err
			}
		}
	}
	if err := r.mark(systemFRROwned, true); err != nil {
		return err
	}
	r.checked = true
	if err := r.mark(systemFRRStarting, false); err != nil {
		return err
	}
	return r.mark(systemFRRPending, false)
}

func (r *systemRouter) remove(ctx context.Context) error {
	r.checked = false
	if !r.marked(systemFRROwned) && !r.marked(systemFRRStarting) {
		return nil
	}
	active, err := systemFRRActive(ctx)
	if err != nil {
		return err
	}
	if active {
		if _, err := run(ctx, "systemctl", "stop", "frr"); err != nil {
			return err
		}
	}
	if err := r.mark(systemFRRStarting, false); err != nil {
		return err
	}
	return r.mark(systemFRROwned, false)
}

func (r *systemRouter) show(ctx context.Context, command string) ([]byte, error) {
	return run(ctx, "vtysh", "-c", command)
}

func routerRawLXC(hostname string) string {
	return "lxc.namespace.share.net=1\nlxc.uts.name=" + hostname + "\nlxc.hook.start-host ="
}

func routerSpec(hostname string) string {
	sum := sha256.Sum256([]byte(routerRawLXC(hostname)))
	return FRRDigest + " " + hostname + " " + hex.EncodeToString(sum[:6])
}

const frrRemote = "kairo-quay-io"

var incus = func(ctx context.Context, args ...string) ([]byte, error) { return run(ctx, "incus", args...) }

func incusState(ctx context.Context, name string) (string, error) {
	out, err := incus(ctx, "list", "^"+regexp.QuoteMeta(name)+"$", "-f", "csv", "-c", "s")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

func (r incusRouter) state(ctx context.Context) (string, error) { return incusState(ctx, r.name) }

func (r incusRouter) apply(ctx context.Context, files map[string]string) error {
	active, err := systemFRRActive(ctx)
	if err != nil {
		return err
	}
	if active {
		return errors.New("the host's own frr service is active: Kairo's FRR is not started beside it (systemctl disable --now frr)")
	}
	changed, err := writeFiles(r.dir, files)
	if err != nil {
		return err
	}
	return r.converge(ctx, changed)
}

func (r incusRouter) converge(ctx context.Context, changed bool) error {
	state, err := r.state(ctx)
	if err != nil {
		return err
	}
	if state == "" {
		restored, err := r.restoreOld(ctx)
		if err != nil {
			return err
		}
		if restored {
			if state, err = r.state(ctx); err != nil {
				return err
			}
		}
	}
	if state != "" {
		spec, err := incus(ctx, "config", "get", r.name, "user.kairo.spec")
		if err != nil {
			return fmt.Errorf("the router's spec is not read, so it is left as it is: %w", err)
		}
		if strings.TrimSpace(string(spec)) != routerSpec(r.hostname) {
			return r.replace(ctx, strings.TrimSpace(string(spec)), state)
		}
	}
	switch {
	case state == "":
		if err := r.create(ctx, r.name, true); err != nil {
			return err
		}
		_, err = incus(ctx, "start", r.name)
	case state != "RUNNING":
		_, err = incus(ctx, "start", r.name)
	case changed:
		_, err = incus(ctx, "restart", r.name)
	}
	if err != nil {
		return err
	}
	return r.clearLeftovers(ctx)
}

func (r incusRouter) instance(ctx context.Context, name string) (exists, ours bool, err error) {
	state, err := incusState(ctx, name)
	if err != nil || state == "" {
		return false, false, err
	}
	for _, key := range []string{"user.kairo.router", "user.kairo.spec"} {
		out, err := incus(ctx, "config", "get", name, key)
		if err != nil {
			return true, false, err
		}
		if strings.TrimSpace(string(out)) != "" {
			return true, true, nil
		}
	}
	return true, false, nil
}

func (r incusRouter) restoreOld(ctx context.Context) (bool, error) {
	old := r.name + "-old"
	exists, ours, err := r.instance(ctx, old)
	if err != nil || !exists || !ours {
		return false, err
	}
	if _, err := incus(ctx, "rename", old, r.name); err != nil {
		return false, err
	}
	_, err = incus(ctx, "config", "set", r.name, "boot.autostart", "true")
	return true, err
}

func (r incusRouter) clearLeftovers(ctx context.Context) error {
	for _, name := range []string{r.name + "-next", r.name + "-old"} {
		exists, ours, err := r.instance(ctx, name)
		if err != nil {
			return err
		}
		if exists && ours {
			if _, err := incus(ctx, "delete", "--force", name); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r incusRouter) create(ctx context.Context, name string, autostart bool) error {
	if out, _ := incus(ctx, "remote", "list", "-f", "csv"); !strings.Contains("\n"+string(out), "\n"+frrRemote+",") {
		if _, err := incus(ctx, "remote", "add", frrRemote, "https://quay.io", "--protocol=oci", "--public"); err != nil {
			return err
		}
	}
	image := frrRemote + ":" + strings.TrimPrefix(FRRRepository, "quay.io/") + "@" + FRRDigest
	if _, err := incus(ctx, "init", image, name, "--quiet", "-c", "security.privileged=true",
		"-c", "raw.lxc="+routerRawLXC(r.hostname), "-c", "boot.autostart="+strconv.FormatBool(autostart), "-c", "user.kairo.router=true"); err != nil {
		return err
	}
	if _, err := incus(ctx, "config", "device", "add", name, "eth0", "none"); err != nil {
		return err
	}
	if _, err := incus(ctx, "config", "device", "add", name, "frr", "disk", "source="+r.dir, "path=/etc/frr"); err != nil {
		return err
	}
	_, err := incus(ctx, "config", "set", name, "user.kairo.spec", routerSpec(r.hostname))
	return err
}

func (r incusRouter) replace(ctx context.Context, was, state string) error {
	if digest, _, _ := strings.Cut(was, " "); digest == FRRDigest {
		if _, err := incus(ctx, "config", "set", r.name, "raw.lxc", routerRawLXC(r.hostname)); err != nil {
			return err
		}
		verb := "restart"
		if state != "RUNNING" {
			verb = "start"
		}
		if _, err := incus(ctx, verb, r.name); err != nil {
			return err
		}
		_, err := incus(ctx, "config", "set", r.name, "user.kairo.spec", routerSpec(r.hostname))
		return err
	}
	next, old := r.name+"-next", r.name+"-old"
	for _, name := range []string{next, old} {
		exists, ours, err := r.instance(ctx, name)
		if err != nil {
			return err
		}
		if exists && !ours {
			return fmt.Errorf("an Incus instance %s Kairo did not make is where the new router is staged: the running router is kept until it is renamed or removed", name)
		}
		if exists {
			if _, err := incus(ctx, "delete", "--force", name); err != nil {
				return err
			}
		}
	}
	if err := r.create(ctx, next, false); err != nil {
		_, _ = incus(ctx, "delete", "--force", next)
		return fmt.Errorf("the router for FRR %s is not made, so the running one is kept: %w", FRRDigest, err)
	}
	running := state == "RUNNING"
	back := func(cause error) error {
		errs := []error{cause}
		if _, err := incus(ctx, "rename", old, r.name); err != nil {
			errs = append(errs, err)
		}
		if _, err := incus(ctx, "config", "set", r.name, "boot.autostart", "true"); err != nil {
			errs = append(errs, err)
		}
		if running {
			if _, err := incus(ctx, "start", r.name); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
	if _, err := incus(ctx, "config", "set", r.name, "boot.autostart", "false"); err != nil {
		return err
	}
	if running {
		if _, err := incus(ctx, "stop", r.name, "--force"); err != nil {
			_, _ = incus(ctx, "config", "set", r.name, "boot.autostart", "true")
			return err
		}
	}
	if _, err := incus(ctx, "rename", r.name, old); err != nil {
		_, _ = incus(ctx, "config", "set", r.name, "boot.autostart", "true")
		if running {
			_, _ = incus(ctx, "start", r.name)
		}
		return err
	}
	if _, err := incus(ctx, "rename", next, r.name); err != nil {
		return back(err)
	}
	if _, err := incus(ctx, "start", r.name); err != nil {
		_, _ = incus(ctx, "delete", "--force", r.name)
		return back(fmt.Errorf("the router for FRR %s did not start, so the one before it runs again: %w", FRRDigest, err))
	}
	if _, err := incus(ctx, "config", "set", r.name, "boot.autostart", "true"); err != nil {
		return err
	}
	_, err := incus(ctx, "delete", "--force", old)
	return err
}

func (r incusRouter) remove(ctx context.Context) error {
	if state, err := r.state(ctx); err != nil || state == "" {
		return err
	}
	_, err := incus(ctx, "delete", "--force", r.name)
	return err
}

func (r incusRouter) show(ctx context.Context, command string) ([]byte, error) {
	return incus(ctx, "exec", r.name, "--", "vtysh", "-c", command)
}

type dockerRouter struct {
	name, hostname, dir string
}

func docker(ctx context.Context, args ...string) ([]byte, error) { return run(ctx, "docker", args...) }

func (r dockerRouter) apply(ctx context.Context, files map[string]string) error {
	changed, err := writeFiles(r.dir, files)
	if err != nil {
		return err
	}
	out, err := docker(ctx, "inspect", "-f", "{{.State.Running}} {{index .Config.Labels \"kairo.spec\"}}", r.name)
	if err == nil && !strings.HasSuffix(strings.TrimSpace(string(out)), " "+routerSpec(r.hostname)) {
		if _, err := docker(ctx, "rm", "-f", r.name); err != nil {
			return err
		}
		out, err = nil, errors.New("made again")
	}
	switch {
	case err != nil:
		_, err = docker(ctx, "run", "-d", "--name", r.name, "--hostname", r.hostname, "--network", "host", "--privileged",
			"--restart", "always", "--label", "kairo.spec="+routerSpec(r.hostname), "-v", r.dir+":/etc/frr", FRRRepository+"@"+FRRDigest)
		return err
	case !strings.HasPrefix(string(out), "true "):
		_, err = docker(ctx, "start", r.name)
		return err
	case changed:
		_, err = docker(ctx, "restart", r.name)
		return err
	}
	return nil
}

func (r dockerRouter) remove(ctx context.Context) error {
	if _, err := docker(ctx, "inspect", r.name); err != nil {
		return nil
	}
	_, err := docker(ctx, "rm", "-f", r.name)
	return err
}

func (r dockerRouter) show(ctx context.Context, command string) ([]byte, error) {
	return docker(ctx, "exec", r.name, "vtysh", "-c", command)
}

func (nlLink) guardIngress(ctx context.Context, names, iface, address string, vxlanPort int, reach []netip.AddrPort, hostBridges []hostBridge) error {
	cmd := exec.CommandContext(ctx, "nft", "-f", "-")
	cmd.Stdin = strings.NewReader(ingressRules(names, iface, address, vxlanPort, reach, hostBridges))
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("nft: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (nlLink) applyServicePolicy(ctx context.Context, table, rules string) error {
	cmd := exec.CommandContext(ctx, "nft", "-f", "-")
	cmd.Stdin = strings.NewReader(rules)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("nft: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (nlLink) removeServicePolicy(ctx context.Context, table string) error {
	cmd := exec.CommandContext(ctx, "nft", "-f", "-")
	cmd.Stdin = strings.NewReader(fmt.Sprintf("table bridge %[1]s {}\ndelete table bridge %[1]s\n", table))
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("nft: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (nlLink) takeServiceFlows(ctx context.Context, table string) ([]byte, error) {
	return run(ctx, "nft", "-j", "reset", "set", "bridge", table, "seen")
}

func (nlLink) takeSet(ctx context.Context, table, set string) ([]byte, error) {
	return run(ctx, "nft", "-j", "reset", "set", "bridge", table, set)
}

func (nlLink) attemptLANPorts(ctx context.Context, prefix, names string) (map[string]string, []string, error) {
	if _, err := exec.LookPath("incus"); err != nil {
		return map[string]string{}, nil, nil
	}
	body, err := incus(ctx, "query", "/1.0/instances?recursion=1&filter="+url.QueryEscape("name eq ^"+regexp.QuoteMeta(prefix)))
	if err != nil {
		return nil, nil, err
	}
	ports, bridges, err := lanPortsOf(body, prefix, names)
	if err != nil || len(bridges) != 0 {
		return ports, bridges, err
	}
	body, err = incus(ctx, "query", "/1.0/profiles/default")
	if err != nil {
		return nil, nil, err
	}
	bridges, err = profileBridges(body, names)
	return ports, bridges, err
}
