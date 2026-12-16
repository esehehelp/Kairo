package fabric

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestTheOSFRRLogsToSyslog(t *testing.T) {
	files := systemFiles(map[string]string{"frr.conf": "hostname a\nlog stdout informational\n neighbor fabric update-source 10.200.0.4\n neighbor fabric bfd\n", "daemons": "zebra=yes\n"})
	if !strings.Contains(files["frr.conf"], "log syslog informational") || strings.Contains(files["frr.conf"], "log stdout") || files["daemons"] != "zebra=yes\n" {
		t.Fatalf("files %q", files)
	}
	if strings.Contains(files["frr.conf"], "bfd") || !strings.Contains(files["frr.conf"], "update-source") {
		t.Fatalf("the OS FRR keeps BFD, which holds its BGP down until a reflector it never reached answers: %q", files["frr.conf"])
	}
}

func TestKairosFRRContainerRunsNoDHCPOnTheHostItShares(t *testing.T) {
	raw := routerRawLXC("pve0")
	lines := strings.Split(raw, "\n")
	if !slices.Contains(lines, "lxc.namespace.share.net=1") || !slices.Contains(lines, "lxc.uts.name=pve0") {
		t.Fatalf("raw.lxc %q", raw)
	}
	if lines[len(lines)-1] != "lxc.hook.start-host =" {
		t.Fatalf("raw.lxc %q does not end by clearing the start-host hooks, so Incus's OCI DHCP client runs on every host interface", raw)
	}
	if routerSpec("pve0") == FRRDigest+" pve0" {
		t.Fatal("the spec of a router made before the hooks were cleared still matches, so it is not made again")
	}
}

type fakeInstance struct {
	state  string
	config map[string]string
}

type incusWorld struct {
	instances map[string]*fakeInstance
	calls     []string
	failInit  bool
	failStart func(name string, i *fakeInstance) bool
	failGet   bool
}

func fakeIncusWorld(t *testing.T) *incusWorld {
	t.Helper()
	previous := incus
	t.Cleanup(func() { incus = previous })
	w := &incusWorld{instances: map[string]*fakeInstance{}}
	incus = func(_ context.Context, args ...string) ([]byte, error) {
		w.calls = append(w.calls, strings.Join(args, " "))
		switch args[0] {
		case "remote":
			return []byte(frrRemote + ",https://quay.io,oci,none,YES,NO,NO\n"), nil
		case "list":
			name := strings.TrimSuffix(strings.TrimPrefix(args[1], "^"), "$")
			if i := w.instances[strings.ReplaceAll(name, `\`, "")]; i != nil {
				return []byte(i.state + "\n"), nil
			}
			return nil, nil
		case "init":
			if w.failInit {
				return nil, errors.New("Failed getting remote image info: quay.io unreachable")
			}
			i := &fakeInstance{state: "STOPPED", config: map[string]string{}}
			for n := 3; n+1 < len(args); n++ {
				if args[n] == "-c" {
					key, value, _ := strings.Cut(args[n+1], "=")
					i.config[key] = value
				}
			}
			w.instances[args[2]] = i
			return nil, nil
		}
		i := w.instances[args[len(args)-1]]
		if len(args) > 2 {
			if found := w.instances[args[2]]; found != nil && (args[0] == "config" || args[0] == "rename") {
				i = found
			}
			if args[0] == "rename" || args[0] == "stop" || args[0] == "delete" {
				i = w.instances[args[1]]
				if args[0] == "delete" {
					i = w.instances[args[2]]
				}
			}
		}
		switch args[0] {
		case "config":
			name := args[2]
			if args[1] == "device" {
				name = args[3]
			}
			i = w.instances[name]
			if i == nil {
				return nil, errors.New("Error: Instance not found")
			}
			switch args[1] {
			case "get":
				if w.failGet {
					return nil, errors.New("Error: Failed to connect to the local Incus daemon")
				}
				return []byte(i.config[args[3]] + "\n"), nil
			case "set":
				i.config[args[3]] = args[4]
			}
			return nil, nil
		case "start", "restart":
			if i == nil {
				return nil, errors.New("Error: Instance not found")
			}
			if w.failStart != nil && w.failStart(args[1], i) {
				return nil, errors.New("Error: Failed to run: forkstart")
			}
			i.state = "RUNNING"
		case "stop":
			if i == nil {
				return nil, errors.New("Error: Instance not found")
			}
			i.state = "STOPPED"
		case "rename":
			if i == nil || w.instances[args[2]] != nil {
				return nil, errors.New("Error: rename refused")
			}
			delete(w.instances, args[1])
			w.instances[args[2]] = i
		case "delete":
			delete(w.instances, args[2])
		}
		return nil, nil
	}
	return w
}

func (w *incusWorld) router(name, spec, state string) {
	w.instances[name] = &fakeInstance{state: state, config: map[string]string{"user.kairo.spec": spec, "boot.autostart": "true", "raw.lxc": "lxc.namespace.share.net=1"}}
}

func TestARouterOfTheSameImageIsReconfiguredInPlaceAndItsSpecKeptOnlyOnceRestarted(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", FRRDigest+" pve0", "RUNNING")
	r := incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
	w.failStart = func(string, *fakeInstance) bool { return true }
	if err := r.converge(context.Background(), false); err == nil {
		t.Fatal("a failed restart reported as done")
	}
	if got := w.instances["kairo-frr"].config["user.kairo.spec"]; got == routerSpec("pve0") {
		t.Fatal("the new spec was kept though the router did not restart with it")
	}
	w.failStart = nil
	if err := r.converge(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	i := w.instances["kairo-frr"]
	if i.config["user.kairo.spec"] != routerSpec("pve0") || i.config["raw.lxc"] != routerRawLXC("pve0") || i.state != "RUNNING" || len(w.instances) != 1 {
		t.Fatalf("reconfigured in place: %+v %d instances", i, len(w.instances))
	}
	if slices.ContainsFunc(w.calls, func(c string) bool { return strings.HasPrefix(c, "init") || strings.HasPrefix(c, "delete") }) {
		t.Fatalf("a router of the same image was made again: %q", w.calls)
	}
}

func TestARouterOfANewImageReplacesTheOldOneOnceItRuns(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", "sha256:old pve0", "RUNNING")
	r := incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
	staged := false
	w.failStart = func(name string, i *fakeInstance) bool {
		staged = staged || i.config["boot.autostart"] == "false" && i.config["user.kairo.spec"] == routerSpec("pve0")
		return false
	}
	if err := r.converge(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	i := w.instances["kairo-frr"]
	if len(w.instances) != 1 || i == nil || i.state != "RUNNING" || i.config["user.kairo.spec"] != routerSpec("pve0") || i.config["boot.autostart"] != "true" || i.config["user.kairo.router"] != "true" {
		t.Fatalf("after the replacement: %+v %d instances", i, len(w.instances))
	}
	if !staged {
		t.Fatalf("the new router was started with boot.autostart on, so a reboot could start two routers: %q", w.calls)
	}
	if !strings.Contains(i.config["raw.lxc"], "lxc.hook.start-host =") {
		t.Fatalf("the new router's raw.lxc %q leaves Incus's start-host hooks", i.config["raw.lxc"])
	}
}

func TestARouterWhoseNewImageDoesNotStartGivesWayToTheOldOneAgain(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", "sha256:old pve0", "RUNNING")
	r := incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
	w.failStart = func(name string, i *fakeInstance) bool { return i.config["user.kairo.spec"] == routerSpec("pve0") }
	err := r.converge(context.Background(), false)
	if err == nil || !strings.Contains(err.Error(), "the one before it runs again") {
		t.Fatalf("error %v", err)
	}
	i := w.instances["kairo-frr"]
	if len(w.instances) != 1 || i == nil || i.state != "RUNNING" || i.config["user.kairo.spec"] != "sha256:old pve0" || i.config["boot.autostart"] != "true" {
		t.Fatalf("after a replacement that did not start: %+v %d instances", i, len(w.instances))
	}
}

func TestARouterWhoseNewImageCannotBeMadeKeepsTheOldOne(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", "sha256:old pve0", "RUNNING")
	w.failInit = true
	r := incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
	err := r.converge(context.Background(), false)
	if err == nil || !strings.Contains(err.Error(), "the running one is kept") {
		t.Fatalf("error %v", err)
	}
	i := w.instances["kairo-frr"]
	if len(w.instances) != 1 || i.state != "RUNNING" || i.config["boot.autostart"] != "true" {
		t.Fatalf("the running router was touched though its replacement was not made: %+v %q", i, w.calls)
	}
}

func TestAReplacementInterruptedAfterTheOldRouterWasRenamedIsTakenUpAgain(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr-old", "sha256:old pve0", "STOPPED")
	w.instances["kairo-frr-old"].config["boot.autostart"] = "false"
	w.instances["kairo-frr-next"] = &fakeInstance{state: "STOPPED", config: map[string]string{"user.kairo.router": "true", "boot.autostart": "false"}}
	r := incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
	if err := r.converge(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	i := w.instances["kairo-frr"]
	if len(w.instances) != 1 || i == nil || i.state != "RUNNING" || i.config["user.kairo.spec"] != routerSpec("pve0") || i.config["boot.autostart"] != "true" {
		t.Fatalf("after taking up an interrupted replacement: %+v %d instances %q", i, len(w.instances), w.calls)
	}
}

func TestAnInstanceKairoDidNotMakeIsNotRemovedToStageARouter(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", "sha256:old pve0", "RUNNING")
	w.instances["kairo-frr-next"] = &fakeInstance{state: "RUNNING", config: map[string]string{}}
	r := incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
	err := r.converge(context.Background(), false)
	if err == nil || !strings.Contains(err.Error(), "Kairo did not make") {
		t.Fatalf("error %v", err)
	}
	if w.instances["kairo-frr-next"] == nil || w.instances["kairo-frr"].state != "RUNNING" {
		t.Fatalf("an instance Kairo did not make was removed, or the router stopped: %q", w.calls)
	}
}

func TestARouterWhoseSpecCannotBeReadIsLeftAsItIs(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", routerSpec("pve0"), "RUNNING")
	w.failGet = true
	r := incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
	if err := r.converge(context.Background(), true); err == nil || !strings.Contains(err.Error(), "spec is not read") {
		t.Fatalf("error %v", err)
	}
	if slices.ContainsFunc(w.calls, func(c string) bool {
		return strings.HasPrefix(c, "init") || strings.HasPrefix(c, "delete") || strings.HasPrefix(c, "stop") || strings.HasPrefix(c, "restart")
	}) {
		t.Fatalf("a router whose spec could not be read was replaced or restarted: %q", w.calls)
	}
}
