package fabric

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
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
	state   string
	config  map[string]string
	devices []string
}

type incusWorld struct {
	instances  map[string]*fakeInstance
	calls      []string
	failInit   bool
	failGet    bool
	failStart  func(name string, i *fakeInstance) bool
	failReady  func(name string, i *fakeInstance) bool
	failDelete func(name string) bool
}

func fakeIncusWorld(t *testing.T) *incusWorld {
	t.Helper()
	previous, within, every := incus, routerReadyWithin, routerReadyEvery
	t.Cleanup(func() { incus, routerReadyWithin, routerReadyEvery = previous, within, every })
	routerReadyWithin, routerReadyEvery = 30*time.Millisecond, 5*time.Millisecond
	w := &incusWorld{instances: map[string]*fakeInstance{}}
	missing := errors.New("Error: Instance not found")
	incus = func(_ context.Context, args ...string) ([]byte, error) {
		w.calls = append(w.calls, strings.Join(args, " "))
		switch args[0] {
		case "remote":
			return []byte(frrRemote + ",https://quay.io,oci,none,YES,NO,NO\n"), nil
		case "list":
			name := strings.ReplaceAll(strings.TrimSuffix(strings.TrimPrefix(args[1], "^"), "$"), `\`, "")
			if i := w.instances[name]; i != nil {
				return []byte(i.state + "\n"), nil
			}
			return nil, nil
		case "init":
			if w.failInit {
				return nil, errors.New("Failed getting remote image info: quay.io unreachable")
			}
			if w.instances[args[2]] != nil {
				return nil, errors.New("Error: Failed creating instance record: Instance is busy")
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
		case "config":
			name := args[2]
			if args[1] == "device" {
				name = args[3]
			}
			i := w.instances[name]
			if i == nil {
				return nil, missing
			}
			switch args[1] {
			case "get":
				if w.failGet {
					return nil, errors.New("Error: Failed to connect to the local Incus daemon")
				}
				return []byte(i.config[args[3]] + "\n"), nil
			case "set":
				i.config[args[3]] = args[4]
			case "device":
				i.devices = append(i.devices, strings.Join(args[4:], " "))
			}
			return nil, nil
		case "start", "restart":
			i := w.instances[args[1]]
			if i == nil {
				return nil, missing
			}
			if w.failStart != nil && w.failStart(args[1], i) {
				return nil, errors.New("Error: Failed to run: forkstart")
			}
			i.state = "RUNNING"
		case "stop":
			i := w.instances[args[1]]
			if i == nil {
				return nil, missing
			}
			i.state = "STOPPED"
		case "rename":
			i := w.instances[args[1]]
			if i == nil || w.instances[args[2]] != nil {
				return nil, errors.New("Error: rename refused")
			}
			delete(w.instances, args[1])
			w.instances[args[2]] = i
		case "delete":
			if w.failDelete != nil && w.failDelete(args[2]) {
				return nil, errors.New("Error: Failed deleting instance: device busy")
			}
			delete(w.instances, args[2])
		case "exec":
			i := w.instances[args[1]]
			if i == nil || i.state != "RUNNING" {
				return nil, errors.New("Error: Instance is not running")
			}
			if w.failReady != nil && w.failReady(args[1], i) {
				return nil, errors.New("bgpd is not running")
			}
		}
		return nil, nil
	}
	return w
}

func (w *incusWorld) router(name, spec, state string) *fakeInstance {
	i := &fakeInstance{state: state, config: map[string]string{"user.kairo.spec": spec, "boot.autostart": "true", "raw.lxc": "lxc.namespace.share.net=1"},
		devices: []string{"eth0 none", "frr disk source=/srv/kairo/frr path=/etc/frr"}}
	w.instances[name] = i
	return i
}

func (w *incusWorld) only(t *testing.T, spec string) {
	t.Helper()
	i := w.instances["kairo-frr"]
	if len(w.instances) != 1 || i == nil || i.state != "RUNNING" || i.config["user.kairo.spec"] != spec || i.config["boot.autostart"] != "true" {
		t.Fatalf("want only kairo-frr running with %q and autostart: %d instances, kairo-frr %+v; calls %q", spec, len(w.instances), i, w.calls)
	}
	if !slices.ContainsFunc(i.devices, func(d string) bool { return strings.Contains(d, "path=/etc/frr") }) {
		t.Fatalf("kairo-frr runs without its FRR configuration mounted: %+v", i.devices)
	}
}

func newRouter(t *testing.T) incusRouter {
	return incusRouter{name: "kairo-frr", hostname: "pve0", dir: t.TempDir()}
}

func TestANewRouterStartsWithItsConfigurationBeforeItIsSetToAutostart(t *testing.T) {
	w := fakeIncusWorld(t)
	sawAutostart := false
	w.failStart = func(_ string, i *fakeInstance) bool {
		sawAutostart = sawAutostart || i.config["boot.autostart"] != "false" || len(i.devices) < 2
		return false
	}
	if err := newRouter(t).converge(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sawAutostart {
		t.Fatalf("the router was started set to autostart, or before its devices were added: %q", w.calls)
	}
	w.only(t, routerSpec("pve0"))
	if !strings.Contains(w.instances["kairo-frr"].config["raw.lxc"], "lxc.hook.start-host =") {
		t.Fatalf("raw.lxc %q leaves Incus's start-host hooks", w.instances["kairo-frr"].config["raw.lxc"])
	}
}

func TestARouterOfTheSameImageIsReconfiguredInPlaceAndItsSpecKeptOnlyOnceRestarted(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", FRRDigest+" pve0", "RUNNING")
	r := newRouter(t)
	w.failStart = func(string, *fakeInstance) bool { return true }
	if err := r.converge(context.Background()); err == nil {
		t.Fatal("a failed restart reported as done")
	}
	if w.instances["kairo-frr"].config["user.kairo.spec"] == routerSpec("pve0") {
		t.Fatal("the new spec was kept though the router did not restart with it")
	}
	w.failStart = nil
	if err := r.converge(context.Background()); err != nil {
		t.Fatal(err)
	}
	w.only(t, routerSpec("pve0"))
	if slices.ContainsFunc(w.calls, func(c string) bool { return strings.HasPrefix(c, "init") || strings.HasPrefix(c, "delete") }) {
		t.Fatalf("a router of the same image was made again: %q", w.calls)
	}
}

func TestARouterOfANewImageReplacesTheOldOneOnceItAnswers(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", "sha256:old pve0", "RUNNING")
	staged := false
	w.failStart = func(name string, i *fakeInstance) bool {
		staged = staged || i.config["boot.autostart"] == "false" && i.config["user.kairo.spec"] == routerSpec("pve0")
		return false
	}
	if err := newRouter(t).converge(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !staged {
		t.Fatalf("the new router was started set to autostart, so a reboot could start two routers: %q", w.calls)
	}
	w.only(t, routerSpec("pve0"))
}

func TestARouterWhoseNewImageCannotBeMadeKeepsTheOldOne(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", "sha256:old pve0", "RUNNING")
	w.failInit = true
	err := newRouter(t).converge(context.Background())
	if err == nil || !strings.Contains(err.Error(), "the running one is kept") {
		t.Fatalf("error %v", err)
	}
	w.only(t, "sha256:old pve0")
}

func TestARouterWhoseNewImageDoesNotAnswerGivesWayToTheOldOneAndIsNotTriedAgainAtOnce(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", "sha256:old pve0", "RUNNING")
	w.failReady = func(_ string, i *fakeInstance) bool { return i.config["user.kairo.spec"] == routerSpec("pve0") }
	r := newRouter(t)
	err := r.converge(context.Background())
	if err == nil || !strings.Contains(err.Error(), "the one before it runs again") {
		t.Fatalf("error %v", err)
	}
	w.only(t, "sha256:old pve0")
	w.calls = nil
	if err := r.converge(context.Background()); err != nil {
		t.Fatalf("tried again at once: %v", err)
	}
	if slices.ContainsFunc(w.calls, func(c string) bool { return strings.HasPrefix(c, "init") || strings.HasPrefix(c, "stop") }) {
		t.Fatalf("an image that did not answer was tried again at once: %q", w.calls)
	}
	if err := r.mark(incusImageFailed, FRRDigest+" "+strconv.FormatInt(time.Now().Add(-routerRetryAfter-time.Minute).Unix(), 10)); err != nil {
		t.Fatal(err)
	}
	w.failReady = nil
	if err := r.converge(context.Background()); err != nil {
		t.Fatal(err)
	}
	w.only(t, routerSpec("pve0"))
	if _, failed := r.marker(incusImageFailed); failed {
		t.Fatal("the failure is still remembered once the image runs")
	}
}

func TestAReplacementInterruptedOnceTheOldRouterWasStoppedStartsItBeforeTryingAgain(t *testing.T) {
	for _, initFails := range []bool{false, true} {
		w := fakeIncusWorld(t)
		w.router("kairo-frr-old", "sha256:old pve0", "STOPPED").config["boot.autostart"] = "false"
		w.instances["kairo-frr-next"] = &fakeInstance{state: "STOPPED", config: map[string]string{"user.kairo.router": "true", "boot.autostart": "false"}}
		w.failInit = initFails
		err := newRouter(t).converge(context.Background())
		if initFails {
			if err == nil {
				t.Fatal("the new image's failure not reported")
			}
			w.only(t, "sha256:old pve0")
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		w.only(t, routerSpec("pve0"))
	}
}

func TestAPromotionInterruptedAfterTheRenameIsFinishedOrUndone(t *testing.T) {
	for _, answers := range []bool{true, false} {
		w := fakeIncusWorld(t)
		w.router("kairo-frr-old", "sha256:old pve0", "STOPPED").config["boot.autostart"] = "false"
		w.router("kairo-frr", routerSpec("pve0"), "STOPPED").config["boot.autostart"] = "false"
		if !answers {
			w.failReady = func(_ string, i *fakeInstance) bool { return i.config["user.kairo.spec"] == routerSpec("pve0") }
		}
		err := newRouter(t).converge(context.Background())
		if answers {
			if err != nil {
				t.Fatal(err)
			}
			w.only(t, routerSpec("pve0"))
			continue
		}
		if err == nil {
			t.Fatal("a promoted router that does not answer reported as done")
		}
		w.only(t, "sha256:old pve0")
	}
}

func TestARollbackWhoseDeleteFailsTouchesNothingElseAndIsTakenUpAgain(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", "sha256:old pve0", "RUNNING")
	w.failReady = func(_ string, i *fakeInstance) bool { return i.config["user.kairo.spec"] == routerSpec("pve0") }
	w.failDelete = func(name string) bool { return name == "kairo-frr" }
	r := newRouter(t)
	if err := r.converge(context.Background()); err == nil {
		t.Fatal("a failed rollback reported as done")
	}
	if w.instances["kairo-frr-old"] == nil || w.instances["kairo-frr-old"].config["user.kairo.spec"] != "sha256:old pve0" {
		t.Fatalf("the router before was renamed over the broken one, or lost: %q", w.calls)
	}
	w.failDelete = nil
	if err := r.converge(context.Background()); err == nil {
		t.Fatal("the promotion was finished though its router does not answer")
	}
	w.only(t, "sha256:old pve0")
}

func TestAnInstanceKairoDidNotMakeIsNeverReplacedOrRemoved(t *testing.T) {
	w := fakeIncusWorld(t)
	w.instances["kairo-frr"] = &fakeInstance{state: "RUNNING", config: map[string]string{}}
	if err := newRouter(t).converge(context.Background()); err == nil || !strings.Contains(err.Error(), "Kairo did not make") {
		t.Fatalf("error %v", err)
	}
	w2 := fakeIncusWorld(t)
	w2.router("kairo-frr", "sha256:old pve0", "RUNNING")
	w2.instances["kairo-frr-next"] = &fakeInstance{state: "RUNNING", config: map[string]string{}}
	if err := newRouter(t).converge(context.Background()); err == nil || !strings.Contains(err.Error(), "Kairo did not make") {
		t.Fatalf("error %v", err)
	}
	if w2.instances["kairo-frr-next"] == nil || w2.instances["kairo-frr"].state != "RUNNING" {
		t.Fatalf("an instance Kairo did not make was removed, or the router stopped: %q", w2.calls)
	}
	for _, c := range append(w.calls, w2.calls...) {
		if strings.HasPrefix(c, "delete") || strings.HasPrefix(c, "stop") || strings.HasPrefix(c, "rename") {
			t.Fatalf("an instance Kairo did not make was touched: %q", c)
		}
	}
}

func TestARestartPendingSurvivesARouterNotRead(t *testing.T) {
	w := fakeIncusWorld(t)
	w.router("kairo-frr", routerSpec("pve0"), "RUNNING")
	r := newRouter(t)
	if err := r.mark(incusRestartPending, "kairo"); err != nil {
		t.Fatal(err)
	}
	w.failGet = true
	if err := r.converge(context.Background()); err == nil || !strings.Contains(err.Error(), "is not read") {
		t.Fatalf("error %v", err)
	}
	if slices.ContainsFunc(w.calls, func(c string) bool {
		return strings.HasPrefix(c, "init") || strings.HasPrefix(c, "delete") || strings.HasPrefix(c, "stop") || strings.HasPrefix(c, "restart")
	}) {
		t.Fatalf("a router that could not be read was changed: %q", w.calls)
	}
	w.failGet = false
	if err := r.converge(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(w.calls, "restart kairo-frr") {
		t.Fatalf("the restart the new files need was lost: %q", w.calls)
	}
	if _, pending := r.marker(incusRestartPending); pending {
		t.Fatal("the restart is still pending once done")
	}
	w.calls = nil
	if err := r.converge(context.Background()); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(w.calls, "restart kairo-frr") {
		t.Fatalf("restarted again without new files: %q", w.calls)
	}
}
