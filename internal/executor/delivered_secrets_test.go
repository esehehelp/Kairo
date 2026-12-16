package executor

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestDeliveredSecretsAreWrittenOnlyToATmpfsAndRemoved(t *testing.T) {
	root, onTmpfs := secretsRoot, secretsOnTmpfs
	t.Cleanup(func() { secretsRoot, secretsOnTmpfs = root, onTmpfs })
	secretsRoot = filepath.Join(t.TempDir(), "secrets")
	secretsOnTmpfs = func(*os.File) error { return errors.New("a disk") }
	selector := json.RawMessage(`{"container":true,"delivered_secrets":["kinf-router"]}`)
	delivered := map[string]map[string][]byte{"kinf-router": {"key": []byte("v"), "nodes/pve0.key": []byte("n")}}
	if _, err := deliverSecrets("ex1", "att_1", selector, delivered); err == nil || !strings.Contains(err.Error(), "never written to a disk") {
		t.Fatalf("written to a disk: %v", err)
	}
	secretsOnTmpfs = func(*os.File) error { return nil }
	if m, err := deliverSecrets("ex1", "att_1", json.RawMessage(`{"container":true}`), nil); err != nil || len(m) != 0 {
		t.Fatalf("nothing to deliver: %v %v", m, err)
	}
	if _, err := deliverSecrets("ex1", "att_1", selector, nil); err == nil || !strings.Contains(err.Error(), "not delivered") {
		t.Fatalf("a missing secret: %v", err)
	}
	if _, err := deliverSecrets("ex1", "att_1", selector, map[string]map[string][]byte{"kinf-router": {"../key": []byte("v")}}); err == nil {
		t.Fatal("a file name with a path accepted")
	}
	mounts, err := deliverSecrets("ex1", "att_1", selector, delivered)
	if err != nil {
		t.Fatal(err)
	}
	if len(mounts) != 1 || mounts[0].Path != containerSecrets+"/kinf-router" || !mounts[0].ReadOnly || !mounts[0].Secret {
		t.Fatalf("mounts %+v", mounts)
	}
	body, err := os.ReadFile(filepath.Join(mounts[0].Source, "key"))
	if err != nil || string(body) != "v" {
		t.Fatalf("written %q %v", body, err)
	}
	if body, err := os.ReadFile(filepath.Join(mounts[0].Source, "nodes", "pve0.key")); err != nil || string(body) != "n" {
		t.Fatalf("nested %q %v", body, err)
	}
	if _, err := deliverSecrets("ex1", "att_3", selector, map[string]map[string][]byte{"kinf-router": {"a/../../x": []byte("v")}}); err == nil {
		t.Fatal("a path out of the secret accepted")
	}
	if runtime.GOOS == "linux" {
		if info, err := os.Stat(filepath.Join(mounts[0].Source, "key")); err != nil || info.Mode().Perm() != 0o400 {
			t.Fatalf("mode %v %v", info.Mode(), err)
		}
	}
	if err := removeAttemptSecrets("ex1", "att_1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(secretsRoot, "ex1", "att_1")); !os.IsNotExist(err) {
		t.Fatalf("left after the attempt: %v", err)
	}
	if attemptSecretsDir("ex1", "../x") != "" || attemptSecretsDir("ex1", "") != "" || attemptSecretsDir("..", "att_1") != "" {
		t.Fatal("an id outside the root")
	}
	if _, err := deliverSecrets("ex2", "att_2", selector, delivered); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "linux" {
		if info, err := os.Stat(secretsRoot); err != nil || info.Mode().Perm() != 0o700 {
			t.Fatalf("root mode %v %v", info.Mode(), err)
		}
	}
	if err := removeAttemptSecrets("ex1", "att_2"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(secretsRoot, "ex2", "att_2", "kinf-router", "key")); err != nil {
		t.Fatalf("another executor's attempt lost its secret: %v", err)
	}
}

func secretsUnderTest(t *testing.T) (checked *[]string) {
	t.Helper()
	root, onTmpfs := secretsRoot, secretsOnTmpfs
	t.Cleanup(func() { secretsRoot, secretsOnTmpfs = root, onTmpfs })
	secretsRoot = filepath.Join(t.TempDir(), "secrets")
	var names []string
	secretsOnTmpfs = func(f *os.File) error {
		names = append(names, f.Name())
		return nil
	}
	return &names
}

func TestASecretsDirectoryIsNamedOnlyByAnAttemptID(t *testing.T) {
	secretsUnderTest(t)
	selector := json.RawMessage(`{"container":true,"delivered_secrets":["s"]}`)
	if _, err := deliverSecrets("ex1", "att_1", selector, map[string]map[string][]byte{"s": {"key": []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"/", "\\", "..", "a/b", "a b", ""} {
		if pathElement(id) && id != "a b" || attemptSecretsDir("ex1", id) != "" {
			t.Fatalf("%q names a secrets directory", id)
		}
		if err := removeAttemptSecrets("ex1", id); err != nil {
			t.Fatalf("%q: %v", id, err)
		}
		if _, err := deliverSecrets("ex1", id, selector, map[string]map[string][]byte{"s": {"key": []byte("v")}}); err == nil {
			t.Fatalf("secrets delivered for attempt %q", id)
		}
	}
	if body, err := os.ReadFile(filepath.Join(secretsRoot, "ex1", "att_1", "s", "key")); err != nil || string(body) != "v" {
		t.Fatalf("another attempt's secret, after ids that are no attempt's: %q %v", body, err)
	}
}

func TestASecretDeliveryThatFailsLeavesNothingAndChecksItsOwnDirectory(t *testing.T) {
	checked := secretsUnderTest(t)
	selector := json.RawMessage(`{"container":true,"delivered_secrets":["a","b"]}`)
	if _, err := deliverSecrets("ex1", "att_1", selector, map[string]map[string][]byte{"a": {"key": []byte("v")}}); err == nil || !strings.Contains(err.Error(), "not delivered") {
		t.Fatalf("a delivery with a secret missing: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(secretsRoot, "ex1", "att_1")); !os.IsNotExist(err) {
		t.Fatalf("a failed delivery left its directory: %v", err)
	}
	if len(*checked) != 1 || !strings.Contains((*checked)[0], "att_1") {
		t.Fatalf("checked for a tmpfs: %v, not the attempt's own directory", *checked)
	}
	if err := os.WriteFile(filepath.Join(secretsRoot, "ex1", "att_2"), []byte("left"), 0o600); err != nil {
		t.Fatal(err)
	}
	both := map[string]map[string][]byte{"a": {"key": []byte("v")}, "b": {"x/y": []byte("w")}}
	if _, err := deliverSecrets("ex1", "att_2", selector, both); err != nil {
		t.Fatalf("a delivery over an entry left in its place: %v", err)
	}
	if body, err := os.ReadFile(filepath.Join(secretsRoot, "ex1", "att_2", "b", "x", "y")); err != nil || string(body) != "w" {
		t.Fatalf("written %q %v", body, err)
	}
}

func TestSecretsAreNotWrittenThroughALink(t *testing.T) {
	secretsUnderTest(t)
	outside := t.TempDir()
	if err := os.MkdirAll(secretsRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(secretsRoot, "ex1")); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	selector := json.RawMessage(`{"container":true,"delivered_secrets":["s"]}`)
	if _, err := deliverSecrets("ex1", "att_1", selector, map[string]map[string][]byte{"s": {"key": []byte("v")}}); err == nil {
		t.Fatal("secrets written through a link")
	}
	if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
		t.Fatalf("written where the link points: %v %v", entries, err)
	}
}

func TestTheSecretsTmpfsIsMountedWithoutSwapWhenItCanBe(t *testing.T) {
	info := "22 1 0:21 / /run rw,nosuid,nodev shared:5 - tmpfs tmpfs rw,size=1600k,mode=755\n" +
		"40 22 0:40 / /run/kairo/secrets rw,nosuid,nodev,noexec shared:20 - tmpfs tmpfs rw,mode=700\n" +
		"41 22 0:41 / /run/with\\040space rw shared:21 - tmpfs tmpfs rw,noswap\n"
	mounts := parseMountinfo(info)
	if m, ok := mountAt(mounts, "/run/with space"); !ok || !m.has("noswap") || m.fstype != "tmpfs" {
		t.Fatalf("mounts %+v", mounts)
	}
	noswap := parseMountinfo(strings.Replace(info, "rw,mode=700", "rw,mode=700,noswap", 1))
	root := "/run/kairo/secrets"
	for _, c := range []struct {
		name                             string
		mounts                           []mountEntry
		swap, inUse, mayMount, hasNoswap bool
		want                             secretsMountPlan
	}{
		{"mounted without swap", noswap, true, true, true, true, secretsMountPlan{}},
		{"swap off", mounts, false, false, true, true, secretsMountPlan{}},
		{"may be swapped, in use", mounts[:1], true, true, true, true, secretsMountPlan{warn: "they are on a tmpfs that may be swapped out; one without swap is mounted for them once no attempt holds secrets there"}},
		{"may be swapped, unused", mounts, true, false, true, true, secretsMountPlan{warn: "something other than a tmpfs without swap is mounted for them; it is left as it is"}},
		{"no own mount", mounts[:1], true, false, true, true, secretsMountPlan{mount: true}},
		{"not root", mounts[:1], true, false, false, true, secretsMountPlan{warn: "they are on a tmpfs that may be swapped out, and this agent cannot mount one without swap (it is not root in the host's mount namespace)"}},
		{"old kernel", mounts[:1], true, false, true, false, secretsMountPlan{warn: "they are on a tmpfs that may be swapped out: this kernel mounts none without swap (noswap needs Linux 6.4)"}},
	} {
		if got := planSecretsMount(c.mounts, root, c.swap, c.inUse, c.mayMount, c.hasNoswap); got != c.want {
			t.Fatalf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
	for release, want := range map[string]bool{"7.0.14-25-pve": true, "6.4.0": true, "6.3.13-1-pve": false, "5.15.0-91-generic": false, "6.10": true, "x": false} {
		if kernelHasNoswap(release) != want {
			t.Fatalf("%s: noswap %v", release, !want)
		}
	}
	if !swapMayBeOn(nil, errors.New("not read")) || swapMayBeOn([]byte("Filename\tType\tSize\tUsed\tPriority\n"), nil) {
		t.Fatal("swap not read taken as off, or none read as on")
	}
	if swapActive("Filename\tType\tSize\tUsed\tPriority\n") || !swapActive("Filename\tType\tSize\tUsed\tPriority\n/dev/dm-0 partition 8388604 0 -2\n") {
		t.Fatal("swaps read wrong")
	}
	dir := t.TempDir()
	if used, err := secretsInUse(filepath.Join(dir, "none")); err != nil || used {
		t.Fatalf("no secrets directory: %v %v", used, err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "ex1"), 0o700); err != nil {
		t.Fatal(err)
	}
	if used, err := secretsInUse(dir); err != nil || used {
		t.Fatalf("an executor directory with no attempt: %v %v", used, err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "ex1", "att_1"), 0o700); err != nil {
		t.Fatal(err)
	}
	if used, err := secretsInUse(dir); err != nil || !used {
		t.Fatalf("an attempt's secrets: %v %v", used, err)
	}
}

func TestADeliveryWaitsForTheSecretsMountToChange(t *testing.T) {
	var seen []string
	secretsUnderTest(t)
	mounted := false
	secretsOnTmpfs = func(*os.File) error {
		if mounted {
			seen = append(seen, "after")
		} else {
			seen = append(seen, "before")
		}
		return nil
	}
	checked, release := make(chan struct{}), make(chan struct{})
	saved := secretsMountChecked
	t.Cleanup(func() { secretsMountChecked = saved })
	secretsMountChecked = func() {
		close(checked)
		<-release
	}
	changed := make(chan struct{})
	go func() {
		defer close(changed)
		changeSecretsMount(func(inUse bool, err error) {
			if err != nil || inUse {
				t.Errorf("in use %v %v", inUse, err)
			}
			mounted = true
		})
	}()
	<-checked
	delivered := make(chan error, 1)
	go func() {
		_, err := deliverSecrets("ex1", "att_1", json.RawMessage(`{"container":true,"delivered_secrets":["s"]}`), map[string]map[string][]byte{"s": {"key": []byte("v")}})
		delivered <- err
	}()
	select {
	case err := <-delivered:
		t.Fatalf("delivered while the mount was being changed: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	<-changed
	if err := <-delivered; err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || seen[0] != "after" {
		t.Fatalf("delivery checked its directory %v the mount changed", seen)
	}
}

func TestSecretsWithAMountUnderThemAreNotRemoved(t *testing.T) {
	secretsUnderTest(t)
	selector := json.RawMessage(`{"container":true,"delivered_secrets":["s"]}`)
	if _, err := deliverSecrets("ex1", "att_1", selector, map[string]map[string][]byte{"s": {"key": []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	saved := mountsUnderFn
	t.Cleanup(func() { mountsUnderFn = saved })
	mountsUnderFn = func(dir string) ([]string, error) { return []string{dir + "/s/bound"}, nil }
	if err := removeAttemptSecrets("ex1", "att_1"); err == nil || !strings.Contains(err.Error(), "is mounted there") {
		t.Fatalf("secrets with a mount under them removed: %v", err)
	}
	if _, err := deliverSecrets("ex1", "att_1", selector, map[string]map[string][]byte{"s": {"key": []byte("v")}}); err == nil {
		t.Fatal("a leftover with a mount under it removed to deliver again")
	}
	if body, err := os.ReadFile(filepath.Join(secretsRoot, "ex1", "att_1", "s", "key")); err != nil || string(body) != "v" {
		t.Fatalf("what is under a mount: %q %v", body, err)
	}
}

func TestAFreshDeliveryNeedsNoMountsAndALeftoverIsRemovedOnlyIfItCanBeMadeSafe(t *testing.T) {
	secretsUnderTest(t)
	saved := mountsUnderFn
	t.Cleanup(func() { mountsUnderFn = saved })
	mountsUnderFn = func(string) ([]string, error) { return nil, errors.New("mounts not read") }
	selector := json.RawMessage(`{"container":true,"delivered_secrets":["s"]}`)
	secret := map[string]map[string][]byte{"s": {"key": []byte("v")}}
	if _, err := deliverSecrets("ex1", "att_1", selector, secret); err != nil {
		t.Fatalf("a delivery with nothing left before it, with mounts not read: %v", err)
	}
	if _, err := deliverSecrets("ex1", "att_1", selector, secret); err == nil || !strings.Contains(err.Error(), "mounts not read") {
		t.Fatalf("a delivery over a leftover whose mounts are not read: %v", err)
	}
	if body, err := os.ReadFile(filepath.Join(secretsRoot, "ex1", "att_1", "s", "key")); err != nil || string(body) != "v" {
		t.Fatalf("the leftover: %q %v", body, err)
	}
}

func TestRemovingSecretsStopsAtAnotherMount(t *testing.T) {
	secretsUnderTest(t)
	selector := json.RawMessage(`{"container":true,"delivered_secrets":["s","t"]}`)
	if _, err := deliverSecrets("ex1", "att_1", selector, map[string]map[string][]byte{"s": {"key": []byte("v")}, "t": {"inner/key": []byte("w")}}); err != nil {
		t.Fatal(err)
	}
	saved := mountIDOf
	t.Cleanup(func() { mountIDOf = saved })
	mountIDOf = func(parent *os.Root, name string) (uint64, error) {
		if name == "inner" {
			return 2, nil
		}
		return 1, nil
	}
	if err := removeAttemptSecrets("ex1", "att_1"); err == nil || !strings.Contains(err.Error(), "is on another mount") {
		t.Fatalf("a removal reaching another mount: %v", err)
	}
	if body, err := os.ReadFile(filepath.Join(secretsRoot, "ex1", "att_1", "t", "inner", "key")); err != nil || string(body) != "w" {
		t.Fatalf("what is on the other mount: %q %v", body, err)
	}
	mountIDOf = func(*os.Root, string) (uint64, error) { return 1, nil }
	if err := removeAttemptSecrets("ex1", "att_1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(secretsRoot, "ex1", "att_1")); !os.IsNotExist(err) {
		t.Fatalf("left: %v", err)
	}
}
