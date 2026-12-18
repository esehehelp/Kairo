package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const daemonBase = `
[node]
id = "host"
name = "host"
`

var testKind = map[string]string{"windows": "wslc"}[runtime.GOOS]

func init() {
	if testKind == "" {
		testKind = "incus"
	}
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kairo.toml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDaemonTransportRules(t *testing.T) {
	tlsFiles := "tls_cert_file = \"server.pem\"\ntls_key_file = \"server-key.pem\"\ntls_ca_file = \"ca.pem\"\n"
	for _, c := range []struct {
		name, head, wantErr string
	}{
		{"loopback http", `listen = "127.0.0.1:7474"`, ""},
		{"localhost http", `listen = "localhost:7474"`, ""},
		{"lan http refused", `listen = "0.0.0.0:7474"`, "reachable from other hosts"},
		{"empty host refused", `listen = ":7474"`, "reachable from other hosts"},
		{"lan http allowed explicitly", "listen = \"0.0.0.0:7474\"\ninsecure_http = true", ""},
		{"https advertise without tls", "advertise_url = \"https://127.0.0.1:7474\"", "must be http"},
		{"partial tls", "listen = \"0.0.0.0:7474\"\ntls_cert_file = \"server.pem\"", "go together"},
		{"tls with http advertise", "listen = \"0.0.0.0:7474\"\nadvertise_url = \"http://192.0.2.12:7474\"\n" + tlsFiles, "must be https"},
		{"tls and insecure", "listen = \"0.0.0.0:7474\"\ninsecure_http = true\nadvertise_url = \"https://192.0.2.12:7474\"\n" + tlsFiles, "contradicts"},
		{"tls", "listen = \"0.0.0.0:7474\"\nadvertise_url = \"https://192.0.2.12:7474\"\n" + tlsFiles, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, c.head+"\n"+daemonBase))
			if c.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
				t.Fatalf("error %v, want %q", err, c.wantErr)
			}
		})
	}
}

func TestTLSDefaultsAdvertiseToHTTPS(t *testing.T) {
	c, err := Load(writeConfig(t, "tls_cert_file = \"s.pem\"\ntls_key_file = \"k.pem\"\ntls_ca_file = \"ca.pem\"\n"+daemonBase))
	if err != nil {
		t.Fatal(err)
	}
	if c.AdvertiseURL != "https://127.0.0.1:7474" || !c.TLS() {
		t.Fatalf("advertise %q tls %v", c.AdvertiseURL, c.TLS())
	}
}

func TestAgentRefusesPlainHTTPUnlessAsked(t *testing.T) {
	base := "token = \"kairo_node_x\"\n[node]\nid = \"host-a\"\nname = \"host-a\"\n[[executors]]\nid = \"host-a-linux\"\nkind = \"" + testKind + "\"\n"
	for _, c := range []struct {
		name, head, wantErr string
	}{
		{"https", `server_url = "https://192.0.2.12:7474"`, ""},
		{"http refused", `server_url = "http://192.0.2.12:7474"`, "plain HTTP"},
		{"attempt url gone", "server_url = \"https://192.0.2.12:7474\"\nattempt_api_url = \"https://10.200.0.4:7474\"", "unknown agent config field: attempt_api_url"},
		{"http allowed explicitly", "server_url = \"http://192.0.2.12:7474\"\ninsecure_http = true", ""},
		{"loopback refused for container attempts", `server_url = "https://127.0.0.1:7474"`, "cannot reach the daemon"},
		{"localhost refused for container attempts", `server_url = "https://localhost:7474"`, "cannot reach the daemon"},
		{"localhost with its root dot refused", `server_url = "https://localhost.:7474"`, "cannot reach the daemon"},
		{"the unspecified address refused", `server_url = "https://0.0.0.0:7474"`, "cannot reach the daemon"},
		{"the unspecified IPv6 address refused", `server_url = "https://[::]:7474"`, "cannot reach the daemon"},
		{"loopback when only observing", "server_url = \"https://127.0.0.1:7474\"\nobserve_only = true", ""},
		{"not a url", `server_url = "192.0.2.12:7474"`, "not an http(s) URL"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := LoadAgent(writeConfig(t, c.head+"\n"+base))
			if c.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
				t.Fatalf("error %v, want %q", err, c.wantErr)
			}
		})
	}
}

func TestAgentOnLoopbackWithContainerAttemptsNeedsTheFabricRouting(t *testing.T) {
	base := "server_url = \"https://127.0.0.1:7474\"\ntoken = \"kairo_node_x\"\n[node]\nid = \"host-a\"\nname = \"host-a\"\n[[executors]]\nid = \"host-a-linux\"\nkind = \"" + testKind + "\"\n"
	if _, err := LoadAgent(writeConfig(t, base+"[fabric]\nenabled = true\n")); err != nil {
		t.Fatalf("refused with the fabric routing: %v", err)
	}
	if _, err := LoadAgent(writeConfig(t, base+"[fabric]\nenabled = true\nrouting = false\n")); err == nil || !strings.Contains(err.Error(), "cannot reach the daemon") {
		t.Fatalf("accepted with the fabric's routing off: %v", err)
	}
	disabled := strings.Replace(base, "kind = ", "enabled = false\nkind = ", 1)
	if _, err := LoadAgent(writeConfig(t, disabled)); err != nil {
		t.Fatalf("refused for a disabled container executor: %v", err)
	}
}

func TestExampleConfigLoads(t *testing.T) {
	if _, err := Load(filepath.Join("..", "..", "examples", "kairo.toml")); err != nil {
		t.Fatal(err)
	}
}

func TestADaemonWithExecutorsIsRefused(t *testing.T) {
	for _, extra := range []string{"[[executors]]\nid = \"x\"\nkind = \"incus\"\n", "[[providers]]\nid = \"p\"\nkind = \"host\"\n"} {
		if _, err := Load(writeConfig(t, daemonBase+extra)); err == nil || !strings.Contains(err.Error(), "runs no executors") {
			t.Fatalf("%q: %v", extra, err)
		}
	}
}

func TestControlOnlyDaemonLoads(t *testing.T) {
	c, err := Load(writeConfig(t, "[node]\nid = \"control\"\nname = \"control\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Executors) != 0 || len(c.Providers) != 0 {
		t.Fatalf("executors %v providers %v", c.Executors, c.Providers)
	}
	if _, err := Load(writeConfig(t, "listen = \"127.0.0.1:7474\"\n")); err == nil || !strings.Contains(err.Error(), "node.id") {
		t.Fatalf("missing [node] accepted: %v", err)
	}
}

func TestControllerConfig(t *testing.T) {
	base := "server_url = \"https://192.0.2.12:7474\"\ntoken = \"kairo_node_x\"\n[node]\nid = \"host-a-host\"\n"
	path := writeConfig(t, base)
	c, err := LoadController(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Node.Name != "host-a-host" || c.PollIntervalSeconds != 10 || c.ResetAfterSeconds != 120 || c.StateFile != strings.TrimSuffix(path, ".toml")+".state.json" {
		t.Fatalf("defaults: %+v", c)
	}
	if c, err = LoadController("../../examples/kairo-controller.toml"); err != nil || c.Node.ID != "host-a-host" {
		t.Fatalf("example: %+v %v", c, err)
	}
	for _, bad := range []struct{ body, want string }{
		{strings.Replace(base, "https", "http", 1), "plain HTTP"},
		{"server_url = \"https://h:7474\"\ntoken = \"t\"\n", "node.id is required"},
		{"reset_after_seconds = 15\n" + base, "at least twice"},
		{"executors = []\n" + base, "unknown controller config field"},
	} {
		if _, err = LoadController(writeConfig(t, bad.body)); err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Fatalf("%q: %v, want %q", bad.body, err, bad.want)
		}
	}
}

func TestAgentStillRequiresAnExecutor(t *testing.T) {
	_, err := LoadAgent(writeConfig(t, "server_url = \"https://192.0.2.12:7474\"\ntoken = \"kairo_node_x\"\n[node]\nid = \"host-a\"\nname = \"host-a\"\n"))
	if err == nil || !strings.Contains(err.Error(), "at least one executor") {
		t.Fatalf("agent without executors: %v", err)
	}
}

func TestAgentRefusesAnExecutorThatRunsNoContainers(t *testing.T) {
	base := "server_url = \"https://192.0.2.12:7474\"\ntoken = \"kairo_node_x\"\n[node]\nid = \"host\"\nname = \"host\"\n[[executors]]\nid = \"x\"\n"
	for _, decl := range []string{"kind = \"wsl2\"\n", "kind = \"local\"\n", "kind = \"linux\"\n", "kind = \"windows\"\n"} {
		if _, err := LoadAgent(writeConfig(t, base+decl)); err == nil || !strings.Contains(err.Error(), "runs no containers") {
			t.Fatalf("%q: %v", decl, err)
		}
	}
}

func TestADaemonsTemporaryFilesAreBesideItsLogsUnlessNamed(t *testing.T) {
	logs := filepath.Join(t.TempDir(), "srv", "attempts")
	c, err := Load(writeConfig(t, "log_directory = "+tomlLiteral(logs)+"\n"+daemonBase))
	if err != nil || c.TempDirectory != filepath.Join(filepath.Dir(logs), "tmp") {
		t.Fatalf("default: %q %v", c.TempDirectory, err)
	}
	named := filepath.Join(t.TempDir(), "scratch")
	if c, err = Load(writeConfig(t, "temp_directory = "+tomlLiteral(named)+"\n"+daemonBase)); err != nil || c.TempDirectory != named {
		t.Fatalf("named: %q %v", c.TempDirectory, err)
	}
}

func tomlLiteral(s string) string {
	return "'" + s + "'"
}

func TestLogMinFreeDefaultsAndRefusesNegative(t *testing.T) {
	agentBase := "server_url = \"https://192.0.2.12:7474\"\ntoken = \"kairo_node_x\"\n[node]\nid = \"host-a\"\nname = \"host-a\"\n[[executors]]\nid = \"host-a-linux\"\nkind = \"" + testKind + "\"\n"
	c, err := Load(writeConfig(t, daemonBase))
	if err != nil || c.LogMinFreeMiB != DefaultLogMinFreeMiB {
		t.Fatalf("daemon default: %d %v", c.LogMinFreeMiB, err)
	}
	a, err := LoadAgent(writeConfig(t, "log_min_free_mib = 256\n"+agentBase))
	if err != nil || a.LogMinFreeMiB != 256 {
		t.Fatalf("agent setting: %d %v", a.LogMinFreeMiB, err)
	}
	if a, err = LoadAgent(writeConfig(t, agentBase)); err != nil || a.LogMinFreeMiB != DefaultLogMinFreeMiB {
		t.Fatalf("agent default: %d %v", a.LogMinFreeMiB, err)
	}
	if _, err = Load(writeConfig(t, "log_min_free_mib = -1\n"+daemonBase)); err == nil || !strings.Contains(err.Error(), "log_min_free_mib") {
		t.Fatalf("negative daemon setting: %v", err)
	}
	if _, err = LoadAgent(writeConfig(t, "log_min_free_mib = -1\n"+agentBase)); err == nil || !strings.Contains(err.Error(), "log_min_free_mib") {
		t.Fatalf("negative agent setting: %v", err)
	}
}

func TestDatabaseFromTheFileTheEnvironmentAndAPasswordFile(t *testing.T) {
	t.Setenv(DatabaseURLEnv, "")
	password := filepath.Join(t.TempDir(), "db-password")
	if err := os.WriteFile(password, []byte("s3cr'et\r\nignored\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, url, env, passwordFile, want, wantErr string
	}{
		{"none", "", "", "", "", "no database"},
		{"file", "postgres://kairo@db:5432/kairo", "", "", "postgres://kairo@db:5432/kairo", ""},
		{"environment", "", "postgres://kairo:pw@db/kairo", "", "postgres://kairo:pw@db/kairo", ""},
		{"both", "postgres://a@db/kairo", "postgres://b@db/kairo", "", "", "not both"},
		{"url with password file", "postgres://kairo@db/kairo?sslmode=require", "", password, "postgres://kairo:s3cr%27et@db/kairo?sslmode=require", ""},
		{"key=value with password file", "host=db user=kairo dbname=kairo", "", password, `host=db user=kairo dbname=kairo password='s3cr\'et'`, ""},
		{"two passwords", "postgres://kairo:pw@db/kairo", "", password, "", "has a password"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(DatabaseURLEnv, c.env)
			body := daemonBase
			if c.url != "" {
				body = "database_url = '" + c.url + "'\n" + body
			}
			if c.passwordFile != "" {
				body = "database_password_file = '" + c.passwordFile + "'\n" + body
			}
			cfg, err := Load(writeConfig(t, body))
			if err != nil {
				t.Fatal(err)
			}
			got, err := cfg.Database()
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("got %q, %v; want error %q", got, err, c.wantErr)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("got %q, %v; want %q", got, err, c.want)
			}
		})
	}
}

func TestAgentPacksAreAllOrNothing(t *testing.T) {
	agentBase := "server_url = \"https://192.0.2.12:7474\"\ntoken = \"kairo_node_x\"\n[node]\nid = \"host-a\"\nname = \"host-a\"\n[[executors]]\nid = \"host-a-linux\"\nkind = \"" + testKind + "\"\n"
	full := "[packs]\nlisten = \":7475\"\naddr = \"192.0.2.14:7475\"\ncert_file = \"pack.pem\"\nkey_file = \"pack-key.pem\"\n"
	a, err := LoadAgent(writeConfig(t, agentBase+full))
	if err != nil || a.Packs.Listen != ":7475" || a.Packs.Addr != "192.0.2.14:7475" {
		t.Fatalf("packs: %+v %v", a.Packs, err)
	}
	if a, err = LoadAgent(writeConfig(t, agentBase)); err != nil || a.Packs != (Packs{}) {
		t.Fatalf("no packs: %+v %v", a.Packs, err)
	}
	if _, err = LoadAgent(writeConfig(t, agentBase+"[packs]\nlisten = \":7475\"\n")); err == nil || !strings.Contains(err.Error(), "together") {
		t.Fatalf("packs half set: %v", err)
	}
	if _, err = LoadAgent(writeConfig(t, agentBase+strings.Replace(full, "192.0.2.14:7475", "192.0.2.14", 1))); err == nil || !strings.Contains(err.Error(), "host:port") {
		t.Fatalf("addr without a port: %v", err)
	}
}

func TestDataScrubSettings(t *testing.T) {
	c, err := Load(writeConfig(t, "[data]\nscrub_interval = \"72h\"\nscrub_bytes_per_day = 1073741824\n"+daemonBase))
	if every, everyErr := c.Data.ScrubEvery(); err != nil || everyErr != nil || every != 72*time.Hour || c.Data.ScrubBytesPerDay != 1<<30 {
		t.Fatalf("data: %+v %v %v", c.Data, err, everyErr)
	}
	if c, err = Load(writeConfig(t, daemonBase)); err != nil {
		t.Fatal(err)
	} else if every, _ := c.Data.ScrubEvery(); every != 0 {
		t.Fatalf("unset: %v", every)
	}
	for _, bad := range []string{"scrub_interval = \"weekly\"\n", "scrub_interval = \"-1h\"\n", "scrub_bytes_per_day = -1\n", "eviction_policy = \"random\"\n", "eviction_half_life = \"-1h\"\n"} {
		if _, err := Load(writeConfig(t, "[data]\n"+bad+daemonBase)); err == nil || !strings.Contains(err.Error(), "data.") {
			t.Fatalf("%q: %v", bad, err)
		}
	}
	c, err = Load(writeConfig(t, "[data]\neviction_policy = \"lru\"\neviction_half_life = \"48h\"\n"+daemonBase))
	if err != nil {
		t.Fatal(err)
	}
	if mode, err := c.Data.EvictionMode(); err != nil || mode != "lru" {
		t.Fatalf("eviction_policy: %q %v", mode, err)
	}
	if hl, err := c.Data.EvictionHalfLifeDuration(); err != nil || hl != 48*time.Hour {
		t.Fatalf("eviction_half_life: %v %v", hl, err)
	}
}

func TestHasPassword(t *testing.T) {
	for dsn, want := range map[string]bool{
		"postgres://kairo@192.0.2.248:5432/kairo?sslmode=require": false,
		"postgres://kairo:secret@192.0.2.248:5432/kairo":          true,
		"postgresql://kairo@host/kairo?password=secret":           true,
		"host=127.0.0.1 user=kairo dbname=kairo":                  false,
		"host=127.0.0.1 user=kairo password=secret dbname=kairo":  true,
		"postgres://%zz": true,
		"":               false,
	} {
		if got := HasPassword(dsn); got != want {
			t.Errorf("HasPassword(%q) = %v, want %v", dsn, got, want)
		}
	}
}

func TestObservationTTLSecondsUnsetLeavesKindDefault(t *testing.T) {
	base := "server_url = \"https://192.0.2.12:7474\"\ntoken = \"kairo_node_x\"\n[node]\nid = \"host-a\"\nname = \"host-a\"\n[[executors]]\nid = \"host-a-linux\"\nkind = \"" + testKind + "\"\n"
	unset, err := LoadAgent(writeConfig(t, base+"[[providers]]\nid = \"p1\"\nkind = \"host\"\n[[providers]]\nid = \"p2\"\nkind = \"filesystem\"\n[[providers]]\nid = \"p3\"\nkind = \"nvidia\"\nobservation_ttl_seconds = 30\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(unset.Providers) != 3 || unset.Providers[0].ObservationTTLSeconds != 0 || unset.Providers[1].ObservationTTLSeconds != 0 || unset.Providers[2].ObservationTTLSeconds != 30 {
		t.Fatalf("providers: %+v", unset.Providers)
	}
	var c Config
	defaults(&c)
	c.Providers = []Provider{{ID: "p1", Kind: "filesystem"}, {ID: "p2", Kind: "host", ObservationTTLSeconds: 45}}
	defaults(&c)
	if c.Providers[0].ObservationTTLSeconds != 0 || c.Providers[1].ObservationTTLSeconds != 45 {
		t.Fatalf("defaults providers: %+v", c.Providers)
	}
}

func TestDaemonFabricStunNeedsTwoServers(t *testing.T) {
	for _, c := range []struct{ stun, wantErr string }{
		{`[]`, ""},
		{`["stun.cloudflare.com:3478", "stun.l.google.com:19302"]`, ""},
		{`["stun.cloudflare.com:3478"]`, "give 2 to 4"},
		{`["stun.cloudflare.com", "stun.l.google.com:19302"]`, "host:port"},
	} {
		c := c
		t.Run(c.stun, func(t *testing.T) {
			got, err := Load(writeConfig(t, "listen = \"127.0.0.1:7474\"\n"+daemonBase+"[fabric]\nprefix = \"10.200.0.0/16\"\nstun = "+c.stun+"\n"))
			if c.wantErr == "" && err != nil {
				t.Fatal(err)
			}
			if c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
				t.Fatalf("error %v, want %q", err, c.wantErr)
			}
			if c.wantErr == "" && c.stun != "[]" && len(got.Fabric.Stun) != 2 {
				t.Fatalf("stun %v", got.Fabric.Stun)
			}
		})
	}
}

func TestStorageRouterConfigOptions(t *testing.T) {
	c, err := Load(writeConfig(t, "listen = \"127.0.0.1:7474\"\n"+daemonBase+"[data]\nrelease_checkpoint_walls_on_output = true\ncas_threshold_bytes = 67108864\n"))
	if err != nil {
		t.Fatalf("valid daemon router config: %v", err)
	}
	if !c.Data.ReleaseCheckpointWallsOnOutput || c.Data.CASThresholdBytes != 64<<20 {
		t.Fatalf("unexpected data config: %+v", c.Data)
	}
	if _, err := Load(writeConfig(t, "listen = \"127.0.0.1:7474\"\n"+daemonBase+"[data]\ncas_threshold_bytes = -1\n")); err == nil {
		t.Fatal("expected negative daemon cas_threshold_bytes to be rejected")
	}

	agentBase := "server_url = \"https://192.0.2.12:7474\"\ntoken = \"kairo_node_x\"\n[node]\nid = \"host-a\"\nname = \"host-a\"\n[[executors]]\nid = \"host-a-linux\"\nkind = \"" + testKind + "\"\n"
	a, err := LoadAgent(writeConfig(t, "cas_threshold_bytes = 16777216\n"+agentBase))
	if err != nil || a.CASThresholdBytes != 16<<20 {
		t.Fatalf("valid agent cas_threshold_bytes: %+v %v", a.CASThresholdBytes, err)
	}
	if _, err := LoadAgent(writeConfig(t, "cas_threshold_bytes = -5\n"+agentBase)); err == nil {
		t.Fatal("expected negative agent cas_threshold_bytes to be rejected")
	}
}
