package config

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"

	"kairo/internal/datalink"
	"kairo/internal/orchestration"
	"kairo/internal/store/selectors"
)

type Config struct {
	DatabaseURL                string       `toml:"database_url"`
	DatabasePasswordFile       string       `toml:"database_password_file"`
	SecretsKeyFile             string       `toml:"secrets_key_file"`
	Listen                     string       `toml:"listen"`
	AdvertiseURL               string       `toml:"advertise_url"`
	LogDirectory               string       `toml:"log_directory"`
	SourceDirectory            string       `toml:"source_directory"`
	TempDirectory              string       `toml:"temp_directory"`
	Fabric                     DaemonFabric `toml:"fabric"`
	ControlSnapshotMinutes     int          `toml:"control_snapshot_minutes"`
	PGDump                     string       `toml:"pg_dump"`
	LogMinFreeMiB              int          `toml:"log_min_free_mib"`
	ObserveOnly                bool         `toml:"observe_only"`
	ObservationIntervalSeconds int          `toml:"observation_interval_seconds"`
	TLSCertFile                string       `toml:"tls_cert_file"`
	TLSKeyFile                 string       `toml:"tls_key_file"`
	TLSCAFile                  string       `toml:"tls_ca_file"`
	InsecureHTTP               bool         `toml:"insecure_http"`
	Scheduler                  Scheduler    `toml:"scheduler"`
	Data                       Data         `toml:"data"`
	Thermal                    Thermal      `toml:"thermal"`
	Node                       Node         `toml:"node"`
	Bench                      Bench        `toml:"bench"`
	Executors                  []Executor   `toml:"executors"`
	Providers                  []Provider   `toml:"providers"`
}

type Thermal struct {
	DiskHotC    float64 `toml:"disk_hot_c"`
	DiskCoolC   float64 `toml:"disk_cool_c"`
	GPUPowerPct float64 `toml:"gpu_power_pct"`
}

type Bench map[string]any

func (b Bench) refuse() error {
	if len(b) == 0 {
		return nil
	}
	return errors.New("[bench] is gone: hardware benches run in containers with the programs Kairo carries; remove the [bench] table")
}

func NodeAttributes(labels map[string]string) map[string]any {
	out := make(map[string]any, len(labels))
	for k, v := range labels {
		out[k] = v
	}
	return out
}

const DatabaseURLEnv = "KAIRO_DATABASE_URL"

func (c Config) ControlSnapshotEvery() time.Duration {
	switch {
	case c.ControlSnapshotMinutes < 0:
		return 0
	case c.ControlSnapshotMinutes == 0:
		return time.Hour
	}
	return time.Duration(c.ControlSnapshotMinutes) * time.Minute
}

func (c Config) Database() (string, error) {
	dsn := c.DatabaseURL
	if env := os.Getenv(DatabaseURLEnv); env != "" {
		if dsn != "" {
			return "", fmt.Errorf("the database is given twice: set database_url or %s, not both", DatabaseURLEnv)
		}
		dsn = env
	}
	if dsn == "" {
		return "", fmt.Errorf("no database: set database_url (or %s) to the PostgreSQL database", DatabaseURLEnv)
	}
	if c.DatabasePasswordFile == "" {
		return dsn, nil
	}
	body, err := os.ReadFile(c.DatabasePasswordFile)
	if err != nil {
		return "", fmt.Errorf("database_password_file: %w", err)
	}
	password, _, _ := strings.Cut(string(body), "\n")
	return WithPassword(dsn, strings.TrimRight(password, "\r"))
}

func HasPassword(dsn string) bool {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return true
		}
		if u.User != nil {
			if _, set := u.User.Password(); set {
				return true
			}
		}
		return u.Query().Has("password")
	}
	for _, field := range strings.Fields(dsn) {
		if strings.HasPrefix(field, "password=") {
			return true
		}
	}
	return false
}

func WithPassword(dsn, password string) (string, error) {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return "", fmt.Errorf("database url: %w", err)
		}
		if u.User == nil {
			return "", errors.New("the database url names no user to give database_password_file's password to")
		}
		if _, set := u.User.Password(); set {
			return "", errors.New("the database url has a password and database_password_file gives another")
		}
		u.User = url.UserPassword(u.User.Username(), password)
		return u.String(), nil
	}
	for _, field := range strings.Fields(dsn) {
		if strings.HasPrefix(field, "password=") {
			return "", errors.New("the database connection string has a password and database_password_file gives another")
		}
	}
	quoted := strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(password)
	return dsn + " password='" + quoted + "'", nil
}

func RedactDatabase(dsn string) string {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		if u, err := url.Parse(dsn); err == nil {
			return u.Redacted()
		}
		return "(unparsable database url)"
	}
	fields := strings.Fields(dsn)
	for i, field := range fields {
		if strings.HasPrefix(field, "password=") {
			fields[i] = "password=xxxxx"
			if strings.HasPrefix(field, "password='") && (len(field) == len("password='") || !strings.HasSuffix(field, "'")) {
				fields = fields[:i+1]
				break
			}
		}
	}
	return strings.Join(fields, " ")
}

func (c Config) TLS() bool { return c.TLSCertFile != "" || c.TLSKeyFile != "" || c.TLSCAFile != "" }

type Scheduler struct {
	DiskMinFreeBytes        *int64 `toml:"disk_min_free_bytes"`
	GPUMinComputeCapability string `toml:"gpu_min_compute_capability"`
}

type Data struct {
	ScrubInterval                  string `toml:"scrub_interval"`
	ScrubBytesPerDay               int64  `toml:"scrub_bytes_per_day"`
	ConfineFrom                    string `toml:"confine_from"`
	CheckpointInterval             string `toml:"checkpoint_interval"`
	RunSnapshotInterval            string `toml:"run_snapshot_interval"`
	Replicas                       bool   `toml:"replicas"`
	EvictionPolicy                 string `toml:"eviction_policy"`
	EvictionHalfLife               string `toml:"eviction_half_life"`
	ReleaseCheckpointWallsOnOutput bool   `toml:"release_checkpoint_walls_on_output"`
	CASThresholdBytes              int64  `toml:"cas_threshold_bytes"`
}

func (d Data) EvictionMode() (string, error) {
	switch d.EvictionPolicy {
	case "", "value":
		return "value", nil
	case "lru":
		return "lru", nil
	default:
		return "", fmt.Errorf("data.eviction_policy %q must be \"value\" or \"lru\"", d.EvictionPolicy)
	}
}

func (d Data) EvictionHalfLifeDuration() (time.Duration, error) {
	if d.EvictionHalfLife == "" {
		return 0, nil
	}
	every, err := time.ParseDuration(d.EvictionHalfLife)
	if err != nil || every <= 0 {
		return 0, fmt.Errorf("data.eviction_half_life %q is not a positive duration such as \"24h\"", d.EvictionHalfLife)
	}
	return every, nil
}

func (d Data) RunSnapshotEvery() (time.Duration, error) {
	if d.RunSnapshotInterval == "" {
		return 30 * time.Minute, nil
	}
	every, err := time.ParseDuration(d.RunSnapshotInterval)
	if err != nil || every < 0 {
		return 0, fmt.Errorf("data.run_snapshot_interval %q is not a duration such as \"30m\" (\"0\": never)", d.RunSnapshotInterval)
	}
	return every, nil
}

func (d Data) CheckpointEvery() (time.Duration, error) {
	if d.CheckpointInterval == "" {
		return 2 * time.Hour, nil
	}
	every, err := time.ParseDuration(d.CheckpointInterval)
	if err != nil || every < 0 {
		return 0, fmt.Errorf("data.checkpoint_interval %q is not a duration such as \"2h\" (\"0\": never)", d.CheckpointInterval)
	}
	return every, nil
}

func (d Data) ConfineTime() (time.Time, error) {
	if d.ConfineFrom == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, d.ConfineFrom)
	if err != nil {
		return time.Time{}, fmt.Errorf("data.confine_from %q is not a time with an offset such as \"2026-11-14T00:00:00+09:00\"", d.ConfineFrom)
	}
	return t, nil
}

func (d Data) ScrubEvery() (time.Duration, error) {
	if d.ScrubInterval == "" {
		return 0, nil
	}
	every, err := time.ParseDuration(d.ScrubInterval)
	if err != nil || every <= 0 {
		return 0, fmt.Errorf("data.scrub_interval %q is not a positive duration such as \"168h\"", d.ScrubInterval)
	}
	return every, nil
}

type Node struct {
	ID           string            `toml:"id"`
	Name         string            `toml:"name"`
	OS           string            `toml:"os"`
	Architecture string            `toml:"architecture"`
	Labels       map[string]string `toml:"labels"`
}
type Executor struct {
	ID             string            `toml:"id"`
	Kind           string            `toml:"kind"`
	Labels         map[string]string `toml:"labels"`
	Enabled        *bool             `toml:"enabled"`
	RootPool       string            `toml:"root_pool"`
	RootReserveMiB int64             `toml:"root_reserve_mib"`
	ImageCacheDays int               `toml:"image_cache_days"`
}

const defaultImageCacheDays = 2

func (e Executor) ImageCache() int {
	if e.ImageCacheDays > 0 {
		return e.ImageCacheDays
	}
	return defaultImageCacheDays
}

const (
	RootPoolAttribute        = "root_pool"
	RootReserveAttribute     = "root_reserve_bytes"
	ThinPoolPrefix           = "lvm-thin:"
	defaultRootReserveMiB    = 2048
	rootPoolNeedsIncusRemark = "root_pool is where an incus executor's containers' root disks are (an LVM thin pool, VG/LV)"
)

const KindIncus = "incus"

const KindWSLC = "wslc"

var containerKinds = map[string]string{KindIncus: "linux", KindWSLC: "windows"}

func (e Executor) Attributes() (map[string]string, error) {
	out := make(map[string]string, len(e.Labels)+1)
	maps.Copy(out, e.Labels)
	if _, ok := e.Labels["runtime"]; ok {
		return nil, fmt.Errorf("executor %s: label runtime is set by its kind, not declared", e.ID)
	}
	if _, ok := e.Labels[selectors.SecretsAttribute]; ok {
		return nil, fmt.Errorf("executor %s: label %s is set from the agent's [secrets], not declared", e.ID, selectors.SecretsAttribute)
	}
	if _, ok := e.Labels[selectors.SecretDeliveryAttribute]; ok {
		return nil, fmt.Errorf("executor %s: label %s is set by the agent, not declared", e.ID, selectors.SecretDeliveryAttribute)
	}
	if containerKinds[e.Kind] != "" {
		out["runtime"] = e.Kind
	}
	for _, reserved := range []string{RootPoolAttribute, RootReserveAttribute} {
		if _, ok := e.Labels[reserved]; ok {
			return nil, fmt.Errorf("executor %s: label %s is set from its root_pool, not declared", e.ID, reserved)
		}
	}
	if e.ImageCacheDays < 0 || e.ImageCacheDays != 0 && e.Kind != KindIncus {
		return nil, fmt.Errorf("executor %s: image_cache_days is how long an incus executor's host keeps an image no container used (days, 1 or more)", e.ID)
	}
	if e.RootPool != "" {
		vg, lv, ok := strings.Cut(e.RootPool, "/")
		if e.Kind != KindIncus || !ok || vg == "" || lv == "" || strings.Contains(lv, "/") || e.RootReserveMiB < 0 {
			return nil, fmt.Errorf("executor %s: %s", e.ID, rootPoolNeedsIncusRemark)
		}
		reserve := e.RootReserveMiB
		if reserve == 0 {
			reserve = defaultRootReserveMiB
		}
		out[RootPoolAttribute] = ThinPoolPrefix + e.RootPool
		out[RootReserveAttribute] = strconv.FormatInt(reserve<<20, 10)
	} else if e.Kind == KindWSLC && e.RootReserveMiB != 0 {
		if e.RootReserveMiB < 0 {
			return nil, fmt.Errorf("executor %s: root_reserve_mib is what each container's disk is given ahead: on the incus executor's root_pool, or for wslc on the store that holds the node's containers (MiB, 1 or more)", e.ID)
		}
		out[RootReserveAttribute] = strconv.FormatInt(e.RootReserveMiB<<20, 10)
	}
	return out, nil
}

func checkExecutors(executors []Executor) error {
	for _, e := range executors {
		if _, err := e.Attributes(); err != nil {
			return err
		}
		system := containerKinds[e.Kind]
		if system == "" {
			return fmt.Errorf("executor %s: kind %q runs no containers; every executor runs its attempts in containers (incus on Linux, wslc on Windows)", e.ID, e.Kind)
		}
		if runtime.GOOS != system {
			return fmt.Errorf("executor %s: kind %s runs on %s only", e.ID, e.Kind, system)
		}
	}
	return nil
}

type Provider struct {
	ID                    string   `toml:"id"`
	Kind                  string   `toml:"kind"`
	Filesystems           []string `toml:"filesystems"`
	ThinPools             []string `toml:"thin_pools"`
	ObservationTTLSeconds int      `toml:"observation_ttl_seconds"`
}

func Load(path string) (Config, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	c := Config{}
	metadata, err := toml.Decode(string(body), &c)
	if err != nil {
		return c, err
	}
	if undecoded := metadata.Undecoded(); len(undecoded) > 0 {
		return c, errors.New("unknown config field: " + undecoded[0].String())
	}
	defaults(&c)
	switch c.Fabric.ServicePolicy {
	case "", "count", "drop", "off":
	default:
		return c, fmt.Errorf("fabric.service_policy %q is none of count (the default: what the policy would drop is counted and reported), drop, off", c.Fabric.ServicePolicy)
	}
	if err := c.Fabric.checkNetworks(); err != nil {
		return c, err
	}
	if c.Fabric.Routing && (!c.Fabric.Join || c.Fabric.Prefix == "") {
		return c, errors.New("fabric.routing: the daemon routes only on the fabric it joins (fabric.prefix and fabric.join = true)")
	}
	for i, r := range c.Fabric.Reflectors {
		if strings.TrimSpace(r) == "" || slices.Contains(c.Fabric.Reflectors[:i], r) {
			return c, fmt.Errorf("fabric.reflectors: %q: the node ids of the route reflectors, each once", r)
		}
	}
	if len(c.Fabric.Stun) == 1 || len(c.Fabric.Stun) > 4 {
		return c, fmt.Errorf("fabric.stun: %d servers; a node names its reflexive endpoint only when two STUN servers agree on it, so give 2 to 4 (none: nodes do not look for one)", len(c.Fabric.Stun))
	}
	for _, server := range c.Fabric.Stun {
		host, port, err := net.SplitHostPort(server)
		if n, perr := strconv.Atoi(port); err != nil || host == "" || perr != nil || n < 1 || n > 65535 {
			return c, fmt.Errorf("fabric.stun %q: a STUN server as host:port", server)
		}
	}
	if v := c.Scheduler.GPUMinComputeCapability; v != "" && !orchestration.ValidComputeCapability(v) {
		return c, fmt.Errorf("scheduler.gpu_min_compute_capability %q: a compute capability as MAJOR.MINOR, e.g. 7.5", v)
	}
	if c.LogMinFreeMiB < 0 {
		return c, errors.New("log_min_free_mib must not be negative")
	}
	if _, err := c.Data.ScrubEvery(); err != nil {
		return c, err
	}
	if _, err := c.Data.CheckpointEvery(); err != nil {
		return c, err
	}
	if _, err := c.Data.RunSnapshotEvery(); err != nil {
		return c, err
	}
	if _, err := c.Data.EvictionMode(); err != nil {
		return c, err
	}
	if _, err := c.Data.EvictionHalfLifeDuration(); err != nil {
		return c, err
	}
	if c.Data.ScrubBytesPerDay < 0 {
		return c, errors.New("data.scrub_bytes_per_day must not be negative")
	}
	if c.Data.CASThresholdBytes < 0 {
		return c, errors.New("data.cas_threshold_bytes must not be negative")
	}
	if c.Thermal.DiskHotC < 0 || c.Thermal.DiskCoolC < 0 || c.Thermal.DiskHotC > 0 && c.Thermal.DiskCoolC >= c.Thermal.DiskHotC {
		return c, errors.New("thermal.disk_cool_c must be under thermal.disk_hot_c, both positive")
	}
	if c.Thermal.GPUPowerPct < 0 || c.Thermal.GPUPowerPct > 100 {
		return c, errors.New("thermal.gpu_power_pct must be within 0 and 100")
	}
	if c.Node.ID == "" || c.Node.Name == "" {
		return c, errors.New("node.id and node.name are required")
	}
	if len(c.Executors) > 0 || len(c.Providers) > 0 {
		return c, errors.New("the daemon runs no executors or providers: remove [[executors]] and [[providers]]; work runs on node agents (kairo agent)")
	}
	if err := c.Bench.refuse(); err != nil {
		return c, err
	}
	return c, validateTransport(c)
}

func validateTransport(c Config) error {
	if c.TLS() {
		if c.TLSCertFile == "" || c.TLSKeyFile == "" || c.TLSCAFile == "" {
			return errors.New("tls_cert_file, tls_key_file and tls_ca_file go together")
		}
		if c.InsecureHTTP {
			return errors.New("insecure_http contradicts the tls_* settings")
		}
		if scheme(c.AdvertiseURL) != "https" {
			return fmt.Errorf("advertise_url %q must be https when the daemon serves TLS", c.AdvertiseURL)
		}
		return nil
	}
	if scheme(c.AdvertiseURL) != "http" {
		return fmt.Errorf("advertise_url %q must be http without tls_* settings", c.AdvertiseURL)
	}
	if !loopback(c.Listen) && !c.InsecureHTTP {
		return fmt.Errorf("listen %q is reachable from other hosts: configure tls_cert_file, tls_key_file and tls_ca_file (kairo tls init), or set insecure_http = true", c.Listen)
	}
	return nil
}

func scheme(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Scheme
}

func loopback(listen string) bool {
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func absPath(path string) string {
	if abs, err := filepath.Abs(path); err == nil {
		return abs
	}
	return path
}

func defaults(c *Config) {
	if c.Listen == "" {
		c.Listen = "127.0.0.1:7474"
	}
	if c.AdvertiseURL == "" {
		c.AdvertiseURL = "http://127.0.0.1:7474"
		if c.TLS() {
			c.AdvertiseURL = "https://127.0.0.1:7474"
		}
	}
	if c.LogDirectory == "" {
		c.LogDirectory = "local/attempts-v3"
	}
	if c.SourceDirectory == "" {
		c.SourceDirectory = filepath.Join(filepath.Dir(filepath.Clean(c.LogDirectory)), "sources")
	}
	if c.TempDirectory == "" {
		c.TempDirectory = filepath.Join(filepath.Dir(filepath.Clean(c.LogDirectory)), "tmp")
	}
	c.LogDirectory, c.SourceDirectory, c.TempDirectory = absPath(c.LogDirectory), absPath(c.SourceDirectory), absPath(c.TempDirectory)
	if c.LogMinFreeMiB == 0 {
		c.LogMinFreeMiB = DefaultLogMinFreeMiB
	}
	if c.ObservationIntervalSeconds == 0 {
		c.ObservationIntervalSeconds = 5
	}
	if c.Node.OS == "" {
		c.Node.OS = runtime.GOOS
	}
	if c.Node.Architecture == "" {
		c.Node.Architecture = runtime.GOARCH
	}
}

const DefaultLogMinFreeMiB = 1024

type Agent struct {
	ServerURL                  string            `toml:"server_url"`
	Token                      string            `toml:"token"`
	CAFile                     string            `toml:"ca_file"`
	InsecureHTTP               bool              `toml:"insecure_http"`
	LogDirectory               string            `toml:"log_directory"`
	LogMinFreeMiB              int               `toml:"log_min_free_mib"`
	ObserveOnly                bool              `toml:"observe_only"`
	ObservationIntervalSeconds int               `toml:"observation_interval_seconds"`
	Node                       Node              `toml:"node"`
	Bench                      Bench             `toml:"bench"`
	Executors                  []Executor        `toml:"executors"`
	Providers                  []Provider        `toml:"providers"`
	Packs                      Packs             `toml:"packs"`
	OwnerUse                   OwnerUse          `toml:"owner_use"`
	ContainerPrefix            string            `toml:"container_prefix"`
	IncusProject               string            `toml:"incus_project"`
	Fabric                     AgentFabric       `toml:"fabric"`
	DataLinks                  []DataLink        `toml:"data_links"`
	Secrets                    map[string]string `toml:"secrets"`
	Database                   AgentDatabase     `toml:"database"`

	HFTokenFile       string `toml:"hf_token_file"`
	CASThresholdBytes int64  `toml:"cas_threshold_bytes"`
}

type AgentDatabase struct {
	Container       int    `toml:"container"`
	DataDirectory   string `toml:"data_directory"`
	Name            string `toml:"name"`
	PGBin           string `toml:"pg_bin"`
	IntervalMinutes int    `toml:"interval_minutes"`
}

func (d AgentDatabase) Interval() time.Duration {
	if d.IntervalMinutes <= 0 {
		return time.Hour
	}
	return time.Duration(d.IntervalMinutes) * time.Minute
}

func (d AgentDatabase) check() error {
	if d.Container == 0 && d.DataDirectory == "" {
		return nil
	}
	if d.Container <= 0 || !strings.HasPrefix(d.DataDirectory, "/") {
		return fmt.Errorf("database: a container (its id) and its data_directory (an absolute path in it), both")
	}
	return nil
}

func (a Agent) SecretNames() string {
	names := slices.Sorted(maps.Keys(a.Secrets))
	return strings.Join(names, ",")
}

func checkSecrets(secrets map[string]string) error {
	for name, dir := range secrets {
		if !selectors.ValidSecretName(name) {
			return fmt.Errorf("secrets.%s: a secret's name is lowercase letters, digits, '.', '_' or '-', a letter or digit first", name)
		}
		if !filepath.IsAbs(dir) {
			return fmt.Errorf("secrets.%s: %q is no absolute path", name, dir)
		}
		st, err := os.Stat(dir)
		if err != nil {
			return fmt.Errorf("secrets.%s: %w", name, err)
		}
		if !st.IsDir() {
			return fmt.Errorf("secrets.%s: %s is no directory (a secret is a directory of files)", name, dir)
		}
	}
	return nil
}

type OwnerUse struct {
	Disabled            bool     `toml:"disabled"`
	KairoFirst          bool     `toml:"kairo_first"`
	GPUSMPercent        float64  `toml:"gpu_sm_percent"`
	GPUSMPercentPresent float64  `toml:"gpu_sm_percent_present"`
	CPUPercent          float64  `toml:"cpu_percent"`
	CPUPercentPresent   float64  `toml:"cpu_percent_present"`
	RAMFreeMiB          int64    `toml:"ram_free_mib"`
	RAMFreeMiBPresent   int64    `toml:"ram_free_mib_present"`
	InputFile           string   `toml:"input_file"`
	IgnoreGames         bool     `toml:"ignore_games"`
	GamePaths           []string `toml:"game_paths"`
	IgnoreGamePaths     []string `toml:"ignore_game_paths"`
}

type Packs struct {
	Listen   string `toml:"listen"`
	Addr     string `toml:"addr"`
	CertFile string `toml:"cert_file"`
	KeyFile  string `toml:"key_file"`
}

func LoadAgent(path string) (Agent, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return Agent{}, err
	}
	a := Agent{}
	metadata, err := toml.Decode(string(body), &a)
	if err != nil {
		return a, err
	}
	if undecoded := metadata.Undecoded(); len(undecoded) > 0 {
		return a, errors.New("unknown agent config field: " + undecoded[0].String())
	}
	if a.ServerURL == "" || a.Token == "" {
		return a, errors.New("server_url and token are required")
	}
	if err = checkNodeURL(a.ServerURL, a.InsecureHTTP); err != nil {
		return a, err
	}
	if err = checkAttemptsReachDaemon(a); err != nil {
		return a, err
	}
	if a.Fabric.Enabled {
		if a.Fabric.Interface == "" {
			a.Fabric.Interface = "kairo0"
		}
		if a.Fabric.ListenPort == 0 {
			a.Fabric.ListenPort = 51820
		}
		if a.Fabric.KeyFile == "" {
			a.Fabric.KeyFile = filepath.Join(filepath.Dir(path), "fabric.key")
		}
		if a.Fabric.BootstrapURL != "" {
			if err := checkNodeURL(a.Fabric.BootstrapURL, a.InsecureHTTP); err != nil {
				return a, err
			}
		}
		if n := a.Fabric.Names; n != "" && !validFabricNames(n) {
			return a, fmt.Errorf("fabric.names %q: 1 to 5 lowercase letters or digits, a letter first", n)
		}
	}
	if a.LogDirectory == "" {
		a.LogDirectory = "local/attempts-agent"
	}
	a.LogDirectory = absPath(a.LogDirectory)
	switch {
	case a.LogMinFreeMiB < 0:
		return a, errors.New("log_min_free_mib must not be negative")
	case a.LogMinFreeMiB == 0:
		a.LogMinFreeMiB = DefaultLogMinFreeMiB
	}
	if a.ObservationIntervalSeconds == 0 {
		a.ObservationIntervalSeconds = 5
	}
	if o := a.OwnerUse; o.GPUSMPercent < 0 || o.GPUSMPercentPresent < 0 || o.CPUPercent < 0 || o.CPUPercentPresent < 0 || o.RAMFreeMiB < 0 || o.RAMFreeMiBPresent < 0 ||
		o.GPUSMPercent > 100 || o.GPUSMPercentPresent > 100 || o.CPUPercent > 100 || o.CPUPercentPresent > 100 {
		return a, errors.New("owner_use: thresholds are percentages (0-100) and MiB, not negative")
	}
	if p := a.Packs; p.Listen != "" || p.Addr != "" || p.CertFile != "" || p.KeyFile != "" {
		if p.Listen == "" || p.Addr == "" && !a.Fabric.Enabled || p.CertFile == "" || p.KeyFile == "" {
			return a, errors.New("packs needs listen, addr, cert_file and key_file together (addr may be left out on the fabric)")
		}
		if p.Addr != "" {
			if _, port, err := net.SplitHostPort(p.Addr); err != nil || port == "" {
				return a, fmt.Errorf("packs.addr %q is not host:port", p.Addr)
			}
		}
		if p.Addr == "" {
			if _, port, err := net.SplitHostPort(p.Listen); err != nil || port == "" {
				return a, fmt.Errorf("packs.listen %q is not host:port (its port names the endpoint at the fabric address)", p.Listen)
			}
		}
	}
	if a.Node.OS == "" {
		a.Node.OS = runtime.GOOS
	}
	if a.Node.Architecture == "" {
		a.Node.Architecture = runtime.GOARCH
	}
	if a.Node.ID == "" || a.Node.Name == "" {
		return a, errors.New("node.id and node.name are required")
	}
	if err := a.checkDataLinks(); err != nil {
		return a, err
	}
	if len(a.Executors) == 0 {
		return a, errors.New("at least one executor is required")
	}
	if err := checkExecutors(a.Executors); err != nil {
		return a, err
	}
	if a.HFTokenFile != "" && !filepath.IsAbs(a.HFTokenFile) {
		return a, fmt.Errorf("hf_token_file %q: an absolute path", a.HFTokenFile)
	}
	if a.CASThresholdBytes < 0 {
		return a, errors.New("cas_threshold_bytes must not be negative")
	}
	if err := checkSecrets(a.Secrets); err != nil {
		return a, err
	}
	if err := a.Database.check(); err != nil {
		return a, err
	}
	if err := a.Bench.refuse(); err != nil {
		return a, err
	}
	return a, nil
}

type DataLink struct {
	Peer      string `toml:"peer"`
	Interface string `toml:"interface"`
}

func (a Agent) Links() []datalink.Link {
	out := make([]datalink.Link, 0, len(a.DataLinks))
	for _, l := range a.DataLinks {
		out = append(out, datalink.Link{Peer: l.Peer, Interface: l.Interface})
	}
	return out
}

func (a Agent) checkDataLinks() error {
	if len(a.DataLinks) == 0 {
		return nil
	}
	if !datalink.Supported {
		return errors.New("data_links: links are set up on Linux and Windows nodes only")
	}
	if err := datalink.Check(a.Node.ID, a.Links()); err != nil {
		return err
	}
	if a.Packs.Listen != "" {
		host, _, err := net.SplitHostPort(a.Packs.Listen)
		if ip, perr := netip.ParseAddr(host); err == nil && host != "" && (perr != nil || !ip.IsUnspecified() || ip.Is4()) {
			return fmt.Errorf("data_links: packs.listen %q takes no connection at a link's address (an IPv6 link-local one): listen at every address, as \":PORT\"", a.Packs.Listen)
		}
	}
	return nil
}

func checkAttemptsReachDaemon(a Agent) error {
	if a.ObserveOnly || a.Fabric.Enabled && a.Fabric.FabricRouting() {
		return nil
	}
	u, err := url.Parse(a.ServerURL)
	if err != nil {
		return nil
	}
	host := strings.TrimSuffix(u.Hostname(), ".")
	ip, ipErr := netip.ParseAddr(host)
	if !strings.EqualFold(host, "localhost") && (ipErr != nil || !ip.IsLoopback() && !ip.IsUnspecified()) {
		return nil
	}
	for _, e := range a.Executors {
		if e.Enabled != nil && !*e.Enabled || e.Kind != KindIncus && e.Kind != KindWSLC {
			continue
		}
		return fmt.Errorf("executor %s runs attempts in containers, which cannot reach the daemon at server_url %s on loopback: give a server_url they can reach, or join the fabric with routing so the daemon hands them its overlay address", e.ID, a.ServerURL)
	}
	return nil
}

func checkNodeURL(u string, insecure bool) error {
	switch scheme(u) {
	case "https":
	case "http":
		if !insecure {
			return fmt.Errorf("%q is plain HTTP: the node token would travel unencrypted; use https or set insecure_http = true", u)
		}
	default:
		return fmt.Errorf("%q is not an http(s) URL", u)
	}
	return nil
}

type Controller struct {
	ServerURL           string `toml:"server_url"`
	Token               string `toml:"token"`
	CAFile              string `toml:"ca_file"`
	InsecureHTTP        bool   `toml:"insecure_http"`
	Node                Node   `toml:"node"`
	PollIntervalSeconds int    `toml:"poll_interval_seconds"`
	ResetAfterSeconds   int    `toml:"reset_after_seconds"`
	StateFile           string `toml:"state_file"`
}

func LoadController(path string) (Controller, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return Controller{}, err
	}
	c := Controller{}
	metadata, err := toml.Decode(string(body), &c)
	if err != nil {
		return c, err
	}
	if undecoded := metadata.Undecoded(); len(undecoded) > 0 {
		return c, errors.New("unknown controller config field: " + undecoded[0].String())
	}
	if c.ServerURL == "" || c.Token == "" {
		return c, errors.New("server_url and token are required")
	}
	if err = checkNodeURL(c.ServerURL, c.InsecureHTTP); err != nil {
		return c, err
	}
	if c.Node.ID == "" {
		return c, errors.New("node.id is required")
	}
	if c.Node.Name == "" {
		c.Node.Name = c.Node.ID
	}
	if c.Node.OS == "" {
		c.Node.OS = runtime.GOOS
	}
	if c.Node.Architecture == "" {
		c.Node.Architecture = runtime.GOARCH
	}
	switch {
	case c.PollIntervalSeconds < 0 || c.ResetAfterSeconds < 0:
		return c, errors.New("poll_interval_seconds and reset_after_seconds must not be negative")
	case c.PollIntervalSeconds == 0:
		c.PollIntervalSeconds = 10
	}
	if c.ResetAfterSeconds == 0 {
		c.ResetAfterSeconds = 120
	}
	if c.ResetAfterSeconds < 2*c.PollIntervalSeconds {
		return c, fmt.Errorf("reset_after_seconds %d must be at least twice poll_interval_seconds %d", c.ResetAfterSeconds, c.PollIntervalSeconds)
	}
	if c.StateFile == "" {
		c.StateFile = strings.TrimSuffix(path, filepath.Ext(path)) + ".state.json"
	}
	return c, nil
}

type DaemonFabric struct {
	Prefix        string          `toml:"prefix"`
	ASN           uint32          `toml:"asn"`
	VXLANPort     int             `toml:"vxlan_port"`
	SegmentPrefix string          `toml:"segment_prefix"`
	Join          bool            `toml:"join"`
	RelayPorts    string          `toml:"relay_ports"`
	Interface     string          `toml:"interface"`
	ListenPort    int             `toml:"listen_port"`
	KeyFile       string          `toml:"key_file"`
	Endpoints     []string        `toml:"endpoints"`
	ServicePolicy string          `toml:"service_policy"`
	Stun          []string        `toml:"stun"`
	Networks      []FabricNetwork `toml:"networks"`
	Routing       bool            `toml:"routing"`
	Reflectors    []string        `toml:"reflectors"`
	OffLAN        []string        `toml:"attempts_off_lan"`
}

type FabricNetwork struct {
	Name      string `toml:"name"`
	VNI       int    `toml:"vni"`
	Prefix    string `toml:"prefix"`
	MTU       int    `toml:"mtu"`
	HostsOnly bool   `toml:"hosts_only"`
}

var networkName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,30}$`)

func (f DaemonFabric) checkNetworks() error {
	if len(f.Networks) == 0 {
		return nil
	}
	within, err := netip.ParsePrefix(f.SegmentPrefix)
	if err != nil {
		return errors.New("fabric.networks: networks are carved from fabric.segment_prefix, which is not set")
	}
	names, vnis := map[string]bool{}, map[int]bool{}
	var prefixes []netip.Prefix
	for _, n := range f.Networks {
		if !networkName.MatchString(n.Name) {
			return fmt.Errorf("fabric.networks: name %q: lowercase letters, digits and '-', a letter first, at most 31", n.Name)
		}
		if names[n.Name] {
			return fmt.Errorf("fabric.networks: %s is declared twice", n.Name)
		}
		names[n.Name] = true
		if n.VNI <= 10000 || n.VNI >= 100000 || vnis[n.VNI] {
			return fmt.Errorf("fabric.networks.%s: VNI %d: one of its own from 10001 to 99999 (10000 is the workload network, 100000 and above are gangs')", n.Name, n.VNI)
		}
		vnis[n.VNI] = true
		p, err := netip.ParsePrefix(n.Prefix)
		if err != nil || !p.Addr().Is4() || p.Masked() != p || p.Bits() != 24 || !within.Contains(p.Addr()) || p.Bits() < within.Bits() {
			return fmt.Errorf("fabric.networks.%s: prefix %q: an IPv4 /24 inside fabric.segment_prefix %s", n.Name, n.Prefix, f.SegmentPrefix)
		}
		for _, q := range prefixes {
			if q.Overlaps(p) {
				return fmt.Errorf("fabric.networks.%s: prefix %s overlaps %s", n.Name, p, q)
			}
		}
		if under, err := netip.ParsePrefix(f.Prefix); err == nil && under.Overlaps(p) {
			return fmt.Errorf("fabric.networks.%s: prefix %s overlaps the WireGuard underlay fabric.prefix %s", n.Name, p, under)
		}
		if n.Name == "management" && !n.HostsOnly {
			return errors.New("fabric.networks.management: the management network carries the daemon, agents and packs to their hosts, so it is hosts_only = true")
		}
		prefixes = append(prefixes, p)
		if n.MTU != 0 && (n.MTU < 1280 || n.MTU > 9000) {
			return fmt.Errorf("fabric.networks.%s: MTU %d (from 1280 to 9000)", n.Name, n.MTU)
		}
	}
	return nil
}

type AgentFabric struct {
	Enabled      bool     `toml:"enabled"`
	BootstrapURL string   `toml:"bootstrap_url"`
	RelayPorts   string   `toml:"relay_ports"`
	Routing      *bool    `toml:"routing"`
	Names        string   `toml:"names"`
	Metered      bool     `toml:"metered"`
	Interface    string   `toml:"interface"`
	ListenPort   int      `toml:"listen_port"`
	KeyFile      string   `toml:"key_file"`
	Endpoints    []string `toml:"endpoints"`
}

func ParseRelayPorts(s string) (int, int, error) {
	if s == "" {
		return 0, 0, nil
	}
	from, to, ok := strings.Cut(s, "-")
	a, err1 := strconv.Atoi(strings.TrimSpace(from))
	b, err2 := strconv.Atoi(strings.TrimSpace(to))
	if !ok || err1 != nil || err2 != nil || a < 1024 || b > 65535 || a+1 > b {
		return 0, 0, fmt.Errorf("relay_ports %q: FROM-TO, two or more ports from 1024", s)
	}
	return a, b, nil
}

func validFabricNames(n string) bool {
	if len(n) < 1 || len(n) > 5 || n[0] < 'a' || n[0] > 'z' {
		return false
	}
	for _, c := range n {
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

func (f AgentFabric) FabricRouting() bool { return f.Routing == nil || *f.Routing }
