package orchestration

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/BurntSushi/toml"

	"kairo/internal/datainput"
	"kairo/internal/envspec"
	"kairo/internal/execution"
	"kairo/internal/imageref"
	"kairo/internal/instant"
	"kairo/internal/store/selectors"
)

const (
	MaxCheckpointKeepLast = 10000
	MinCheckpointInterval = time.Minute
)

const (
	SchemaVersion          = 1
	PolicyRunToCompletion  = "RunToCompletion@v1"
	PolicyPersistent       = "Persistent@v1"
	PolicyPersistentStrong = "PersistentStrong@v1"
)

func IsPersistentPolicy(policy string) bool {
	return policy == PolicyPersistent || policy == PolicyPersistentStrong
}

var (
	sourceName = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	snapshotID = regexp.MustCompile(`^src_[0-9a-f]{32}$`)
	dnsLabel   = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
)

func ValidDNSLabel(label string) bool {
	return dnsLabel.MatchString(label)
}

type Manifest struct {
	SchemaVersion   int                  `toml:"schema_version" json:"schema_version"`
	Project         Project              `toml:"project" json:"project"`
	Sources         map[string]Source    `toml:"sources" json:"sources,omitempty"`
	Images          map[string]Image     `toml:"images" json:"images,omitempty"`
	Raws            map[string]Raw       `toml:"raws" json:"raws,omitempty"`
	Streams         map[string]Stream    `toml:"streams" json:"streams,omitempty"`
	Tasks           []Task               `toml:"tasks" json:"tasks"`
	RawFiles        map[string][]RawFile `toml:"-" json:"raw_files,omitempty"`
	Snapshots       map[string]string    `toml:"-" json:"snapshots,omitempty"`
	ImagePins       map[string]string    `toml:"-" json:"image_pins,omitempty"`
	SpecFiles       []SpecFile           `toml:"-" json:"spec_files,omitempty"`
	DeclaredDigests map[string]string    `toml:"-" json:"declared_digests,omitempty"`
}

type Image struct {
	Ref string `toml:"ref" json:"ref"`
}

type Source struct {
	Root    string   `toml:"root" json:"root,omitempty"`
	Paths   []string `toml:"paths" json:"paths"`
	Exclude []string `toml:"exclude" json:"exclude,omitempty"`
}

type Project struct {
	Name string `toml:"name" json:"name"`
}

type Task struct {
	Name        string    `toml:"name" json:"name"`
	Queue       string    `toml:"queue" json:"queue"`
	DependsOn   []string  `toml:"depends_on" json:"depends_on"`
	Policy      string    `toml:"policy" json:"policy"`
	Execution   Execution `toml:"execution" json:"execution"`
	RebuildWhen []string  `toml:"rebuild_when" json:"rebuild_when,omitempty"`
}

func snapshotDir(cwd string) (string, bool) {
	clean := path.Clean(strings.ReplaceAll(strings.TrimSpace(cwd), `\`, "/"))
	if clean != strings.TrimSpace(clean) || clean == ".." || strings.HasPrefix(clean, "../") || path.IsAbs(clean) || strings.Contains(clean, ":") {
		return "", false
	}
	return clean, true
}

const MaxRebuildWhen = 64

func (t *Task) checkRebuildWhen() error {
	if len(t.RebuildWhen) == 0 {
		t.RebuildWhen = nil
		return nil
	}
	if t.Execution.Source == "" {
		return fmt.Errorf("task %q: rebuild_when names paths of its source, and it runs in none (source = \"...\")", t.Name)
	}
	if IsPersistentPolicy(t.Policy) {
		return fmt.Errorf("task %q: a persistent task never ends, so it is not run again for rebuild_when", t.Name)
	}
	if len(t.RebuildWhen) > MaxRebuildWhen {
		return fmt.Errorf("task %q: at most %d rebuild_when paths, not %d", t.Name, MaxRebuildWhen, len(t.RebuildWhen))
	}
	seen := map[string]bool{}
	for i, p := range t.RebuildWhen {
		p = strings.TrimSpace(p)
		clean := path.Clean(strings.TrimSuffix(p, "/"))
		if p == "" || path.IsAbs(p) || clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.ContainsFunc(p, unicode.IsControl) {
			return fmt.Errorf("task %q: rebuild_when %q is not a path inside its source", t.Name, p)
		}
		if seen[clean] {
			return fmt.Errorf("task %q: rebuild_when names %q twice", t.Name, clean)
		}
		seen[clean] = true
		t.RebuildWhen[i] = clean
	}
	sort.Strings(t.RebuildWhen)
	return nil
}

type Execution struct {
	SchemaVersion        int                `toml:"schema_version" json:"schema_version"`
	Argv                 []string           `toml:"argv" json:"argv"`
	CWD                  string             `toml:"cwd" json:"cwd"`
	Priority             *int               `toml:"priority" json:"priority,omitempty"`
	Checkpointable       bool               `toml:"checkpointable" json:"checkpointable"`
	Preemptible          bool               `toml:"preemptible" json:"preemptible"`
	Executor             ExecutorSelector   `toml:"executor" json:"executor"`
	Exclusive            []ExclusiveRequest `toml:"exclusive" json:"exclusive"`
	Capacity             CapacityRequest    `toml:"capacity" json:"capacity"`
	Gang                 *Gang              `toml:"gang" json:"gang,omitempty"`
	Env                  map[string]string  `toml:"env" json:"env,omitempty"`
	ScratchTmpdir        bool               `toml:"scratch_tmpdir" json:"scratch_tmpdir,omitempty"`
	Ports                []Port             `toml:"ports" json:"ports,omitempty"`
	DNS                  string             `toml:"dns" json:"dns,omitempty"`
	NotBefore            instant.Instant    `toml:"not_before" json:"not_before,omitempty"`
	StartBy              instant.Instant    `toml:"start_by" json:"start_by,omitempty"`
	FinishBy             instant.Instant    `toml:"finish_by" json:"finish_by,omitempty"`
	Inputs               []datainput.Input  `toml:"inputs" json:"inputs,omitempty"`
	Confine              bool               `toml:"confine" json:"confine,omitempty"`
	Store                string             `toml:"store" json:"store,omitempty"`
	Regenerable          bool               `toml:"regenerable" json:"regenerable,omitempty"`
	DurableOutputs       bool               `toml:"durable_outputs" json:"durable_outputs,omitempty"`
	Source               string             `toml:"source" json:"source,omitempty"`
	Image                string             `toml:"image" json:"image,omitempty"`
	Streams              []string           `toml:"streams" json:"streams,omitempty"`
	StreamRecords        map[string]int64   `toml:"stream_records" json:"stream_records,omitempty"`
	StreamStarts         map[string]string  `toml:"stream_starts" json:"stream_starts,omitempty"`
	StreamDecls          []StreamDecl       `toml:"-" json:"stream_decls,omitempty"`
	ContinueAfterLoss    bool               `toml:"continue_after_loss" json:"continue_after_loss,omitempty"`
	NodesThatComeAndGo   bool               `toml:"nodes_that_come_and_go" json:"nodes_that_come_and_go,omitempty"`
	ContinueAfterFailure int                `toml:"continue_after_failure" json:"continue_after_failure,omitempty"`
	OnFailure            *OnFailure         `toml:"on_failure" json:"on_failure,omitempty"`
	CheckpointKeepLast   int                `toml:"checkpoint_keep_last" json:"checkpoint_keep_last,omitempty"`
	CheckpointInterval   string             `toml:"checkpoint_interval" json:"checkpoint_interval,omitempty"`
	Secrets              []string           `toml:"secrets" json:"secrets,omitempty"`
}

type Gang struct {
	Size            int        `toml:"size" json:"size"`
	Port            int        `toml:"port" json:"port,omitempty"`
	Ranks           []GangRank `toml:"ranks" json:"ranks,omitempty"`
	MaxRTTMillis    float64    `toml:"max_rtt_ms" json:"max_rtt_ms,omitempty"`
	MinMiBPerSecond float64    `toml:"min_mib_per_second" json:"min_mib_per_second,omitempty"`
	Metered         bool       `toml:"metered" json:"metered,omitempty"`
}

type GangRank struct {
	Rank      int                 `toml:"rank" json:"rank"`
	Argv      []string            `toml:"argv" json:"argv,omitempty"`
	CWD       string              `toml:"cwd" json:"cwd,omitempty"`
	Executor  *ExecutorSelector   `toml:"executor" json:"executor,omitempty"`
	Env       map[string]string   `toml:"env" json:"env,omitempty"`
	Exclusive *[]ExclusiveRequest `toml:"exclusive" json:"exclusive,omitempty"`
	Capacity  *CapacityRequest    `toml:"capacity" json:"capacity,omitempty"`
}

type ExecutorSelector struct {
	Labels map[string]string `toml:"labels" json:"labels"`
	Node   string            `toml:"node" json:"node,omitempty"`
}

type ExclusiveRequest struct {
	Kind                       string `toml:"kind" json:"kind"`
	Count                      int    `toml:"count" json:"count"`
	Device                     string `toml:"device" json:"device,omitempty"`
	SameNode                   bool   `toml:"same_node" json:"same_node"`
	MinTotalMemoryBytes        int64  `toml:"min_total_memory_bytes" json:"min_total_memory_bytes"`
	MinObservedFreeMemoryBytes int64  `toml:"min_observed_free_memory_bytes" json:"min_observed_free_memory_bytes"`
	MinComputeCapability       string `toml:"min_compute_capability" json:"min_compute_capability,omitempty"`
	OnExternalClaim            string `toml:"on_external_claim" json:"on_external_claim"`
	OnUnattributedActivity     string `toml:"on_unattributed_activity" json:"on_unattributed_activity"`
	OnStaleObservation         string `toml:"on_stale_observation" json:"on_stale_observation"`
}

type CapacityRequest struct {
	Strength string        `toml:"strength" json:"strength"`
	Disks    []DiskRequest `toml:"disks" json:"disks"`
}

type DiskRequest struct {
	Filesystem        string `toml:"filesystem" json:"filesystem"`
	ReserveBytes      int64  `toml:"reserve_bytes" json:"reserve_bytes"`
	MinFreeAfterBytes int64  `toml:"min_free_after_bytes" json:"min_free_after_bytes"`
}

type Validated struct {
	Manifest    Manifest
	Normalized  []byte
	Digest      string
	TaskDigests map[string]string
	Warnings    []string
}

func (v Validated) ExternalDependencies() []string {
	declared := map[string]bool{}
	for _, task := range v.Manifest.Tasks {
		declared[task.Name] = true
	}
	var out []string
	for _, task := range v.Manifest.Tasks {
		for _, dependency := range task.DependsOn {
			if !declared[dependency] && !slices.Contains(out, dependency) {
				out = append(out, dependency)
			}
		}
	}
	sort.Strings(out)
	return out
}

func Parse(source []byte) (Validated, error) {
	manifest, err := Decode(source)
	if err != nil {
		return Validated{}, err
	}
	return Normalize(manifest)
}

func Decode(source []byte) (Manifest, error) {
	expanded, declared, err := expandDefaults(source)
	if err != nil {
		return Manifest{}, err
	}
	var manifest Manifest
	metadata, err := toml.Decode(expanded, &manifest)
	if err != nil {
		return Manifest{}, fmt.Errorf("parse TOML: %w", err)
	}
	if undecoded := metadata.Undecoded(); len(undecoded) != 0 {
		return Manifest{}, execution.UndecodedError("project declaration", undecoded[0])
	}
	manifest.DeclaredDigests = declared
	return manifest, nil
}

func Normalize(manifest Manifest) (Validated, error) {
	if manifest.SchemaVersion != SchemaVersion {
		return Validated{}, fmt.Errorf("schema_version must be %d, got %d", SchemaVersion, manifest.SchemaVersion)
	}
	manifest.Project.Name = strings.TrimSpace(manifest.Project.Name)
	if manifest.Project.Name == "" {
		return Validated{}, errors.New("project.name is required")
	}
	if len(manifest.Project.Name) > 128 || !sourceName.MatchString(manifest.Project.Name) {
		return Validated{}, fmt.Errorf("project.name %q is not up to 128 letters, digits, '.', '_' and '-'", manifest.Project.Name)
	}

	for name, src := range manifest.Sources {
		if !sourceName.MatchString(name) {
			return Validated{}, fmt.Errorf("source name %q: letters, digits, '.', '_' and '-' only", name)
		}
		if len(src.Paths) == 0 {
			return Validated{}, fmt.Errorf("source %q has no paths", name)
		}
		for i, p := range src.Paths {
			clean := path.Clean(strings.ReplaceAll(strings.TrimSpace(p), `\`, "/"))
			if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || path.IsAbs(clean) || strings.Contains(clean, ":") {
				return Validated{}, fmt.Errorf("source %q path %q is not a path under its root", name, p)
			}
			src.Paths[i] = clean
		}
		for _, pattern := range src.Exclude {
			if _, err := path.Match(pattern, ""); err != nil {
				return Validated{}, fmt.Errorf("source %q exclude %q: %w", name, pattern, err)
			}
		}
		manifest.Sources[name] = src
	}
	for name, id := range manifest.Snapshots {
		if _, ok := manifest.Sources[name]; !ok {
			return Validated{}, fmt.Errorf("snapshot of %q, which is no [sources.%s]", name, name)
		}
		if !snapshotID.MatchString(id) {
			return Validated{}, fmt.Errorf("snapshot %q of source %q is not a snapshot id", id, name)
		}
	}
	for name, img := range manifest.Images {
		if !sourceName.MatchString(name) {
			return Validated{}, fmt.Errorf("image name %q: letters, digits, '.', '_' and '-' only", name)
		}
		ref, err := imageref.Parse(img.Ref)
		if err != nil {
			return Validated{}, fmt.Errorf("image %q: %w", name, err)
		}
		manifest.Images[name] = Image{Ref: ref.String()}
	}
	for name, pin := range manifest.ImagePins {
		img, ok := manifest.Images[name]
		if !ok {
			return Validated{}, fmt.Errorf("pin of %q, which is no [images.%s]", name, name)
		}
		pinned, err := imageref.ParsePinned(pin)
		if err != nil {
			return Validated{}, fmt.Errorf("pin of image %q: %w", name, err)
		}
		declared, _ := imageref.Parse(img.Ref)
		if !imageref.SameRepository(declared, pinned) || declared.Digest != "" && declared.Digest != pinned.Digest {
			return Validated{}, fmt.Errorf("pin %s of image %q is not of %s", pin, name, img.Ref)
		}
		manifest.ImagePins[name] = pinned.Pinned()
	}
	taskNames := map[string]struct{}{}
	var warnings []string
	for i := range manifest.Tasks {
		task := &manifest.Tasks[i]
		task.Name = strings.TrimSpace(task.Name)
		task.Queue = strings.TrimSpace(task.Queue)
		task.Policy = strings.TrimSpace(task.Policy)
		if err := task.checkRebuildWhen(); err != nil {
			return Validated{}, err
		}
		if task.Execution.Image != "" {
			if _, ok := manifest.Images[task.Execution.Image]; !ok {
				return Validated{}, fmt.Errorf("task %q runs in image %q, which is no [images.%s]", task.Name, task.Execution.Image, task.Execution.Image)
			}

			if task.Execution.Source == "" && !path.IsAbs(strings.TrimSpace(task.Execution.CWD)) {
				return Validated{}, fmt.Errorf("task %q runs in image %q without a source: its cwd %q must be an absolute path in the image", task.Name, task.Execution.Image, task.Execution.CWD)
			}
		}
		if task.Execution.Source != "" {
			if _, ok := manifest.Sources[task.Execution.Source]; !ok {
				return Validated{}, fmt.Errorf("task %q runs in source %q, which is no [sources.%s]", task.Name, task.Execution.Source, task.Execution.Source)
			}
			if strings.TrimSpace(task.Execution.CWD) == "" {
				task.Execution.CWD = "."
			}
			cwd, ok := snapshotDir(task.Execution.CWD)
			if !ok {
				return Validated{}, fmt.Errorf("task %q runs in source %q: its cwd %q must be a directory of the snapshot (relative)", task.Name, task.Execution.Source, task.Execution.CWD)
			}
			task.Execution.CWD = cwd
		}
		if g := task.Execution.Gang; g != nil {
			for j := range g.Ranks {
				r := &g.Ranks[j]
				if strings.TrimSpace(r.CWD) == "" {
					continue
				}
				switch {
				case task.Execution.Source != "":
					cwd, ok := snapshotDir(r.CWD)
					if !ok {
						return Validated{}, fmt.Errorf("task %q rank %d runs in source %q: its cwd %q must be a directory of the snapshot (relative)", task.Name, r.Rank, task.Execution.Source, r.CWD)
					}
					r.CWD = cwd
				case task.Execution.Image != "" && !path.IsAbs(strings.TrimSpace(r.CWD)):
					return Validated{}, fmt.Errorf("task %q rank %d runs in image %q without a source: its cwd %q must be an absolute path in the image", task.Name, r.Rank, task.Execution.Image, r.CWD)
				}
			}
		}
		if task.Name == "" || task.Queue == "" {
			return Validated{}, fmt.Errorf("task %d requires name and queue", i)
		}
		if _, exists := taskNames[task.Name]; exists {
			return Validated{}, fmt.Errorf("duplicate task name %q", task.Name)
		}
		taskNames[task.Name] = struct{}{}
		if task.Policy != PolicyRunToCompletion && !IsPersistentPolicy(task.Policy) {
			return Validated{}, fmt.Errorf("task %q has unsupported policy %q (%s, %s or %s)", task.Name, task.Policy, PolicyRunToCompletion, PolicyPersistent, PolicyPersistentStrong)
		}
		if err := normalizeExecution(&task.Execution); err != nil {
			return Validated{}, fmt.Errorf("task %q execution: %w", task.Name, err)
		}
		if task.Execution.DNS != "" && !ValidDNSLabel(manifest.Project.Name) {
			return Validated{}, fmt.Errorf("task %q: dns %q is published as %s.%s.kairo.local, so the project's name must be one DNS label (lowercase letters, digits and -), not %q", task.Name, task.Execution.DNS, task.Execution.DNS, manifest.Project.Name, manifest.Project.Name)
		}
		if IsPersistentPolicy(task.Policy) {
			if err := persistentExecution(task.Execution); err != nil {
				return Validated{}, fmt.Errorf("task %q (%s): %w", task.Name, task.Policy, err)
			}
		} else if task.Execution.DurableOutputs {
			return Validated{}, fmt.Errorf("task %q: durable_outputs is for a persistent task (%s or %s); a task that runs to completion keeps its outputs durable unless they are regenerable", task.Name, PolicyPersistent, PolicyPersistentStrong)
		}
		if task.Execution.Priority != nil {
			warnings = append(warnings, fmt.Sprintf("task %q: priority is no longer used (Kairo orders waiting work itself); remove it", task.Name))
			task.Execution.Priority = nil
		}
		seenDependencies := map[string]struct{}{}
		for dependencyIndex := range task.DependsOn {
			dependency := strings.TrimSpace(task.DependsOn[dependencyIndex])
			if dependency == "" {
				return Validated{}, fmt.Errorf("task %q has an empty dependency", task.Name)
			}
			if _, exists := seenDependencies[dependency]; exists {
				return Validated{}, fmt.Errorf("task %q repeats dependency %q", task.Name, dependency)
			}
			seenDependencies[dependency] = struct{}{}
			task.DependsOn[dependencyIndex] = dependency
		}
		sort.Strings(task.DependsOn)
		for _, in := range task.Execution.Inputs {
			if in.Task != "" && in.Checkpoint == "" && !slices.Contains(task.DependsOn, in.Task) {
				return Validated{}, fmt.Errorf("task %q input %q names task %q, which it does not depend on (add it to depends_on)", task.Name, in.Name, in.Task)
			}
		}
	}
	for _, task := range manifest.Tasks {
		for _, dependency := range task.DependsOn {
			if dependency == task.Name {
				return Validated{}, fmt.Errorf("task %q cannot depend on itself", task.Name)
			}
		}
	}
	if err := validateAcyclic(manifest.Tasks); err != nil {
		return Validated{}, err
	}
	persistent := map[string]string{}
	for _, task := range manifest.Tasks {
		if IsPersistentPolicy(task.Policy) {
			persistent[task.Name] = task.Policy
		} else {
			persistent[task.Name] = ""
		}
	}
	for _, task := range manifest.Tasks {
		for _, in := range task.Execution.Inputs {
			if in.Checkpoint == "" {
				continue
			}
			if _, ok := persistent[in.Task]; !ok || in.Task == task.Name {
				return Validated{}, fmt.Errorf("task %q input %q reads a checkpoint of task %q, which is not another task of the project", task.Name, in.Name, in.Task)
			}
		}
	}
	for _, task := range manifest.Tasks {
		for _, dependency := range task.DependsOn {
			if policy := persistent[dependency]; policy != "" {
				return Validated{}, fmt.Errorf("task %q depends on %q, a persistent task (%s), which never succeeds", task.Name, dependency, policy)
			}
		}
	}
	if err := normalizeStreams(&manifest); err != nil {
		return Validated{}, err
	}
	sort.Slice(manifest.Tasks, func(i, j int) bool { return manifest.Tasks[i].Name < manifest.Tasks[j].Name })

	taskDigests := make(map[string]string, len(manifest.Tasks))
	for _, task := range manifest.Tasks {
		body, err := json.Marshal(task)
		if err != nil {
			return Validated{}, err
		}
		taskDigests[task.Name] = digest(body)
	}
	snapshots, pins, rawFiles, files, declared := manifest.Snapshots, manifest.ImagePins, manifest.RawFiles, manifest.SpecFiles, manifest.DeclaredDigests
	manifest.Snapshots, manifest.ImagePins, manifest.RawFiles, manifest.SpecFiles, manifest.DeclaredDigests = nil, nil, nil, nil, nil
	normalized, err := json.Marshal(manifest)
	manifest.Snapshots, manifest.ImagePins, manifest.RawFiles, manifest.SpecFiles, manifest.DeclaredDigests = snapshots, pins, rawFiles, files, declared
	if err != nil {
		return Validated{}, err
	}
	return Validated{Manifest: manifest, Normalized: normalized, Digest: digest(normalized), TaskDigests: taskDigests, Warnings: warnings}, nil
}

type OnFailure struct {
	MaxWithoutProgress int    `toml:"max_without_progress" json:"max_without_progress,omitempty"`
	MaxTotal           int    `toml:"max_total" json:"max_total,omitempty"`
	Backoff            string `toml:"backoff" json:"backoff,omitempty"`
	MaxBackoff         string `toml:"max_backoff" json:"max_backoff,omitempty"`
	ExitCodes          []int  `toml:"exit_codes" json:"exit_codes,omitempty"`
	IgnoreExitCodes    []int  `toml:"ignore_exit_codes" json:"ignore_exit_codes,omitempty"`
}

const (
	DefaultMaxWithoutProgress = 3
	MaxFailureBackoff         = 24 * time.Hour
)

func (p OnFailure) Delays() (backoff, most time.Duration) {
	backoff, _ = time.ParseDuration(p.Backoff)
	most, _ = time.ParseDuration(p.MaxBackoff)
	return backoff, max(most, backoff)
}

func normalizeOnFailure(p *OnFailure) error {
	switch {
	case p.MaxWithoutProgress < 0 || p.MaxWithoutProgress > 100:
		return fmt.Errorf("on_failure max_without_progress %d: the failures in a row without a newer checkpoint after which it ends failed, 1 to 100 (0: %d)", p.MaxWithoutProgress, DefaultMaxWithoutProgress)
	case p.MaxTotal < 0 || p.MaxTotal > 10000:
		return fmt.Errorf("on_failure max_total %d: the failures in all after which it ends failed, 1 to 10000 (0: no such bound)", p.MaxTotal)
	}
	p.Backoff, p.MaxBackoff = strings.TrimSpace(p.Backoff), strings.TrimSpace(p.MaxBackoff)
	for _, d := range []struct{ name, value string }{{"backoff", p.Backoff}, {"max_backoff", p.MaxBackoff}} {
		if d.value == "" {
			continue
		}
		parsed, err := time.ParseDuration(d.value)
		if err != nil || parsed <= 0 || parsed > MaxFailureBackoff {
			return fmt.Errorf("on_failure %s %q: a duration such as 30s or 10m, at most %s", d.name, d.value, MaxFailureBackoff)
		}
	}
	if p.MaxBackoff != "" && (p.Backoff == "" || mustDuration(p.MaxBackoff) < mustDuration(p.Backoff)) {
		return fmt.Errorf("on_failure max_backoff %q: how long the wait before going on grows to, doubling from backoff, so give backoff too, no longer than it (backoff %q)", p.MaxBackoff, p.Backoff)
	}
	for _, list := range []struct {
		name  string
		codes []int
	}{{"exit_codes", p.ExitCodes}, {"ignore_exit_codes", p.IgnoreExitCodes}} {
		for _, code := range list.codes {
			if code < 1 || code > 255 {
				return fmt.Errorf("on_failure %s: %d is no exit code of a failure (1 to 255)", list.name, code)
			}
		}
	}
	for _, code := range p.IgnoreExitCodes {
		if slices.Contains(p.ExitCodes, code) {
			return fmt.Errorf("on_failure: exit code %d is in both exit_codes and ignore_exit_codes", code)
		}
	}
	slices.Sort(p.ExitCodes)
	p.ExitCodes = slices.Compact(p.ExitCodes)
	slices.Sort(p.IgnoreExitCodes)
	p.IgnoreExitCodes = slices.Compact(p.IgnoreExitCodes)
	return nil
}

func mustDuration(value string) time.Duration {
	d, _ := time.ParseDuration(value)
	return d
}

func persistentExecution(value Execution) error {
	switch {
	case value.Checkpointable || value.Preemptible:
		return errors.New("a persistent task is killed and started again, never suspended: not checkpointable or preemptible")
	case value.ContinueAfterLoss:
		return errors.New("a persistent task is started again after a loss anyway: not continue_after_loss")
	case value.ContinueAfterFailure != 0 || value.OnFailure != nil:
		return errors.New("a persistent task is started again after it ends anyway: not continue_after_failure or on_failure")
	case value.StartBy != "" || value.FinishBy != "":
		return errors.New("a persistent task does not end: no start_by or finish_by")
	case value.Regenerable:
		return errors.New("a persistent task does not end: its output cannot be regenerable")
	case value.Gang != nil:
		return errors.New("a persistent task runs on one node: not a gang")
	}
	return nil
}

var defaultableTaskFields = map[string]bool{"queue": true, "policy": true, "execution": true}

func expandDefaults(source []byte) (expanded string, declared map[string]string, err error) {
	var raw map[string]any
	if _, err := toml.Decode(string(source), &raw); err != nil {
		return "", nil, fmt.Errorf("parse TOML: %w", err)
	}
	tasks, _ := raw["tasks"].([]map[string]any)
	declared = make(map[string]string, len(tasks))
	for _, task := range tasks {
		name, _ := task["name"].(string)
		body, err := json.Marshal(task)
		if err != nil {
			return "", nil, fmt.Errorf("task %q: %w", name, err)
		}
		declared[strings.TrimSpace(name)] = digest(body)
	}
	value, ok := raw["defaults"]
	if !ok {
		return string(source), declared, nil
	}
	defaults, ok := value.(map[string]any)
	if !ok {
		return "", nil, errors.New("defaults must be a table")
	}
	for key := range defaults {
		if !defaultableTaskFields[key] {
			return "", nil, fmt.Errorf("defaults.%s is not allowed (only queue, policy and execution)", key)
		}
	}
	for i, task := range tasks {
		merged := mergeTables(defaults, task)
		if _, ok := merged["depends_on"]; !ok {
			merged["depends_on"] = []any{}
		}
		tasks[i] = merged
	}
	delete(raw, "defaults")
	var out strings.Builder
	if err := toml.NewEncoder(&out).Encode(raw); err != nil {
		return "", nil, fmt.Errorf("expand defaults: %w", err)
	}
	return out.String(), declared, nil
}

func mergeTables(base, over map[string]any) map[string]any {
	out := make(map[string]any, len(base)+len(over))
	for key, value := range base {
		if table, ok := value.(map[string]any); ok {
			value = mergeTables(table, nil)
		}
		out[key] = value
	}
	for key, value := range over {
		if table, ok := value.(map[string]any); ok {
			if baseTable, ok := out[key].(map[string]any); ok {
				out[key] = mergeTables(baseTable, table)
				continue
			}
		}
		out[key] = value
	}
	return out
}

type Port struct {
	Container int      `toml:"container" json:"container"`
	Host      int      `toml:"host" json:"host,omitempty"`
	Allow     []string `toml:"allow" json:"allow,omitempty"`
}

var allowProject = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

func NormalizePortAllow(allow []string) ([]string, error) {
	var out []string
	for _, a := range allow {
		a = strings.TrimSpace(a)
		kind, target, ok := strings.Cut(a, ":")
		valid := false
		switch {
		case !ok:
		case kind == "project":
			valid = allowProject.MatchString(target)
		case kind == "task":
			project, task, ok := strings.Cut(target, "/")
			if _, err := path.Match(task, ""); ok && err == nil && task != "" && allowProject.MatchString(project) {
				valid = true
			}
		}
		if !valid {
			return nil, fmt.Errorf("ports: allow %q is neither project:<project> nor task:<project>/<task or glob>", a)
		}
		if !slices.Contains(out, a) {
			out = append(out, a)
		}
	}
	slices.Sort(out)
	return out, nil
}

func normalizeExecution(value *Execution) error {
	if value.SchemaVersion != 2 {
		return fmt.Errorf("schema_version must be 2, got %d", value.SchemaVersion)
	}
	hosts := map[int]bool{}
	for i := range value.Ports {
		p := &value.Ports[i]
		if p.Host == 0 {
			p.Host = p.Container
		}
		if p.Container < 1 || p.Container > 65535 || p.Host < 1 || p.Host > 65535 {
			return fmt.Errorf("ports: container %d, host %d: a port is 1 to 65535", p.Container, p.Host)
		}
		if hosts[p.Host] {
			return fmt.Errorf("ports: host port %d is published twice", p.Host)
		}
		hosts[p.Host] = true
		allow, err := NormalizePortAllow(p.Allow)
		if err != nil {
			return err
		}
		p.Allow = allow
	}
	sort.Slice(value.Ports, func(i, j int) bool { return value.Ports[i].Host < value.Ports[j].Host })
	if value.DNS != "" {
		switch {
		case !ValidDNSLabel(value.DNS):
			return fmt.Errorf("dns %q: one DNS label of lowercase letters, digits and -, neither starting nor ending with -, at most 63 characters", value.DNS)
		case len(value.Ports) == 0:
			return errors.New("dns names a service the execution publishes: give it ports")
		case value.Gang != nil:
			return errors.New("dns is for a single execution, not a gang (a gang has its own segments)")
		}
	}
	secrets, err := selectors.NormalizeSecrets(value.Secrets)
	if err != nil {
		return err
	}
	value.Secrets = secrets
	if len(secrets) > 0 && value.Gang != nil {
		return errors.New("secrets are for a single execution, not a gang")
	}
	if value.OnFailure != nil {
		if err := normalizeOnFailure(value.OnFailure); err != nil {
			return err
		}
	}
	value.CWD = strings.TrimSpace(value.CWD)
	if len(value.Argv) == 0 || strings.TrimSpace(value.Argv[0]) == "" || value.CWD == "" {
		return errors.New("argv and cwd are required")
	}
	if value.Preemptible && !value.Checkpointable {
		return errors.New("preemptible execution must be checkpointable")
	}
	if err := instant.CheckOrder(string(value.NotBefore), string(value.StartBy), string(value.FinishBy)); err != nil {
		return err
	}
	if err := datainput.Validate(value.Inputs, true); err != nil {
		return err
	}
	value.Store = strings.TrimSpace(value.Store)
	if value.Store != "" && value.Gang != nil {
		return errors.New("store is for a single execution, not a gang (its ranks are on distinct nodes)")
	}
	if value.Regenerable && value.Gang != nil {
		return errors.New("regenerable is for a single execution, not a gang")
	}
	if value.ContinueAfterLoss && !value.Checkpointable {
		return errors.New("continue_after_loss is for a checkpointable execution (it goes on from a checkpoint)")
	}
	switch {
	case value.ContinueAfterFailure < 0 || value.ContinueAfterFailure > 100:
		return fmt.Errorf("continue_after_failure %d: the failures in a row without a newer checkpoint after which it ends failed, 1 to 100 (0: it ends failed at its first)", value.ContinueAfterFailure)
	case value.ContinueAfterFailure > 0 && !value.Checkpointable:
		return errors.New("continue_after_failure is for a checkpointable execution (it goes on from a checkpoint)")
	case value.ContinueAfterFailure > 0 && value.Gang != nil:
		return errors.New("continue_after_failure is for a single execution, not a gang")
	case value.OnFailure != nil && value.ContinueAfterFailure != 0:
		return errors.New("continue_after_failure is on_failure's max_without_progress: give one of them")
	case value.OnFailure != nil && !value.Checkpointable:
		return errors.New("on_failure is for a checkpointable execution (it goes on from a checkpoint)")
	case value.OnFailure != nil && value.Gang != nil:
		return errors.New("on_failure is for a single execution, not a gang")
	case value.CheckpointKeepLast < 0 || value.CheckpointKeepLast > MaxCheckpointKeepLast:
		return fmt.Errorf("checkpoint_keep_last %d: how many of its latest published checkpoints a task keeps, 1 to %d (0: all of them)", value.CheckpointKeepLast, MaxCheckpointKeepLast)
	case value.CheckpointKeepLast > 0 && !value.Checkpointable:
		return errors.New("checkpoint_keep_last is for a checkpointable execution (it publishes checkpoints)")
	case value.CheckpointKeepLast > 0 && value.Gang != nil:
		return errors.New("checkpoint_keep_last is for a single execution, not a gang (a gang goes on from its members' checkpoints together)")
	}
	if value.CheckpointInterval = strings.TrimSpace(value.CheckpointInterval); value.CheckpointInterval != "" {
		every, err := time.ParseDuration(value.CheckpointInterval)
		switch {
		case err != nil || every < MinCheckpointInterval:
			return fmt.Errorf("checkpoint_interval %q: how often Kairo asks a running execution for a checkpoint, a duration such as \"30m\", at least %s", value.CheckpointInterval, MinCheckpointInterval)
		case !value.Checkpointable:
			return errors.New("checkpoint_interval is for a checkpointable execution (it is asked for checkpoints)")
		}
		value.CheckpointInterval = every.String()
	}

	if value.Executor.Labels == nil {
		value.Executor.Labels = map[string]string{}
	}
	value.Executor.Node = strings.TrimSpace(value.Executor.Node)
	if value.Exclusive, err = normalizeExclusive(value.Exclusive); err != nil {
		return err
	}
	if err = normalizeCapacity(&value.Capacity); err != nil {
		return err
	}
	if value.Gang != nil {
		if err = normalizeGang(value.Gang); err != nil {
			return err
		}
	}
	anyGPU := len(value.Exclusive) != 0
	if value.Gang != nil {
		anyGPU = false
		for rank := 0; rank < value.Gang.Size; rank++ {
			anyGPU = anyGPU || len(rankExclusive(value, rank)) != 0
		}
	}
	if value.Env, err = envspec.Normalize(value.Env, anyGPU); err != nil {
		return err
	}
	if value.Gang != nil {
		for i := range value.Gang.Ranks {
			r := &value.Gang.Ranks[i]
			if r.Env, err = envspec.Normalize(r.Env, len(rankExclusive(value, r.Rank)) != 0); err != nil {
				return fmt.Errorf("gang rank %d: %w", r.Rank, err)
			}
		}
	}
	return nil
}

func normalizeExclusive(requests []ExclusiveRequest) ([]ExclusiveRequest, error) {
	if requests == nil {
		requests = []ExclusiveRequest{}
	}
	for i := range requests {
		request := &requests[i]
		request.Kind = strings.TrimSpace(request.Kind)
		request.Device = strings.TrimSpace(request.Device)
		if request.Kind != "gpu" || request.Count < 1 {
			return nil, fmt.Errorf("exclusive request %d must be a positive GPU request", i)
		}
		if request.Device != "" && request.Count != 1 {
			return nil, fmt.Errorf("exclusive request %d names device %s: its count must be 1", i, request.Device)
		}
		if request.MinTotalMemoryBytes < 0 || request.MinObservedFreeMemoryBytes < 0 {
			return nil, fmt.Errorf("exclusive request %d has negative memory", i)
		}
		request.MinComputeCapability = strings.TrimSpace(request.MinComputeCapability)
		if request.MinComputeCapability != "" && !ValidComputeCapability(request.MinComputeCapability) {
			return nil, fmt.Errorf("exclusive request %d: min_compute_capability %q: a GPU's compute capability as major.minor, such as 7.0", i, request.MinComputeCapability)
		}
		if request.OnExternalClaim == "" {
			request.OnExternalClaim = "wait"
		}
		if request.OnUnattributedActivity == "" {
			request.OnUnattributedActivity = "wait"
		}
		if request.OnStaleObservation == "" {
			request.OnStaleObservation = "wait"
		}
		if !oneOf(request.OnExternalClaim, "wait", "fail") ||
			!oneOf(request.OnUnattributedActivity, "wait", "fail", "allow") ||
			!oneOf(request.OnStaleObservation, "wait", "fail") {
			return nil, fmt.Errorf("exclusive request %d has an invalid conflict policy", i)
		}
	}
	return requests, nil
}

func normalizeCapacity(capacity *CapacityRequest) error {
	if capacity.Strength == "" {
		capacity.Strength = "admitted"
	}
	if capacity.Strength != "admitted" {
		return errors.New("only admitted capacity is supported")
	}
	if capacity.Disks == nil {
		capacity.Disks = []DiskRequest{}
	}
	for i := range capacity.Disks {
		disk := &capacity.Disks[i]
		disk.Filesystem = strings.TrimSpace(disk.Filesystem)
		if disk.ReserveBytes < 0 || disk.MinFreeAfterBytes < 0 {
			return fmt.Errorf("disk request %d is invalid", i)
		}
	}
	return nil
}

func rankExclusive(value *Execution, rank int) []ExclusiveRequest {
	if value.Gang != nil {
		for _, r := range value.Gang.Ranks {
			if r.Rank == rank && r.Exclusive != nil {
				return *r.Exclusive
			}
		}
	}
	return value.Exclusive
}

func normalizeGang(gang *Gang) error {
	if gang.Size < 2 || gang.Size > 253 {
		return errors.New("gang size must be from 2 to 253")
	}
	if gang.Port != 0 && (gang.Port < 1024 || gang.Port > 65535) {
		return errors.New("gang port must be 1024-65535 or 0")
	}
	if gang.MaxRTTMillis < 0 || gang.MinMiBPerSecond < 0 {
		return errors.New("a gang's max_rtt_ms and min_mib_per_second are positive (or 0: any)")
	}
	seen := map[int]bool{}
	for i := range gang.Ranks {
		r := &gang.Ranks[i]
		if r.Rank < 0 || r.Rank >= gang.Size {
			return fmt.Errorf("gang rank override %d is outside 0..%d", r.Rank, gang.Size-1)
		}
		if seen[r.Rank] {
			return fmt.Errorf("gang rank %d is overridden twice", r.Rank)
		}
		seen[r.Rank] = true
		r.CWD = strings.TrimSpace(r.CWD)
		if len(r.Argv) != 0 && strings.TrimSpace(r.Argv[0]) == "" {
			return fmt.Errorf("gang rank %d has an empty argv", r.Rank)
		}
		if r.Executor != nil {
			if r.Executor.Labels == nil {
				r.Executor.Labels = map[string]string{}
			}
			r.Executor.Node = strings.TrimSpace(r.Executor.Node)
		}
		if r.Exclusive != nil {
			exclusive, err := normalizeExclusive(*r.Exclusive)
			if err != nil {
				return fmt.Errorf("gang rank %d: %w", r.Rank, err)
			}
			r.Exclusive = &exclusive
		}
		if r.Capacity != nil {
			if err := normalizeCapacity(r.Capacity); err != nil {
				return fmt.Errorf("gang rank %d: %w", r.Rank, err)
			}
		}
	}
	sort.Slice(gang.Ranks, func(i, j int) bool { return gang.Ranks[i].Rank < gang.Ranks[j].Rank })
	return nil
}

func validateAcyclic(tasks []Task) error {
	dependencies := make(map[string][]string, len(tasks))
	for _, task := range tasks {
		dependencies[task.Name] = task.DependsOn
	}
	visiting, visited := map[string]bool{}, map[string]bool{}
	var visit func(string) error
	visit = func(name string) error {
		if visiting[name] {
			return fmt.Errorf("task dependency graph contains a cycle at %q", name)
		}
		if visited[name] {
			return nil
		}
		visiting[name] = true
		for _, dependency := range dependencies[name] {
			if err := visit(dependency); err != nil {
				return err
			}
		}
		visiting[name] = false
		visited[name] = true
		return nil
	}
	for name := range dependencies {
		if err := visit(name); err != nil {
			return err
		}
	}
	return nil
}

func oneOf(value string, options ...string) bool {
	for _, option := range options {
		if value == option {
			return true
		}
	}
	return false
}

func digest(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func (m Manifest) EveryTaskInAnImage() error {
	var bare []string
	for _, t := range m.Tasks {
		if t.Execution.Image == "" {
			bare = append(bare, t.Name)
		}
	}
	if len(bare) == 0 {
		return nil
	}
	return fmt.Errorf("every task runs in a container, and task(s) %s name no image: give each an image (image = \"NAME\" with an [images.NAME], or [defaults.execution] image)", strings.Join(bare, ", "))
}

const placementHelp = "Kairo places every task: declare what it needs ([[tasks.execution.exclusive]] count and min_total_memory_bytes, [tasks.execution.capacity] cpu_millis, ram_bytes and [[tasks.execution.capacity.disks]] reserve_bytes), not where it runs"

func (m Manifest) PlacementNamed() error {
	var named []string
	for _, t := range m.Tasks {
		for _, field := range PlacementFields(t.Execution) {
			named = append(named, fmt.Sprintf("task %q %s", t.Name, field))
		}
	}
	if len(named) == 0 {
		return nil
	}
	return fmt.Errorf("%s: %s", placementHelp, strings.Join(named, "; "))
}

func PlacementFields(e Execution) []string {
	out := SelectorFields("", e.Executor)
	out = append(out, ExclusiveFields("", e.Exclusive)...)
	if e.Store != "" {
		out = append(out, fmt.Sprintf("names store %q", e.Store))
	}
	out = append(out, DiskFields("", e.Capacity.Disks)...)
	if e.Gang != nil {
		for _, r := range e.Gang.Ranks {
			prefix := fmt.Sprintf("gang rank %d ", r.Rank)
			if r.Executor != nil {
				out = append(out, SelectorFields(prefix, *r.Executor)...)
			}
			if r.Exclusive != nil {
				out = append(out, ExclusiveFields(prefix, *r.Exclusive)...)
			}
			if r.Capacity != nil {
				out = append(out, DiskFields(prefix, r.Capacity.Disks)...)
			}
		}
	}
	return out
}

func SelectorFields(prefix string, s ExecutorSelector) []string {
	var out []string
	if s.Node != "" {
		out = append(out, fmt.Sprintf("%snames node %q", prefix, s.Node))
	}
	if len(s.Labels) != 0 {
		keys := make([]string, 0, len(s.Labels))
		for k := range s.Labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		pairs := make([]string, len(keys))
		for i, k := range keys {
			pairs[i] = k + "=" + s.Labels[k]
		}
		out = append(out, fmt.Sprintf("%sselects executors by labels %s", prefix, strings.Join(pairs, ",")))
	}
	return out
}

func ExclusiveFields(prefix string, requests []ExclusiveRequest) []string {
	var out []string
	for _, r := range requests {
		if r.Device != "" {
			out = append(out, fmt.Sprintf("%snames GPU %s", prefix, r.Device))
		}
	}
	return out
}

func DiskFields(prefix string, disks []DiskRequest) []string {
	var out []string
	for _, d := range disks {
		if d.Filesystem != "" {
			out = append(out, fmt.Sprintf("%snames filesystem %q", prefix, d.Filesystem))
		}
	}
	return out
}

func Unplaced(e Execution) Execution {
	e.Executor = ExecutorSelector{Labels: map[string]string{}}
	e.Store = ""
	e.Exclusive = unplacedExclusive(e.Exclusive)
	e.Capacity.Disks = unplacedDisks(e.Capacity.Disks)
	if e.Gang != nil {
		gang := *e.Gang
		gang.Ranks = append([]GangRank(nil), gang.Ranks...)
		for i := range gang.Ranks {
			r := &gang.Ranks[i]
			r.Executor = nil
			if r.Exclusive != nil {
				exclusive := unplacedExclusive(*r.Exclusive)
				r.Exclusive = &exclusive
			}
			if r.Capacity != nil {
				capacity := *r.Capacity
				capacity.Disks = unplacedDisks(capacity.Disks)
				r.Capacity = &capacity
			}
		}
		e.Gang = &gang
	}
	return e
}

func unplacedExclusive(requests []ExclusiveRequest) []ExclusiveRequest {
	if requests == nil {
		return nil
	}
	out := make([]ExclusiveRequest, len(requests))
	copy(out, requests)
	for i := range out {
		out[i].Device = ""
	}
	return out
}

func unplacedDisks(disks []DiskRequest) []DiskRequest {
	if disks == nil {
		return nil
	}
	out := make([]DiskRequest, len(disks))
	copy(out, disks)
	for i := range out {
		out[i].Filesystem = ""
	}
	return out
}

func PlacementRefused(fields []string) error {
	if len(fields) == 0 {
		return nil
	}
	return fmt.Errorf("%s: %s", placementHelp, strings.Join(fields, "; "))
}

func ValidComputeCapability(s string) bool {
	_, _, ok := ParseComputeCapability(s)
	return ok
}

func ParseComputeCapability(s string) (major, minor int, ok bool) {
	a, b, found := strings.Cut(strings.TrimSpace(s), ".")
	if !found || a == "" || b == "" || len(a) > 3 || len(b) > 3 {
		return 0, 0, false
	}
	major, errA := strconv.Atoi(a)
	minor, errB := strconv.Atoi(b)
	return major, minor, errA == nil && errB == nil && major >= 0 && minor >= 0
}

func ComputeCapabilityBelow(have, need string) bool {
	if need == "" || have == "" {
		return false
	}
	nm, nn, okN := ParseComputeCapability(need)
	hm, hn, okH := ParseComputeCapability(have)
	if !okN || !okH {
		return false
	}
	return hm < nm || hm == nm && hn < nn
}
