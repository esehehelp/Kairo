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
	"strings"

	"github.com/BurntSushi/toml"

	"kairo/internal/datainput"
	"kairo/internal/envspec"
	"kairo/internal/imageref"
	"kairo/internal/instant"
	"kairo/internal/store/selectors"
)

const (
	SchemaVersion         = 1
	PolicyRunToCompletion = "RunToCompletion@v1"
	// PolicyPersistent is a task that does not end by itself (a server): it
	// may be killed at any time, for room a finite task needs, and is
	// started again at any time (store/orchestration.go).
	PolicyPersistent = "Persistent@v1"
)

var (
	sourceName = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	snapshotID = regexp.MustCompile(`^src_[0-9a-f]{32}$`)
)

type Manifest struct {
	SchemaVersion int     `toml:"schema_version" json:"schema_version"`
	Project       Project `toml:"project" json:"project"`
	// Sources are [sources.NAME]: code a task runs in (its execution's
	// source), snapshotted at apply. Absent from the JSON when none, so
	// existing digests do not change.
	Sources map[string]Source `toml:"sources" json:"sources,omitempty"`
	// Images are [images.NAME]: the container image a task runs in (its
	// execution's image), pinned to a digest at apply. Absent from the JSON
	// when none, so existing digests do not change.
	Images map[string]Image `toml:"images" json:"images,omitempty"`
	// Raws and Streams are [raws.NAME] and [streams.NAME]: raw data and the
	// streams of its records tasks read (streams.go, issue #43). Absent from
	// the JSON when none.
	Raws    map[string]Raw    `toml:"raws" json:"raws,omitempty"`
	Streams map[string]Stream `toml:"streams" json:"streams,omitempty"`
	Tasks   []Task            `toml:"tasks" json:"tasks"`
	// RawFiles are the files of each Hugging Face raw as the apply that
	// sends them listed them at its commit (kairo project apply lists them;
	// not written in the file; in each task reading them, StreamDecls, and so
	// in its digest: the same for good, a commit's files never change).
	RawFiles map[string][]RawFile `toml:"-" json:"raw_files,omitempty"`
	// Snapshots are the code snapshot each source was made into by the
	// apply that sends them (kairo project apply makes them; not written in
	// the file, not part of the digest).
	Snapshots map[string]string `toml:"-" json:"snapshots,omitempty"`
	// ImagePins are the digest each image's reference named when the apply
	// that sends them resolved it (registry/repository@sha256:...; kairo
	// project apply resolves them; not written in the file, not part of the
	// digest).
	ImagePins map[string]string `toml:"-" json:"image_pins,omitempty"`
	// SpecFiles are the files an apply read the declaration from (its
	// kairo_project.toml and kairo_task.toml, or one spec file), each with
	// the host it read them on: the daemon refuses a project applied from a
	// place it does not remember (issue #51). Not written in the file, not
	// part of the digest.
	SpecFiles []SpecFile `toml:"-" json:"spec_files,omitempty"`
	// DeclaredDigests are each task's digest as written, before [defaults]
	// was merged into it: a task already declared keeps the expansion it was
	// declared with when only the defaults changed since (issue #52). Not
	// written in the file, not part of the digest.
	DeclaredDigests map[string]string `toml:"-" json:"declared_digests,omitempty"`
}

// Image is [images.NAME]: an OCI image reference (a tag, resolved to its
// digest at apply, or a digest).
type Image struct {
	Ref string `toml:"ref" json:"ref"`
}

// Source is [sources.NAME]: the files of Paths (relative to Root, a
// directory or a file each, whole) but those Exclude names, on the machine
// applying the project. Root is relative to the project file's directory
// (default: that directory). An exclude pattern without a slash matches
// any path element (".venv", "__pycache__", "*.pyc"); one with a slash the
// whole relative path.
type Source struct {
	Root    string   `toml:"root" json:"root,omitempty"`
	Paths   []string `toml:"paths" json:"paths"`
	Exclude []string `toml:"exclude" json:"exclude,omitempty"`
}

type Project struct {
	Name string `toml:"name" json:"name"`
}

type Task struct {
	Name      string    `toml:"name" json:"name"`
	Queue     string    `toml:"queue" json:"queue"`
	DependsOn []string  `toml:"depends_on" json:"depends_on"`
	Policy    string    `toml:"policy" json:"policy"`
	Execution Execution `toml:"execution" json:"execution"`
}

type Execution struct {
	SchemaVersion int      `toml:"schema_version" json:"schema_version"`
	Argv          []string `toml:"argv" json:"argv"`
	CWD           string   `toml:"cwd" json:"cwd"`
	// Priority is no longer used (Kairo orders waiting work itself, to
	// shorten the finite tasks' completion times): read only to say so
	// (Validated.Warnings); Normalize clears it, so it is in no digest (an
	// older CLI still sends it).
	Priority       *int               `toml:"priority" json:"priority,omitempty"`
	Checkpointable bool               `toml:"checkpointable" json:"checkpointable"`
	Preemptible    bool               `toml:"preemptible" json:"preemptible"`
	Executor       ExecutorSelector   `toml:"executor" json:"executor"`
	Exclusive      []ExclusiveRequest `toml:"exclusive" json:"exclusive"`
	Capacity       CapacityRequest    `toml:"capacity" json:"capacity"`
	// Gang runs the task as Size members, one container each on distinct
	// nodes, which meet on a segment of the fabric (store/gang.go).
	// Absent from the JSON when unset, so existing task digests do not change.
	Gang *Gang `toml:"gang" json:"gang,omitempty"`
	// Env is [tasks.execution.env], added to the attempt's environment (see
	// envspec.Validate for what is allowed). Absent from the JSON when empty.
	Env map[string]string `toml:"env" json:"env,omitempty"`
	// ScratchTmpdir points TMPDIR, TMP and TEMP of the
	// attempt at its scratch directory (KAIRO_SCRATCH) when it has one. Off
	// by default: a temporary directory emptied with every attempt loses
	// caches such as torch's compile cache. Absent from the JSON when false.
	ScratchTmpdir bool `toml:"scratch_tmpdir" json:"scratch_tmpdir,omitempty"`
	// Ports are [[tasks.execution.ports]]: what the container listens on
	// (container), published on its node's loopback (host, the same port
	// when not given): a service the node itself reaches (issue #56).
	// Absent from the JSON when none, so existing task digests do not change.
	Ports []Port `toml:"ports" json:"ports,omitempty"`
	// NotBefore: the execution is not admitted, and reserves nothing, before
	// this time; from notBeforeHold before it, what it needs is held for it
	// where it is going (store/planner.go). StartBy and FinishBy are when it
	// should have started and ended: finite executions with one go first, the
	// one that must start soonest first; a wait that misses one
	// says so. None makes Kairo stop anything. Offset date-times; absent from
	// the JSON when unset, so existing task digests do not change.
	NotBefore instant.Instant `toml:"not_before" json:"not_before,omitempty"`
	StartBy   instant.Instant `toml:"start_by" json:"start_by,omitempty"`
	FinishBy  instant.Instant `toml:"finish_by" json:"finish_by,omitempty"`
	// Inputs are [[tasks.execution.inputs]]: data the attempt reads, handed
	// to it by path as KAIRO_INPUT_<NAME> (datainput, store/inputs.go). A
	// task input names a task this one depends on. Absent from the JSON when
	// empty.
	Inputs []datainput.Input `toml:"inputs" json:"inputs,omitempty"`
	// Confine: the attempt may write only to its scratch, its run's output
	// directory and its project's cache directory (executor/confine*.go);
	// the daemon's data policy can confine every execution from a time on.
	// Absent from the JSON when false.
	Confine bool `toml:"confine" json:"confine,omitempty"`
	// Store names the volatile store (Machine declaration) its attempts'
	// scratch, run output and cache directories go on, instead of the first
	// its executor serves; the execution is planned onto that store's node.
	// Absent from the JSON when empty.
	Store string `toml:"store" json:"store,omitempty"`
	// Regenerable: what a run of this task writes to its output directory
	// can be made again by running the task again (store/temporal.go): it is
	// not copied to a durable store, only its identity (its file list) is
	// kept; it is evicted when its store runs short of room and made again
	// when an execution needs it. Absent from the JSON when false.
	Regenerable bool `toml:"regenerable" json:"regenerable,omitempty"`
	// Source names the project's [sources.NAME] the task runs in: its
	// attempts run in the snapshot made of it when the task was declared,
	// cwd relative to it (store/sources.go). Absent from the JSON when
	// empty.
	Source string `toml:"source" json:"source,omitempty"`
	// Image names the project's [images.NAME] the task runs in: its attempts
	// run in a container of the image its reference named when the task was
	// declared, on an executor that runs containers (executor/container.go).
	// Absent from the JSON when empty.
	Image string `toml:"image" json:"image,omitempty"`
	// Streams names the project's [streams.NAME] the task reads: each
	// attempt gets KAIRO_STREAM_<NAME>, where a loader in its container hands
	// it its records (streams.go). StreamDecls are those streams as declared,
	// with their raws' files (made by Normalize, part of the task's digest).
	// Absent from the JSON when empty.
	Streams     []string     `toml:"streams" json:"streams,omitempty"`
	StreamDecls []StreamDecl `toml:"-" json:"stream_decls,omitempty"`
	// ContinueAfterLoss: when an attempt of the task is lost (its node lost
	// power, its agent went away) the task goes on from its latest published
	// checkpoint, on the node that published it, once nothing of the lost
	// attempt can still run (its lease released), instead of being blocked
	// (store/orchestration.go). Checkpointable only, not a gang. Absent from
	// the JSON when false.
	ContinueAfterLoss bool     `toml:"continue_after_loss" json:"continue_after_loss,omitempty"`
	Secrets           []string `toml:"secrets" json:"secrets,omitempty"`
}

// Gang is [tasks.execution.gang]: size, an optional rendezvous port, and
// [[tasks.execution.gang.ranks]] overriding argv, cwd, executor labels,
// exclusive or capacity of a rank; a rank's env is merged over the task's (the
// rank's value wins).
type Gang struct {
	Size  int        `toml:"size" json:"size"`
	Port  int        `toml:"port" json:"port,omitempty"`
	Ranks []GangRank `toml:"ranks" json:"ranks,omitempty"`
	// What its members' links must be: a round trip of at most max_rtt_ms,
	// at least min_mib_per_second each way, metered ones allowed or not
	// (store/fabric_evidence.go). Absent from the JSON when unset.
	MaxRTTMillis    float64 `toml:"max_rtt_ms" json:"max_rtt_ms,omitempty"`
	MinMiBPerSecond float64 `toml:"min_mib_per_second" json:"min_mib_per_second,omitempty"`
	Metered         bool    `toml:"metered" json:"metered,omitempty"`
}

type GangRank struct {
	Rank     int               `toml:"rank" json:"rank"`
	Argv     []string          `toml:"argv" json:"argv,omitempty"`
	CWD      string            `toml:"cwd" json:"cwd,omitempty"`
	Executor *ExecutorSelector `toml:"executor" json:"executor,omitempty"`
	Env      map[string]string `toml:"env" json:"env,omitempty"`
	// Exclusive ([[tasks.execution.gang.ranks.exclusive]], or `exclusive = []`
	// for no GPU) and Capacity ([tasks.execution.gang.ranks.capacity]) replace
	// the task's for this rank when given. Absent from the JSON when unset, so
	// existing task digests do not change.
	Exclusive *[]ExclusiveRequest `toml:"exclusive" json:"exclusive,omitempty"`
	Capacity  *CapacityRequest    `toml:"capacity" json:"capacity,omitempty"`
}

type ExecutorSelector struct {
	Labels map[string]string `toml:"labels" json:"labels"`
	// Node pins the task to the executors of one node (a hardware bench of
	// that node's device). Absent from the JSON when unset, so existing task
	// digests do not change.
	Node string `toml:"node" json:"node,omitempty"`
}

type ExclusiveRequest struct {
	Kind  string `toml:"kind" json:"kind"`
	Count int    `toml:"count" json:"count"`
	// Device pins the request to one GPU by its UUID (count 1). Absent from
	// the JSON when unset, so existing task digests do not change.
	Device                     string `toml:"device" json:"device,omitempty"`
	SameNode                   bool   `toml:"same_node" json:"same_node"`
	MinTotalMemoryBytes        int64  `toml:"min_total_memory_bytes" json:"min_total_memory_bytes"`
	MinObservedFreeMemoryBytes int64  `toml:"min_observed_free_memory_bytes" json:"min_observed_free_memory_bytes"`
	OnExternalClaim            string `toml:"on_external_claim" json:"on_external_claim"`
	OnUnattributedActivity     string `toml:"on_unattributed_activity" json:"on_unattributed_activity"`
	OnStaleObservation         string `toml:"on_stale_observation" json:"on_stale_observation"`
}

type CapacityRequest struct {
	CPUMillis int64 `toml:"cpu_millis" json:"cpu_millis"`
	// CPUMillisMin is the least of CPUMillis the execution keeps: finite
	// executions may be admitted on the rest, slowing it down.
	CPUMillisMin int64         `toml:"cpu_millis_min" json:"cpu_millis_min,omitempty"`
	RAMBytes     int64         `toml:"ram_bytes" json:"ram_bytes"`
	Strength     string        `toml:"strength" json:"strength"`
	Disks        []DiskRequest `toml:"disks" json:"disks"`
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
	// Warnings: what the declaration says that Kairo no longer reads
	// (a task's priority), for the CLI to show.
	Warnings []string
}

// ExternalDependencies are the tasks the file's tasks depend on that it does
// not declare (by name, sorted): tasks of the project declared by another
// file, which the daemon resolves when applying.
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

// Parse reads a ProjectSpec TOML file. A top-level [defaults] table (queue,
// policy, execution) is expanded into every Task before validation, so the
// normalized spec, its digest and every Task digest are the same as for the
// file written out in full; the daemon never sees [defaults].
func Parse(source []byte) (Validated, error) {
	manifest, err := Decode(source)
	if err != nil {
		return Validated{}, err
	}
	return Normalize(manifest)
}

// Decode reads a ProjectSpec TOML file ([defaults] expanded) without
// validating it: what an apply adds to it (a Hugging Face raw's listing)
// goes in before Normalize.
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
		return Manifest{}, fmt.Errorf("unknown project declaration field %q", undecoded[0].String())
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
	// no task is a declaration too: a kairo_task.toml whose tasks have all
	// finished and been pruned (issue #52)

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
			cwd := path.Clean(strings.ReplaceAll(strings.TrimSpace(task.Execution.CWD), `\`, "/"))
			if cwd == ".." || strings.HasPrefix(cwd, "../") || path.IsAbs(cwd) || strings.Contains(cwd, ":") {
				return Validated{}, fmt.Errorf("task %q runs in source %q: its cwd %q must be a directory of the snapshot (relative)", task.Name, task.Execution.Source, task.Execution.CWD)
			}
			task.Execution.CWD = cwd
		}
		// a rank's own cwd is held to the task's rules: a directory of the
		// snapshot (relative, not above it), or without a source an
		// absolute path in the image
		if g := task.Execution.Gang; g != nil {
			for j := range g.Ranks {
				r := &g.Ranks[j]
				if strings.TrimSpace(r.CWD) == "" {
					continue
				}
				switch {
				case task.Execution.Source != "":
					cwd := path.Clean(strings.ReplaceAll(strings.TrimSpace(r.CWD), `\`, "/"))
					if cwd == ".." || strings.HasPrefix(cwd, "../") || path.IsAbs(cwd) || strings.Contains(cwd, ":") {
						return Validated{}, fmt.Errorf("task %q rank %d runs in source %q: its cwd %q must be a directory of the snapshot (relative)", task.Name, r.Rank, task.Execution.Source, r.CWD)
					}
					r.CWD = cwd
				case task.Execution.Image != "" && !path.IsAbs(strings.TrimSpace(r.CWD)):
					return Validated{}, fmt.Errorf("task %q rank %d runs in image %q without a source: its cwd %q must be an absolute path in the image", task.Name, r.Rank, task.Execution.Image, r.CWD)
				}
			}
		}
		task.Name = strings.TrimSpace(task.Name)
		task.Queue = strings.TrimSpace(task.Queue)
		task.Policy = strings.TrimSpace(task.Policy)
		if task.Name == "" || task.Queue == "" {
			return Validated{}, fmt.Errorf("task %d requires name and queue", i)
		}
		if _, exists := taskNames[task.Name]; exists {
			return Validated{}, fmt.Errorf("duplicate task name %q", task.Name)
		}
		taskNames[task.Name] = struct{}{}
		if task.Policy != PolicyRunToCompletion && task.Policy != PolicyPersistent {
			return Validated{}, fmt.Errorf("task %q has unsupported policy %q (%s or %s)", task.Name, task.Policy, PolicyRunToCompletion, PolicyPersistent)
		}
		if err := normalizeExecution(&task.Execution); err != nil {
			return Validated{}, fmt.Errorf("task %q execution: %w", task.Name, err)
		}
		if task.Policy == PolicyPersistent {
			if err := persistentExecution(task.Execution); err != nil {
				return Validated{}, fmt.Errorf("task %q (%s): %w", task.Name, PolicyPersistent, err)
			}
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
			if in.Task != "" && !slices.Contains(task.DependsOn, in.Task) {
				return Validated{}, fmt.Errorf("task %q input %q names task %q, which it does not depend on (add it to depends_on)", task.Name, in.Name, in.Task)
			}
		}
	}
	// A dependency the file does not declare names a task the project already
	// has, declared by another file: the daemon resolves it when applying, and
	// refuses the apply if the project has no such task (issue #12). It
	// cannot close a cycle: a task declared before depends only on tasks
	// declared before it.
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
	// a persistent task never succeeds: nothing can wait for it
	persistent := map[string]bool{}
	for _, task := range manifest.Tasks {
		persistent[task.Name] = task.Policy == PolicyPersistent
	}
	for _, task := range manifest.Tasks {
		for _, dependency := range task.DependsOn {
			if persistent[dependency] {
				return Validated{}, fmt.Errorf("task %q depends on %q, a persistent task (%s), which never succeeds", task.Name, dependency, PolicyPersistent)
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
	// The snapshots and image pins an apply sends are not the declaration:
	// the same file applied again with other code, or once a tag names
	// another image, has the same digest.
	snapshots, pins, rawFiles, files, declared := manifest.Snapshots, manifest.ImagePins, manifest.RawFiles, manifest.SpecFiles, manifest.DeclaredDigests
	manifest.Snapshots, manifest.ImagePins, manifest.RawFiles, manifest.SpecFiles, manifest.DeclaredDigests = nil, nil, nil, nil, nil
	normalized, err := json.Marshal(manifest)
	manifest.Snapshots, manifest.ImagePins, manifest.RawFiles, manifest.SpecFiles, manifest.DeclaredDigests = snapshots, pins, rawFiles, files, declared
	if err != nil {
		return Validated{}, err
	}
	return Validated{Manifest: manifest, Normalized: normalized, Digest: digest(normalized), TaskDigests: taskDigests, Warnings: warnings}, nil
}

// persistentExecution refuses what a persistent task cannot be: it is
// killed, never suspended (not checkpointable, so not preemptible nor going
// on after a loss), it never ends (no start_by or finish_by to keep, no
// output to make again), and it runs on one node (no gang).
func persistentExecution(value Execution) error {
	switch {
	case value.Checkpointable || value.Preemptible:
		return errors.New("a persistent task is killed and started again, never suspended: not checkpointable or preemptible")
	case value.ContinueAfterLoss:
		return errors.New("a persistent task is started again after a loss anyway: not continue_after_loss")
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

// expandDefaults merges [defaults] into each [[tasks]] entry: a Task's own value
// wins, tables merge key by key (so a Task can override one capacity field or
// add an executor label), arrays and scalars are replaced whole. With
// [defaults] present, a Task that omits depends_on gets an empty list, the
// same digest as writing `depends_on = []`. Without [defaults] the source is
// returned unchanged. declared is each Task's digest as written, before the
// merge (Manifest.DeclaredDigests).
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

// mergeTables returns a new table with over's keys on top of base's; nested
// tables are merged recursively and nothing in base or over is mutated.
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

// Port is one of [[tasks.execution.ports]].
type Port struct {
	Container int `toml:"container" json:"container"`
	Host      int `toml:"host" json:"host,omitempty"`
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
	}
	sort.Slice(value.Ports, func(i, j int) bool { return value.Ports[i].Host < value.Ports[j].Host })
	secrets, err := selectors.NormalizeSecrets(value.Secrets)
	if err != nil {
		return err
	}
	value.Secrets = secrets
	if len(secrets) > 0 && value.Gang != nil {
		return errors.New("secrets are for a single execution, not a gang")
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
	// The task's env reaches every rank, so it is checked against a GPU any rank
	// leases; a rank's env against its own.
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
	if capacity.CPUMillis < 0 || capacity.RAMBytes < 0 {
		return errors.New("capacity cannot be negative")
	}
	if capacity.CPUMillisMin < 0 || capacity.CPUMillisMin > capacity.CPUMillis {
		return errors.New("cpu_millis_min must be between 0 and cpu_millis")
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

// rankExclusive is the exclusive request one rank of the task makes: its own
// when it gives one, the task's otherwise.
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

// normalizeGang checks a gang and puts its rank overrides in rank order with
// normalized requests. Rank envs are checked by normalizeExecution, which knows
// each rank's resources.
func normalizeGang(gang *Gang) error {
	// its members' addresses are hosts 1 on of their segment's /24 (the
	// last one is a wslc network's gateway)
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

// EveryTaskInAnImage refuses a declaration with a task that names no
// image: every executor runs containers, so such a task would never run.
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
