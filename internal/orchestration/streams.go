package orchestration

import (
	"encoding/json"
	"fmt"
	"kairo/internal/datainput"
	"kairo/internal/loader"
	"net/url"
	"path"
	"regexp"
	"slices"
	"sort"
	"strings"
)

type Raw struct {
	URLs   []string `toml:"urls" json:"urls,omitempty"`
	HF     *HFRaw   `toml:"hf" json:"hf,omitempty"`
	Data   string   `toml:"data" json:"data,omitempty"`
	Object string   `toml:"object" json:"object,omitempty"`
	Files  []string `toml:"files" json:"files,omitempty"`
}

const ObjectURLScheme = "kairo-object:"

func ObjectFileURL(objectID, path string) string { return ObjectURLScheme + objectID + "/" + path }

func ParseObjectFileURL(u string) (string, string, bool) {
	rest, ok := strings.CutPrefix(u, ObjectURLScheme)
	if !ok {
		return "", "", false
	}
	objectID, p, ok := strings.Cut(rest, "/")
	if !ok || !objectIDName.MatchString(objectID) || !validObjectPath(p) {
		return "", "", false
	}
	return objectID, p, true
}

var objectIDName = regexp.MustCompile(`^obj_[0-9a-f]{32}$`)

func validObjectPath(p string) bool {
	if p == "" || strings.HasPrefix(p, "/") || strings.ContainsAny(p, "\\\x00") {
		return false
	}
	for _, part := range strings.Split(p, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

type HFRaw struct {
	Repo     string   `toml:"repo" json:"repo"`
	Revision string   `toml:"revision" json:"revision"`
	Files    []string `toml:"files" json:"files"`
	Type     string   `toml:"type" json:"type,omitempty"`
}

type RawFile struct {
	Name      string `json:"name"`
	URL       string `json:"url"`
	Size      int64  `json:"size,omitempty"`
	SHA256    string `json:"sha256,omitempty"`
	SizeKnown bool   `json:"size_known,omitempty"`
}

type Stream struct {
	Sources     []StreamSource `toml:"sources" json:"sources"`
	Shuffle     StreamShuffle  `toml:"shuffle" json:"shuffle"`
	Stages      []StreamStage  `toml:"stages" json:"stages,omitempty"`
	Epochs      *int64         `toml:"epochs" json:"epochs"`
	MemoryBytes int64          `toml:"memory_bytes" json:"memory_bytes,omitempty"`
	WeightBy    string         `toml:"weight_by" json:"weight_by,omitempty"`
}

type StreamSource struct {
	Raw    string `toml:"raw" json:"raw"`
	Weight int    `toml:"weight" json:"weight"`
	Format string `toml:"format" json:"format"`
	Field  string `toml:"field" json:"field,omitempty"`
	Epochs int64  `toml:"epochs" json:"epochs,omitempty"`
}

type StreamShuffle struct {
	Seed  uint64 `toml:"seed" json:"seed"`
	Block int    `toml:"block" json:"block,omitempty"`
	Files bool   `toml:"files" json:"files,omitempty"`
}

type StreamStage struct {
	Argv    []string `toml:"argv" json:"argv"`
	Workers int      `toml:"workers" json:"workers,omitempty"`
	Info    bool     `toml:"info" json:"info,omitempty"`
}

type StreamDecl struct {
	Name            string               `json:"name"`
	Stream          Stream               `json:"stream"`
	Files           map[string][]RawFile `json:"files"`
	Order           int                  `json:"order,omitempty"`
	Records         int64                `json:"records,omitempty"`
	StartCheckpoint string               `json:"start_checkpoint,omitempty"`
}

func SameReading(a, b StreamDecl) bool {
	key := func(d StreamDecl) string {
		s := d.Stream
		s.MemoryBytes = 0
		body, _ := json.Marshal(struct {
			Stream Stream               `json:"stream"`
			Files  map[string][]RawFile `json:"files"`
		}{s, d.Files})
		return string(body)
	}
	return a.Name == b.Name && key(a) == key(b)
}

var (
	streamName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{0,63}$`)
	hfRepo     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*$`)
	commitHash = regexp.MustCompile(`^[0-9a-f]{40}$`)
	sha256Hex  = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

func StreamEnv(name string) string {
	return "KAIRO_STREAM_" + strings.ToUpper(notEnvChar.ReplaceAllString(name, "_"))
}

var notEnvChar = regexp.MustCompile(`[^A-Za-z0-9]`)

func HFFileURL(h HFRaw, name string) string {
	prefix := "https://huggingface.co/"
	if h.Type != "model" {
		prefix += "datasets/"
	}
	return prefix + h.Repo + "/resolve/" + h.Revision + "/" + (&url.URL{Path: name}).EscapedPath()
}

func objectRawFiles(name string, raw Raw, listings map[string][]RawFile) ([]RawFile, error) {
	if raw.Object != "" && !objectIDName.MatchString(raw.Object) {
		return nil, fmt.Errorf("raw %q: object %q is no object id (obj_ and 32 hex digits)", name, raw.Object)
	}
	for _, p := range raw.Files {
		if _, err := path.Match(p, ""); err != nil {
			return nil, fmt.Errorf("raw %q: file pattern %q: %w", name, p, err)
		}
	}
	what := "object " + raw.Object
	if raw.Data != "" {
		what = "data " + raw.Data
	}
	resolved, ok := listings[name]
	if !ok {
		return nil, fmt.Errorf("raw %q: this apply sent no file list of %s (apply with a kairo that resolves them)", name, what)
	}
	if len(resolved) == 0 {
		return nil, fmt.Errorf("raw %q: no file of %s matches %v", name, what, raw.Files)
	}
	objectID := ""
	for i, f := range resolved {
		id, p, ok := ParseObjectFileURL(f.URL)
		matches := len(raw.Files) == 0
		for _, pattern := range raw.Files {
			hit, _ := path.Match(pattern, p)
			matches = matches || hit
		}
		if !ok || p != f.Name || !matches || i > 0 && id != objectID || raw.Object != "" && id != raw.Object || !f.SizeKnown || f.Size < 0 || !sha256Hex.MatchString(f.SHA256) {
			return nil, fmt.Errorf("raw %q: the file list's file %q is not one of %s matching %v", name, f.Name, what, raw.Files)
		}
		if i > 0 && resolved[i-1].Name >= f.Name {
			return nil, fmt.Errorf("raw %q: the file list is not in order by name, each once (%q after %q)", name, f.Name, resolved[i-1].Name)
		}
		objectID = id
	}
	return resolved, nil
}

func normalizeStreams(m *Manifest) error {
	files := map[string][]RawFile{}
	for name, raw := range m.Raws {
		if !streamName.MatchString(name) {
			return fmt.Errorf("raw name %q: a letter, then letters, digits, '_' or '-' (64 at most)", name)
		}
		kinds := 0
		for _, set := range []bool{len(raw.URLs) > 0, raw.HF != nil, raw.Data != "", raw.Object != ""} {
			if set {
				kinds++
			}
		}
		if len(raw.Files) > 0 && raw.Data == "" && raw.Object == "" {
			return fmt.Errorf("raw %q: files are patterns of a data object's files (data or object)", name)
		}
		switch {
		case kinds != 1:
			return fmt.Errorf("raw %q: urls, hf, data or object, one of them", name)
		case raw.Data != "" || raw.Object != "":
			resolved, err := objectRawFiles(name, raw, m.RawFiles)
			if err != nil {
				return err
			}
			files[name] = resolved
		case raw.HF != nil:
			h := raw.HF
			if !hfRepo.MatchString(h.Repo) || !commitHash.MatchString(h.Revision) || len(h.Files) == 0 || h.Type != "" && h.Type != "dataset" && h.Type != "model" {
				return fmt.Errorf("raw %q: hf needs repo (owner/name), revision (a 40-hex commit: the same files for good), files (patterns) and type dataset or model", name)
			}
			for _, p := range h.Files {
				if _, err := path.Match(p, ""); err != nil {
					return fmt.Errorf("raw %q: file pattern %q: %w", name, p, err)
				}
			}
			resolved, ok := m.RawFiles[name]
			if !ok {
				return fmt.Errorf("raw %q: this apply sent no listing of %s at %s (apply with a kairo that resolves them)", name, h.Repo, h.Revision)
			}
			if len(resolved) == 0 {
				return fmt.Errorf("raw %q: no file of %s at %s matches %v", name, h.Repo, h.Revision, h.Files)
			}
			for i, f := range resolved {
				matches := false
				for _, p := range h.Files {
					ok, _ := path.Match(p, f.Name)
					matches = matches || ok
				}
				if !matches || f.URL != HFFileURL(*h, f.Name) || f.Size < 0 || !f.SizeKnown || f.SHA256 != "" && !sha256Hex.MatchString(f.SHA256) {
					return fmt.Errorf("raw %q: the listing's file %q is not one of %s at %s matching %v", name, f.Name, h.Repo, h.Revision, h.Files)
				}
				if i > 0 && resolved[i-1].Name >= f.Name {
					return fmt.Errorf("raw %q: the listing is not in order by name, each once (%q after %q)", name, f.Name, resolved[i-1].Name)
				}
			}
			files[name] = resolved
		case len(raw.URLs) > 0:
			if _, sent := m.RawFiles[name]; sent {
				return fmt.Errorf("raw %q: a listing sent for urls", name)
			}
			seen := map[string]bool{}
			for _, u := range raw.URLs {
				parsed, err := url.Parse(u)
				if err != nil {
					return fmt.Errorf("raw %q: %q is not an http(s) URL of a file", name, u)
				}
				base := path.Base(parsed.Path)
				if parsed.Scheme != "https" && parsed.Scheme != "http" || parsed.Host == "" || base == "/" || base == "." {
					return fmt.Errorf("raw %q: %q is not an http(s) URL of a file", name, u)
				}
				if seen[base] {
					return fmt.Errorf("raw %q: two files named %q (each URL's last path element names its file)", name, base)
				}
				seen[base] = true
				files[name] = append(files[name], RawFile{Name: base, URL: u})
			}
		}
	}
	for name := range m.RawFiles {
		if _, ok := m.Raws[name]; !ok {
			return fmt.Errorf("a listing of %q, which is no [raws.%s]", name, name)
		}
	}
	byURL := map[string]RawFile{}
	for name, fs := range files {
		for _, f := range fs {
			if other, ok := byURL[f.URL]; ok && (other.SHA256 != f.SHA256 || other.Size != f.Size || other.SizeKnown != f.SizeKnown) {
				return fmt.Errorf("raw %q: %s is published otherwise in another raw (one URL is one file)", name, f.URL)
			}
			byURL[f.URL] = f
		}
	}
	for name, s := range m.Streams {
		if !streamName.MatchString(name) {
			return fmt.Errorf("stream name %q: a letter, then letters, digits, '_' or '-' (64 at most)", name)
		}
		if len(s.Sources) == 0 {
			return fmt.Errorf("stream %q has no sources", name)
		}
		for i, src := range s.Sources {
			if _, ok := m.Raws[src.Raw]; !ok {
				return fmt.Errorf("stream %q source %d reads raw %q, which is no [raws.%s]", name, i, src.Raw, src.Raw)
			}
			if _, err := loader.CountKey(src.Format, src.Field, ""); err != nil {
				return fmt.Errorf("stream %q source %d: %w", name, i, err)
			}
			if src.Weight == 0 {
				s.Sources[i].Weight = 1
			}
			if s.Sources[i].Weight < 1 {
				return fmt.Errorf("stream %q source %d: weight %d", name, i, src.Weight)
			}
			if src.Epochs < 0 {
				return fmt.Errorf("stream %q source %d: epochs %d (0: no end of its own)", name, i, src.Epochs)
			}
		}
		if s.Shuffle.Block < 0 || s.Shuffle.Block > 1<<24 {
			return fmt.Errorf("stream %q: shuffle block %d (0 to %d)", name, s.Shuffle.Block, 1<<24)
		}
		switch s.WeightBy {
		case "", "input":
			s.WeightBy = ""
			weights := make([]int, len(s.Sources))
			for i, src := range s.Sources {
				weights[i] = src.Weight
			}
			if err := loader.CheckMix(weights); err != nil {
				return fmt.Errorf("stream %q (weight_by = \"input\"): %w", name, err)
			}
		case "output":
			if len(s.Stages) == 0 {
				return fmt.Errorf("stream %q: weight_by = \"output\" weighs what the stages give, and it has none", name)
			}
			for i, src := range s.Sources {
				if src.Weight > 1_000_000 {
					return fmt.Errorf("stream %q source %d: weight %d (1 to 1000000)", name, i, src.Weight)
				}
			}
		default:
			return fmt.Errorf("stream %q: weight_by %q (input or output)", name, s.WeightBy)
		}
		for i, st := range s.Stages {
			if len(st.Argv) == 0 || st.Workers < 0 || st.Workers > 256 {
				return fmt.Errorf("stream %q stage %d: an argv and 1 to 256 workers", name, i)
			}
		}
		if s.Epochs == nil {
			one := int64(1)
			s.Epochs = &one
		} else if *s.Epochs < 0 {
			return fmt.Errorf("stream %q: epochs %d", name, *s.Epochs)
		}
		if s.MemoryBytes < 0 {
			return fmt.Errorf("stream %q: memory_bytes %d", name, s.MemoryBytes)
		}
		m.Streams[name] = s
	}
	for i := range m.Tasks {
		ex := &m.Tasks[i].Execution
		ex.StreamDecls = nil
		for name, n := range ex.StreamRecords {
			if !slices.Contains(ex.Streams, name) {
				return fmt.Errorf("task %q: stream_records names stream %q, which the task does not read", m.Tasks[i].Name, name)
			}
			if n < 1 {
				return fmt.Errorf("task %q: stream_records of %q: %d (the records the task takes from it, 1 or more)", m.Tasks[i].Name, name, n)
			}
		}
		for name, input := range ex.StreamStarts {
			if !slices.Contains(ex.Streams, name) {
				return fmt.Errorf("task %q: stream_starts names stream %q, which the task does not read", m.Tasks[i].Name, name)
			}
			at := slices.IndexFunc(ex.Inputs, func(in datainput.Input) bool { return in.Name == input })
			if at < 0 || ex.Inputs[at].Task == "" || ex.Inputs[at].Checkpoint == "" {
				return fmt.Errorf("task %q: stream_starts of %q: %q is no input of the task that reads a task's checkpoint (an input with task = \"...\" and checkpoint = \"latest\" or a checkpoint's command id)", m.Tasks[i].Name, name, input)
			}
		}
		names := append([]string(nil), ex.Streams...)
		sort.Strings(names)
		envs := map[string]string{}
		for j, name := range names {
			if other, taken := envs[StreamEnv(name)]; taken && other != name {
				return fmt.Errorf("task %q reads streams %q and %q, both found at %s: rename one", m.Tasks[i].Name, other, name, StreamEnv(name))
			}
			envs[StreamEnv(name)] = name
			s, ok := m.Streams[name]
			if !ok {
				return fmt.Errorf("task %q reads stream %q, which is no [streams.%s]", m.Tasks[i].Name, name, name)
			}
			if j > 0 && names[j-1] == name {
				return fmt.Errorf("task %q names stream %q twice", m.Tasks[i].Name, name)
			}
			if ex.Image == "" {
				return fmt.Errorf("task %q reads stream %q: a stream's loader runs in the task's container (an image)", m.Tasks[i].Name, name)
			}
			if ex.Gang != nil {
				return fmt.Errorf("task %q: a gang does not read streams yet", m.Tasks[i].Name)
			}
			decl := StreamDecl{Name: name, Stream: s, Files: map[string][]RawFile{}, Records: ex.StreamRecords[name]}
			for _, src := range s.Sources {
				decl.Files[src.Raw] = files[src.Raw]
			}
			ex.StreamDecls = append(ex.StreamDecls, decl)
		}
		ex.Streams = names
	}
	return nil
}
