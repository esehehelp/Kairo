package orchestration

import (
	"strings"
	"testing"
)

const streamManifest = `schema_version = 1
[project]
name = "neo"
[images.py]
ref = "python:3.12-slim"
[raws.wiki]
urls = ["https://dumps.example.org/jawiki/20261101/jawiki-pages.xml.bz2", "https://dumps.example.org/jawiki/20261101/abstract.xml.gz"]
[raws.web]
hf = { repo = "someone/web-ja", revision = "0123456789abcdef0123456789abcdef01234567", files = ["data/*.parquet"] }
[streams.mix]
sources = [ { raw = "wiki", weight = 3, format = "text.bz2" }, { raw = "web", format = "jsonl", field = "text" } ]
shuffle = { seed = 7, block = 1024, files = true }
stages = [ { argv = ["bin/norm"], workers = 4 } ]
memory_bytes = 1073741824
[[tasks]]
name = "train"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "-m", "train"]
cwd = "/work"
image = "py"
streams = ["mix"]
`

func webListing() map[string][]RawFile {
	h := HFRaw{Repo: "someone/web-ja", Revision: "0123456789abcdef0123456789abcdef01234567", Files: []string{"data/*.parquet"}}
	return map[string][]RawFile{"web": {
		{Name: "data/a.parquet", URL: HFFileURL(h, "data/a.parquet"), Size: 10, SHA256: strings.Repeat("a", 64), SizeKnown: true},
		{Name: "data/b.parquet", URL: HFFileURL(h, "data/b.parquet"), Size: 20, SizeKnown: true},
	}}
}

func TestATaskReadsDeclaredStreams(t *testing.T) {
	if _, err := Parse([]byte(streamManifest)); err == nil || !strings.Contains(err.Error(), "sent no listing") {
		t.Fatalf("a Hugging Face raw without its listing: %v", err)
	}
	parsed, err := parseWithListing(streamManifest, webListing())
	if err != nil {
		t.Fatal(err)
	}
	ex := parsed.Manifest.Tasks[0].Execution
	if len(ex.StreamDecls) != 1 {
		t.Fatalf("decls %+v", ex.StreamDecls)
	}
	d := ex.StreamDecls[0]
	if d.Name != "mix" || *d.Stream.Epochs != 1 || d.Stream.Sources[1].Weight != 1 || len(d.Files["wiki"]) != 2 || d.Files["wiki"][0].Name != "jawiki-pages.xml.bz2" ||
		len(d.Files["web"]) != 2 || d.Files["web"][0].URL != "https://huggingface.co/datasets/someone/web-ja/resolve/0123456789abcdef0123456789abcdef01234567/data/a.parquet" {
		t.Fatalf("decl %+v", d)
	}
	other := webListing()
	other["web"] = other["web"][:1]
	again, err := parseWithListing(streamManifest, other)
	if err != nil || again.TaskDigests["train"] == parsed.TaskDigests["train"] {
		t.Fatalf("another listing, the same task digest %s: %v", again.TaskDigests["train"], err)
	}
	for _, bad := range []struct{ from, to, want string }{
		{`streams = ["mix"]`, `streams = ["other"]`, "which is no [streams.other]"},
		{`{ raw = "wiki"`, `{ raw = "none"`, "which is no [raws.none]"},
		{`revision = "0123456789abcdef0123456789abcdef01234567"`, `revision = "main"`, "40-hex commit"},
		{`format = "text.bz2"`, `format = "xml"`, "the framing is one of"},
		{`format = "text.bz2"`, `format = "parquet.zst"`, "no compression around them"},
		{`format = "text.bz2"`, `format = "text", field = "x"`, "a field is of jsonl, csv"},
		{`image = "py"`, `source = "x"`, "which is no [sources.x]"},
		{"image = \"py\"\n", "", "runs in the task's container"},
		{`"https://dumps.example.org/jawiki/20261101/abstract.xml.gz"`, `"https://dumps.example.org/other/jawiki-pages.xml.bz2"`, "two files named"},
		{`urls = [`, `hf = { repo = "a/b", revision = "0123456789abcdef0123456789abcdef01234567", files = ["*"] }
urls = [`, "urls, hf, data or object, one of them"},
	} {
		text := strings.Replace(streamManifest, bad.from, bad.to, 1)
		if text == streamManifest {
			t.Fatalf("%q not in the manifest", bad.from)
		}
		if _, err := parseWithListing(text, webListing()); err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Fatalf("%s -> %s: %v, want %q", bad.from, bad.to, err, bad.want)
		}
	}
	forged := webListing()
	forged["web"][0].URL = "https://elsewhere.example.org/a.parquet"
	if _, err := parseWithListing(streamManifest, forged); err == nil || !strings.Contains(err.Error(), "is not one of") {
		t.Fatalf("a listing of another place: %v", err)
	}
}

func withObjectListing(text string, listing map[string][]RawFile) (Validated, error) {
	m, err := Decode([]byte(text))
	if err != nil {
		return Validated{}, err
	}
	m.RawFiles = listing
	return Normalize(m)
}

func TestARawMayBeTheFilesOfADataObject(t *testing.T) {
	const objectID = "obj_0123456789abcdef0123456789abcdef"
	sha := strings.Repeat("ab", 32)
	text := strings.Replace(streamManifest, `[raws.web]
hf = { repo = "someone/web-ja", revision = "0123456789abcdef0123456789abcdef01234567", files = ["data/*.parquet"] }`, `[raws.web]
data = "corpus-v7/web"
files = ["part-*"]`, 1)
	listing := func() map[string][]RawFile {
		return map[string][]RawFile{"web": {
			{Name: "part-0.parquet", URL: ObjectFileURL(objectID, "part-0.parquet"), Size: 10, SHA256: sha, SizeKnown: true},
			{Name: "part-1.parquet", URL: ObjectFileURL(objectID, "part-1.parquet"), Size: 20, SHA256: sha, SizeKnown: true},
		}}
	}
	if _, err := withObjectListing(text, nil); err == nil || !strings.Contains(err.Error(), "no file list of data corpus-v7/web") {
		t.Fatalf("without its file list: %v", err)
	}
	parsed, err := withObjectListing(text, listing())
	if err != nil {
		t.Fatal(err)
	}
	d := parsed.Manifest.Tasks[0].Execution.StreamDecls[0]
	if got := d.Files["web"]; len(got) != 2 || got[1].URL != "kairo-object:"+objectID+"/part-1.parquet" {
		t.Fatalf("files %+v", got)
	}
	for _, bad := range []struct {
		change func(map[string][]RawFile)
		want   string
	}{
		{func(l map[string][]RawFile) {
			l["web"][1].URL = ObjectFileURL("obj_ffffffffffffffffffffffffffffffff", "part-1.parquet")
		}, "is not one of"},
		{func(l map[string][]RawFile) {
			l["web"][1].Name, l["web"][1].URL = "other.parquet", ObjectFileURL(objectID, "other.parquet")
		}, "is not one of"},
		{func(l map[string][]RawFile) { l["web"][0].SHA256 = "" }, "is not one of"},
		{func(l map[string][]RawFile) { l["web"][0], l["web"][1] = l["web"][1], l["web"][0] }, "not in order"},
		{func(l map[string][]RawFile) { l["web"][0].URL = ObjectFileURL(objectID, "../part-0.parquet") }, "is not one of"},
	} {
		l := listing()
		bad.change(l)
		if _, err := withObjectListing(text, l); err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Fatalf("%+v: %v, want %q", l["web"], err, bad.want)
		}
	}
	both := strings.Replace(text, `data = "corpus-v7/web"`, `data = "corpus-v7/web"
object = "`+objectID+`"`, 1)
	if _, err := withObjectListing(both, listing()); err == nil || !strings.Contains(err.Error(), "one of them") {
		t.Fatalf("data and object: %v", err)
	}
	patternOnURLs := strings.Replace(streamManifest, `"https://dumps.example.org/jawiki/20261101/abstract.xml.gz"]`, `"https://dumps.example.org/jawiki/20261101/abstract.xml.gz"]
files = ["*"]`, 1)
	if _, err := parseWithListing(patternOnURLs, webListing()); err == nil || !strings.Contains(err.Error(), "patterns of a data object's files") {
		t.Fatalf("files on urls: %v", err)
	}
	if _, _, ok := ParseObjectFileURL("kairo-object:" + objectID + "/a//b"); ok {
		t.Fatal("an empty path element taken")
	}
}

func TestASourceMayEndAfterItsOwnEpochsAndAStageMayBeToldOfEachRecord(t *testing.T) {
	text := strings.Replace(strings.Replace(streamManifest, `field = "text" }`, `field = "text", epochs = 2 }`, 1), `workers = 4 }`, `workers = 4, info = true }`, 1)
	parsed, err := parseWithListing(text, webListing())
	if err != nil {
		t.Fatal(err)
	}
	d := parsed.Manifest.Tasks[0].Execution.StreamDecls[0]
	if d.Stream.Sources[0].Epochs != 0 || d.Stream.Sources[1].Epochs != 2 || !d.Stream.Stages[0].Info {
		t.Fatalf("decl %+v", d.Stream)
	}
	plain, err := parseWithListing(streamManifest, webListing())
	if err != nil {
		t.Fatal(err)
	}
	if parsed.TaskDigests["train"] == plain.TaskDigests["train"] {
		t.Fatal("a source's epochs and a stage's info left the task's digest as it was")
	}
	bad := strings.Replace(streamManifest, `field = "text" }`, `field = "text", epochs = -1 }`, 1)
	if _, err := parseWithListing(bad, webListing()); err == nil || !strings.Contains(err.Error(), "epochs -1") {
		t.Fatalf("a source of -1 epochs: %v", err)
	}
}

func parseWithListing(text string, listing map[string][]RawFile) (Validated, error) {
	v, err := Parse([]byte(text))
	if err == nil || !strings.Contains(err.Error(), "sent no listing") {
		return v, err
	}
	m, err := Decode([]byte(text))
	if err != nil {
		return Validated{}, err
	}
	m.RawFiles = listing
	return Normalize(m)
}

func TestATaskSaysHowManyRecordsItTakesFromAStream(t *testing.T) {
	parsed, err := parseWithListing(streamManifest+"stream_records = { mix = 22000000 }\n", webListing())
	if err != nil {
		t.Fatal(err)
	}
	if d := parsed.Manifest.Tasks[0].Execution.StreamDecls[0]; d.Records != 22000000 {
		t.Fatalf("decl %+v", d)
	}
	for _, bad := range []string{"stream_records = { other = 5 }\n", "stream_records = { mix = 0 }\n"} {
		if _, err := parseWithListing(streamManifest+bad, webListing()); err == nil || !strings.Contains(err.Error(), "stream_records") {
			t.Fatalf("%s: %v", bad, err)
		}
	}
}

func TestInputWeightsOverTheMixersLimitsAreRefusedWhenApplied(t *testing.T) {
	for _, c := range []struct{ wiki, web, want string }{
		{"258896", "741102", "source 0 has weight 258896: a weight is from 1 to 65536"},
		{"40000", "30000", "the weights add up to 70000: at most 65536"},
		{"60000", "1", ""},
	} {
		src := `sources = [ { raw = "wiki", weight = ` + c.wiki + `, format = "text.bz2" }, { raw = "web", weight = ` + c.web + `, format = "jsonl", field = "text" } ]`
		manifest := strings.Replace(streamManifest, `sources = [ { raw = "wiki", weight = 3, format = "text.bz2" }, { raw = "web", format = "jsonl", field = "text" } ]`, src, 1)
		_, err := parseWithListing(manifest, webListing())
		if c.want == "" {
			if err != nil {
				t.Fatalf("%s, %s: %v", c.wiki, c.web, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), `stream "mix" (weight_by = "input")`) || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s, %s: %v", c.wiki, c.web, err)
		}
	}
}

func TestAStreamStartsAtTheCheckpointAnInputReads(t *testing.T) {
	other := "[[tasks]]\nname = \"trunk\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"x\"]\ncwd = \"/w\"\n"
	trunk := "[[tasks.execution.inputs]]\nname = \"TRUNK\"\ntask = \"trunk\"\ncheckpoint = \"latest\"\n" + other
	parsed, err := parseWithListing(streamManifest+"stream_starts = { mix = \"TRUNK\" }\n"+trunk, webListing())
	if err != nil {
		t.Fatal(err)
	}
	if got := parsed.Manifest.Tasks[0].Execution.StreamStarts; len(got) != 1 || got["mix"] != "TRUNK" {
		t.Fatalf("stream_starts %v", got)
	}
	plain, err := parseWithListing(streamManifest+trunk, webListing())
	if err != nil {
		t.Fatal(err)
	}
	if parsed.TaskDigests["train"] == plain.TaskDigests["train"] {
		t.Fatal("where a stream starts is not part of the task's declaration")
	}
	for _, bad := range []struct{ body, want string }{
		{"stream_starts = { other = \"TRUNK\" }\n" + trunk, "does not read"},
		{"stream_starts = { mix = \"NONE\" }\n" + trunk, "is no input of the task"},
		{"stream_starts = { mix = \"DATA\" }\n[[tasks.execution.inputs]]\nname = \"DATA\"\ndata = \"corpus\"\n" + other, "is no input of the task"},
	} {
		if _, err := parseWithListing(streamManifest+bad.body, webListing()); err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Errorf("%q: %v", bad.body, err)
		}
	}
}

func TestTheSameReadingOfAStreamLeavesOutItsMemoryAndWhereItStarts(t *testing.T) {
	parsed, err := parseWithListing(streamManifest, webListing())
	if err != nil {
		t.Fatal(err)
	}
	d := parsed.Manifest.Tasks[0].Execution.StreamDecls[0]
	other := d
	other.Stream.MemoryBytes, other.Order, other.Records, other.StartCheckpoint = 1, 3, 99, "cmd_x"
	if !SameReading(d, other) {
		t.Fatal("memory, order, records and the start are not how a stream is read")
	}
	reseeded := d
	reseeded.Stream.Shuffle.Seed++
	renamed := d
	renamed.Name = "mix2"
	weighted := d
	weighted.Stream.Sources = append([]StreamSource(nil), d.Stream.Sources...)
	weighted.Stream.Sources[0].Weight++
	for _, changed := range []StreamDecl{reseeded, renamed, weighted} {
		if SameReading(d, changed) {
			t.Errorf("read the same: %+v", changed.Stream)
		}
	}
}
