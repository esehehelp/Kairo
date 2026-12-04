package loader

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zeebo/xxh3"
)

func TestEachLineIsInTheUnitItStartsAfter(t *testing.T) {
	long := strings.Repeat("x", 150)
	for _, body := range []string{
		"",
		"a\nb\nc\n",
		"a\nb\nc",
		"\n\n\nlast",
		"one\r\ntwo\r\n\r\nthree\r\n",
		"short\n" + long + "\nafter\n" + long,
		long + "\n",
		strings.Repeat("ab\n", 40),
	} {
		data := []byte(body)
		f, _ := parseFormat("text", "")
		want, err := wholeLines(data, f)
		if err != nil {
			t.Fatal(err)
		}
		for _, cut := range []int64{1, 2, 3, 7, 16, 64, 1000} {
			var got []string
			for from := int64(0); from < int64(len(data)); from += cut {
				recs, n, err := readLineUnit(bytes.NewReader(data), int64(len(data)), "f", f, from, min(from+cut, int64(len(data))), true)
				if err != nil {
					t.Fatal(err)
				}
				_, counted, err := readLineUnit(bytes.NewReader(data), int64(len(data)), "f", f, from, min(from+cut, int64(len(data))), false)
				if err != nil || counted != n || int64(len(recs)) != n {
					t.Fatalf("%q cut %d at %d: %d records, counted %d (%v)", body, cut, from, len(recs), counted, err)
				}
				for _, r := range recs {
					got = append(got, string(r))
				}
			}
			if !reflect.DeepEqual(got, want) && (len(got) != 0 || len(want) != 0) {
				t.Fatalf("%q cut every %d bytes: %q, read whole %q", body, cut, got, want)
			}
		}
	}
	data := []byte("{\"text\":\"a\"}\n{\"text\":\"b\"}\n")
	f, _ := parseFormat("jsonl", "text")
	recs, _, err := readLineUnit(bytes.NewReader(data), int64(len(data)), "f", f, 0, int64(len(data)), true)
	if err != nil || len(recs) != 2 || string(recs[0]) != "a" || string(recs[1]) != "b" {
		t.Fatalf("jsonl field: %q %v", recs, err)
	}
	bad := []byte("{\"text\":\"a\"}\n{\"other\":1}\n")
	if _, _, err := readLineUnit(bytes.NewReader(bad), int64(len(bad)), "f", f, 0, int64(len(bad)), true); err == nil || !strings.Contains(err.Error(), "at byte 13") {
		t.Fatalf("a line without the field: %v", err)
	}
}

func wholeLines(data []byte, f format) ([]string, error) {
	r, closeFn, err := newRecordReader(bytes.NewReader(data), "f", f)
	if err != nil {
		return nil, err
	}
	defer closeFn()
	var out []string
	for {
		rec, err := r.next()
		if err != nil {
			if err.Error() == "EOF" {
				return out, nil
			}
			return nil, err
		}
		out = append(out, string(rec))
	}
}

func unitData(t *testing.T) (Spec, string) {
	t.Helper()
	dir := t.TempDir()
	write := func(name string, data []byte, chunk int64) File {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := Identify(bytes.NewReader(data), name, chunk)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	var lines, pq, zs []File
	for i := 0; i < 4; i++ {
		var buf bytes.Buffer
		for j := 0; j < 60; j++ {
			fmt.Fprintf(&buf, "{\"text\":\"s%d-%02d\"}\n", i, j)
		}
		lines = append(lines, write(fmt.Sprintf("s-%d.jsonl", i), buf.Bytes(), 64))
	}
	for i := 0; i < 3; i++ {
		var rows []textRow
		for j := 0; j < 40; j++ {
			rows = append(rows, textRow{Text: fmt.Sprintf("p%d-%02d", i, j), N: int64(j)})
		}
		pq = append(pq, write(fmt.Sprintf("p-%d.parquet", i), parquetOf(t, rows, 7), 256))
	}
	for i := 0; i < 2; i++ {
		var buf bytes.Buffer
		for j := 0; j < 10; j++ {
			fmt.Fprintf(&buf, "z%d-%d\n", i, j)
		}
		zs = append(zs, write(fmt.Sprintf("z-%d.txt.zst", i), zstdOf(t, buf.Bytes()), 64))
	}
	return Spec{
		Sources: []SourceSpec{
			{Name: "s", Weight: 4, Format: "jsonl", Field: "text", Files: lines},
			{Name: "p", Weight: 3, Format: "parquet", Field: "text", Files: pq},
			{Name: "z", Weight: 1, Format: "text", Files: zs},
		},
		Seed: 5, Block: 1, Epochs: 2, Order: UnitOrder,
	}, dir
}

func smallParquetUnits(t *testing.T) {
	was := parquetUnitBytes
	parquetUnitBytes = 200
	t.Cleanup(func() { parquetUnitBytes = was })
}

func textsOf(rank []string) []string {
	out := make([]string, len(rank))
	for i, it := range rank {
		out[i] = itemText(it)
	}
	return out
}

func TestAUnitOrderReadsEachSourceOnceAnEpochFromAllOverIt(t *testing.T) {
	smallParquetUnits(t)
	spec, dir := unitData(t)
	for _, weightBy := range []string{"", WeightByOutput} {
		s := spec
		s.WeightBy = weightBy
		got := collectKeeping(t, s, dir, 1, nil, t.TempDir())[0]
		bySource := map[byte][]string{}
		for _, rec := range textsOf(got) {
			bySource[rec[0]] = append(bySource[rec[0]], rec)
		}
		for src, size := range map[byte]int{'s': 240, 'p': 120, 'z': 20} {
			recs := bySource[src]
			if len(recs) < size {
				t.Fatalf("weight_by %q: %d records of %c, fewer than its %d", weightBy, len(recs), src, size)
			}
			for e := 0; e*size < len(recs); e++ {
				epoch := recs[e*size : min((e+1)*size, len(recs))]
				seen := map[string]bool{}
				for _, r := range epoch {
					if seen[r] {
						t.Fatalf("weight_by %q: %s twice in epoch %d of %c", weightBy, r, e, src)
					}
					seen[r] = true
				}
				if len(epoch) == size && reflect.DeepEqual(epoch, recs[:size]) && e > 0 {
					t.Fatalf("weight_by %q: epoch %d of %c in the order of epoch 0", weightBy, e, src)
				}
			}
		}
		if len(bySource['s']) != 480 {
			t.Fatalf("weight_by %q: %d records of s in its 2 epochs", weightBy, len(bySource['s']))
		}
		for _, src := range []byte{'s', 'p'} {
			head := bySource[src][:len(bySource[src])/10]
			files := map[string]bool{}
			for _, r := range head {
				files[r[:2]] = true
			}
			if len(files) < 3 {
				t.Fatalf("weight_by %q: the first tenth of %c is from %d of its files: %q", weightBy, src, len(files), head)
			}
		}
	}
}

func TestAUnitOrderIsTheSameFromAnyPosition(t *testing.T) {
	smallParquetUnits(t)
	spec, dir := unitData(t)
	known := spec
	known.Sources = append([]SourceSpec(nil), spec.Sources...)
	known.Sources[2].Records = map[string]int64{}
	for _, f := range known.Sources[2].Files {
		key, _ := RecordsKey(f.SHA256, "text", "", f.Name)
		known.Sources[2].Records[key] = 10
	}
	for _, weightBy := range []string{"", WeightByOutput} {
		s := spec
		s.WeightBy = weightBy
		state := t.TempDir()
		full := collectKeeping(t, s, dir, 2, nil, state)
		if again := collectKeeping(t, s, dir, 2, nil, t.TempDir()); !reflect.DeepEqual(full, again) {
			t.Fatalf("weight_by %q: two runs gave two orders", weightBy)
		}
		for _, at := range [][2]int64{{0, 1}, {7, 3}, {61, 130}, {200, 199}, {239, 240}} {
			positions := []Position{{Rank: 0, Record: at[0]}, {Rank: 1, Record: at[1]}}
			for _, sp := range []Spec{s, known} {
				sp.WeightBy = weightBy
				got := collectKeeping(t, sp, dir, 2, positions, state)
				for r := range got {
					if !reflect.DeepEqual(got[r], full[r][at[r]:]) {
						t.Fatalf("weight_by %q: rank %d from record %d: %v\nfrom the start: %v", weightBy, r, at[r], got[r], full[r][at[r]:])
					}
				}
			}
		}
	}
}

func TestAFileOrderStaysAsItWas(t *testing.T) {
	spec, dir := unitData(t)
	spec.Order = FileOrder
	got := textsOf(collect(t, spec, dir, 1, nil)[0])
	var s []string
	for _, r := range got {
		if r[0] == 's' {
			s = append(s, r)
		}
	}
	for i := 0; i < 60; i++ {
		if s[i] != fmt.Sprintf("s0-%02d", i) {
			t.Fatalf("files in turn: record %d of s is %s", i, s[i])
		}
	}
	bad := spec
	bad.Order = LatestOrder + 1
	if err := bad.check(); err == nil {
		t.Fatal("an order past the latest was taken")
	}
}

func TestAUnitOrderCutsWholeParquetRowsToo(t *testing.T) {
	smallParquetUnits(t)
	spec, dir := unitData(t)
	spec.Sources = []SourceSpec{spec.Sources[1]}
	spec.Sources[0].Field = ""
	spec.Epochs = 2
	full := collect(t, spec, dir, 2, nil)
	seen := map[string]int{}
	for _, rank := range full {
		for _, r := range textsOf(rank) {
			seen[r]++
		}
	}
	if len(seen) != 120 {
		t.Fatalf("%d distinct rows, not 120", len(seen))
	}
	for r, n := range seen {
		if n != 2 || !strings.HasPrefix(r, `{"n":`) {
			t.Fatalf("%s given %d times in 2 epochs", r, n)
		}
	}
	positions := []Position{{Rank: 0, Record: 33}, {Rank: 1, Record: 90}}
	got := collect(t, spec, dir, 2, positions)
	for r := range got {
		if !reflect.DeepEqual(got[r], full[r][positions[r].Record:]) {
			t.Fatalf("rank %d from record %d: %v\nfrom the start: %v", r, positions[r].Record, got[r], full[r][positions[r].Record:])
		}
	}
}

func TestAUnitOrderIdentifiesALineFileItHasNoIdentityOf(t *testing.T) {
	dir := t.TempDir()
	var files []File
	for i := 0; i < 2; i++ {
		var buf bytes.Buffer
		for j := 0; j < 5; j++ {
			fmt.Fprintf(&buf, "u%d-%d\n", i, j)
		}
		name := fmt.Sprintf("u-%d.txt", i)
		if err := os.WriteFile(filepath.Join(dir, name), buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		files = append(files, File{Name: name})
	}
	spec := Spec{Sources: []SourceSpec{{Name: "u", Weight: 1, Format: "text", Files: files}}, Seed: 1, Epochs: 2, Order: UnitOrder}
	seen := map[string]int{}
	for _, r := range textsOf(collect(t, spec, dir, 1, nil)[0]) {
		seen[r]++
	}
	if len(seen) != 10 {
		t.Fatalf("%d distinct records, not 10: %v", len(seen), seen)
	}
	for r, n := range seen {
		if n != 2 {
			t.Fatalf("%s given %d times in 2 epochs", r, n)
		}
	}
}

func TestAUnitsFileGivesAnyRangeOfItsRecords(t *testing.T) {
	was := unitsFrameBytes
	unitsFrameBytes = 50
	t.Cleanup(func() { unitsFrameBytes = was })
	var want []string
	var buf bytes.Buffer
	for i := 0; i < 300; i++ {
		rec := fmt.Sprintf("r%d-%s", i, strings.Repeat("x", i%13))
		want = append(want, rec)
		buf.WriteString(rec + "\n")
	}
	f, _ := parseFormat("text", "")
	records, closeFn, _ := newRecordReader(bytes.NewReader(buf.Bytes()), "x.txt", f)
	defer closeFn()
	path := filepath.Join(t.TempDir(), "x.units")
	n, err := writeUnitsAtomic(records, path)
	if err != nil || n != 300 {
		t.Fatalf("wrote %d: %v", n, err)
	}
	u, err := openUnitsFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	if len(u.offsets) < 10 {
		t.Fatalf("%d frames, want many", len(u.offsets))
	}
	for _, r := range [][2]int64{{0, 0}, {0, 300}, {0, 1}, {299, 300}, {17, 18}, {40, 211}, {150, 151}} {
		got, err := u.read(r[0], r[1])
		if err != nil {
			t.Fatal(err)
		}
		var texts []string
		for _, g := range got {
			texts = append(texts, string(g))
		}
		if !reflect.DeepEqual(texts, want[r[0]:r[1]]) && (len(texts) != 0 || r[0] != r[1]) {
			t.Fatalf("records %v: %q", r, texts)
		}
	}
	if _, err := u.read(10, 301); err == nil {
		t.Fatal("records past the end given")
	}
	body, _ := os.ReadFile(path)
	if _, err := readUnitsIndex(bytes.NewReader(body[:len(body)-1]), int64(len(body)-1)); err == nil {
		t.Fatal("a cut units file taken")
	}
}

func TestEveryFormatIsReadInARandomOrderOfItsUnits(t *testing.T) {
	smallParquetUnits(t)
	dir := t.TempDir()
	write := func(name string, data []byte) File {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := Identify(bytes.NewReader(data), name, 64)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	texts := func(prefix string, n int) []string {
		var out []string
		for j := 0; j < n; j++ {
			out = append(out, fmt.Sprintf("%s-%03d", prefix, j))
		}
		return out
	}
	type made struct {
		format, field string
		file          func(i int, recs []string) (string, []byte)
	}
	cases := []made{
		{"text", "", func(i int, recs []string) (string, []byte) {
			var b bytes.Buffer
			gz := gzip.NewWriter(&b)
			gz.Write([]byte(strings.Join(recs, "\n") + "\n"))
			gz.Close()
			return fmt.Sprintf("g-%d.txt.gz", i), b.Bytes()
		}},
		{"csv", "text", func(i int, recs []string) (string, []byte) {
			var b bytes.Buffer
			b.WriteString("n,text\n")
			for j, r := range recs {
				fmt.Fprintf(&b, "%d,\"%s\"\n", j, r)
			}
			return fmt.Sprintf("c-%d.csv", i), b.Bytes()
		}},
		{"lenbin", "", func(i int, recs []string) (string, []byte) {
			var b bytes.Buffer
			for _, r := range recs {
				var size [4]byte
				binary.LittleEndian.PutUint32(size[:], uint32(len(r)))
				b.Write(size[:])
				b.WriteString(r)
			}
			return fmt.Sprintf("l-%d.bin", i), b.Bytes()
		}},
		{"webdataset", "txt", func(i int, recs []string) (string, []byte) {
			var b bytes.Buffer
			tw := tar.NewWriter(&b)
			for j, r := range recs {
				tw.WriteHeader(&tar.Header{Name: fmt.Sprintf("s/%04d.txt", j), Mode: 0o644, Size: int64(len(r)), Typeflag: tar.TypeReg})
				tw.Write([]byte(r))
			}
			tw.Close()
			return fmt.Sprintf("w-%d.tar", i), b.Bytes()
		}},
		{"arrow", "text", func(i int, recs []string) (string, []byte) {
			var rows []textRow
			for j, r := range recs {
				rows = append(rows, textRow{Text: r, N: int64(j)})
			}
			return fmt.Sprintf("a-%d.arrow", i), arrowOf(t, rows, i%2 == 0)
		}},
		{"jsonl.zst", "text", func(i int, recs []string) (string, []byte) {
			var b bytes.Buffer
			for _, r := range recs {
				fmt.Fprintf(&b, "{\"text\":%q}\n", r)
			}
			return fmt.Sprintf("j-%d.jsonl.zst", i), zstdOf(t, b.Bytes())
		}},
	}
	for _, c := range cases {
		var files []File
		all := map[string]bool{}
		for i := 0; i < 3; i++ {
			recs := texts(fmt.Sprintf("%s%d", c.format, i), 40+i*25)
			for _, r := range recs {
				all[r] = true
			}
			name, data := c.file(i, recs)
			files = append(files, write(name, data))
		}
		spec := Spec{Sources: []SourceSpec{{Name: "x", Weight: 1, Format: c.format, Field: c.field, Files: files}}, Seed: 11, Epochs: 2, Order: UnitOrder}
		full := collect(t, spec, dir, 2, nil)
		seen := map[string]int{}
		var order []string
		for r := range full {
			for _, rec := range textsOf(full[r]) {
				seen[rec]++
				if r == 0 {
					order = append(order, rec)
				}
			}
		}
		if len(seen) != len(all) {
			t.Fatalf("%s: %d distinct records, not %d", c.format, len(seen), len(all))
		}
		for rec, n := range seen {
			if !all[rec] || n != 2 {
				t.Fatalf("%s: %s given %d times in 2 epochs", c.format, rec, n)
			}
		}
		inOrder := true
		for i := 1; i < 20; i++ {
			inOrder = inOrder && order[i] > order[i-1]
		}
		if inOrder {
			t.Fatalf("%s: the first records in the files' order: %q", c.format, order[:20])
		}
		positions := []Position{{Rank: 0, Record: 37}, {Rank: 1, Record: 101}}
		got := collect(t, spec, dir, 2, positions)
		for r := range got {
			if !reflect.DeepEqual(got[r], full[r][positions[r].Record:]) {
				t.Fatalf("%s: rank %d from record %d differs from the start", c.format, r, positions[r].Record)
			}
		}
	}
}

func TestCountedUnitsAreKeptWithTheRun(t *testing.T) {
	spec, dir := unitData(t)
	spec.Sources = spec.Sources[:1]
	state := t.TempDir()
	full := collectKeeping(t, spec, dir, 1, nil, state)
	body, err := os.ReadFile(filepath.Join(state, unitCountsFile))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Count(string(body), "\n")
	if lines != 64 {
		t.Fatalf("%d units counted and kept, want the 64 of the source", lines)
	}
	ps := &unitPlans{countsAt: filepath.Join(state, unitCountsFile)}
	f := spec.Sources[0].Files[2]
	key, _ := RecordsKey(f.SHA256, "jsonl", "text", f.Name)
	if n, ok := ps.countOf(key + "|64-128"); !ok || n < 1 {
		t.Fatalf("a kept count: %d %v", n, ok)
	}
	got := collectKeeping(t, spec, dir, 1, []Position{{Rank: 0, Record: 300}}, state)
	if !reflect.DeepEqual(got[0], full[0][300:]) {
		t.Fatal("from record 300 with the counts kept: not the same")
	}
	if again, _ := os.ReadFile(filepath.Join(state, unitCountsFile)); !bytes.Equal(again, body) {
		t.Fatal("counts kept again")
	}
}

func quiesce(t *testing.T, l *Loader) {
	t.Helper()
	l.Stop()
	l.mu.Lock()
	gen := l.gen
	l.mu.Unlock()
	var done []chan struct{}
	if gen != nil {
		done = append(done, gen.done...)
	}
	l.plans.mu.Lock()
	for _, b := range l.plans.builds {
		done = append(done, b.done)
	}
	l.plans.mu.Unlock()
	deadline := time.After(time.Minute)
	for _, d := range done {
		select {
		case <-d:
		case <-deadline:
			t.Error("the loader still works a minute after it was stopped")
			return
		}
	}
}

func takeAll(t *testing.T, l *Loader, world int) int {
	t.Helper()
	t.Cleanup(func() { quiesce(t, l) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go (&Server{Loader: l, World: world}).Serve(ctx, ln)
	var wg sync.WaitGroup
	var mu sync.Mutex
	taken := 0
	for r := 0; r < world; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			c, err := Dial(ctx, "tcp", ln.Addr().String(), r, world, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			for {
				if _, err := c.Next(); err != nil {
					if err != io.EOF {
						t.Error(err)
					}
					return
				}
				mu.Lock()
				taken++
				mu.Unlock()
			}
		}(r)
	}
	wg.Wait()
	return taken
}

func TestALoaderTellsHowEachSourceIsRead(t *testing.T) {
	spec, dir := unitData(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	spec.Sources = spec.Sources[:1]
	spec.Stages = []Stage{{Argv: []string{exe}, Env: []string{"KAIRO_LOADER_TEST_STAGE=1"}, Workers: 2}}
	spec.Planned = 960
	state := t.TempDir()
	l := &Loader{Spec: spec, Fetch: &Fetcher{Origin: DirOrigin{dir}}, OrderState: state, UnitsDir: t.TempDir()}
	if taken := takeAll(t, l, 2); taken != 480 {
		t.Fatalf("%d outputs taken, want 480", taken)
	}
	st := l.Status().Sources
	if len(st) != 1 {
		t.Fatalf("sources %+v", st)
	}
	s := st[0]
	if s.Source != "s" || s.Read != 480 || s.Epoch != 1 || s.EpochRecords != 240 || s.Given != 480 || s.Outputs != 480 || s.Distinct != 216 {
		t.Fatalf("source %+v", s)
	}
	if s.EpochsRead() != 2 || s.Yield() != 1 || math.Abs(s.TimesGiven()-480.0/216) > 1e-9 || math.Abs(s.PlannedEpochs-4) > 1e-9 {
		t.Fatalf("%v epochs read, yield %v, each output %v times, %v epochs planned", s.EpochsRead(), s.Yield(), s.TimesGiven(), s.PlannedEpochs)
	}
	l.keepDistinct()
	again := &Loader{Spec: spec, Fetch: &Fetcher{Origin: DirOrigin{dir}}, OrderState: state}
	if err := again.Start(context.Background(), 1, nil); err != nil {
		t.Fatal(err)
	}
	quiesce(t, again)
	if got := again.Status().Sources[0].Distinct; got != 216 {
		t.Fatalf("distinct outputs kept with the run: %d", got)
	}
}

func TestDistinctOutputsAreEstimatedPastTheirSketch(t *testing.T) {
	m := newKMV(distinctK)
	for i := 0; i < 200000; i++ {
		h := xxh3.Hash([]byte(fmt.Sprintf("record %d", i%50000)))
		m.add(h)
	}
	if got := m.estimate(); got < 45000 || got > 55000 {
		t.Fatalf("50000 distinct estimated as %d", got)
	}
}
