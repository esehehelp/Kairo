package loader

import (
	"archive/tar"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/parquet-go/parquet-go"
)

func records(t *testing.T, data []byte, name, format, field string) []string {
	t.Helper()
	f, err := parseFormat(format, field)
	if err != nil {
		t.Fatal(err)
	}
	var r recordReader
	var closeFn func()
	if RandomAccess(format) {
		r, closeFn, err = newRecordReaderAt(bytes.NewReader(data), int64(len(data)), name, f)
	} else {
		r, closeFn, err = newRecordReader(bytes.NewReader(data), name, f)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer closeFn()
	var out []string
	for {
		rec, err := r.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, string(rec))
	}
	if RandomAccess(format) {
		n, err := CountRecordsAt(bytes.NewReader(data), int64(len(data)), name, format, field)
		if err != nil || n != int64(len(out)) {
			t.Fatalf("%s counted %d (%v), read %d", name, n, err, len(out))
		}
	}
	return out
}

type textRow struct {
	Text string `parquet:"text"`
	N    int64  `parquet:"n"`
}

func parquetOf(t *testing.T, rows []textRow, perGroup int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[textRow](&buf, parquet.MaxRowsPerRowGroup(perGroup))
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func arrowOf(t *testing.T, rows []textRow, file bool) []byte {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{Name: "text", Type: arrow.BinaryTypes.String}, {Name: "n", Type: arrow.PrimitiveTypes.Int64}}, nil)
	var buf bytes.Buffer
	var w interface {
		Write(arrow.RecordBatch) error
		Close() error
	}
	if file {
		fw, err := ipc.NewFileWriter(&buf, ipc.WithSchema(schema))
		if err != nil {
			t.Fatal(err)
		}
		w = fw
	} else {
		w = ipc.NewWriter(&buf, ipc.WithSchema(schema))
	}
	for start := 0; start < len(rows); start += 3 {
		b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		for _, r := range rows[start:min(start+3, len(rows))] {
			b.Field(0).(*array.StringBuilder).Append(r.Text)
			b.Field(1).(*array.Int64Builder).Append(r.N)
		}
		rec := b.NewRecordBatch()
		if err := w.Write(rec); err != nil {
			t.Fatal(err)
		}
		rec.Release()
		b.Release()
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func someRows(n int) []textRow {
	rows := make([]textRow, n)
	for i := range rows {
		rows[i] = textRow{Text: fmt.Sprintf("row %d, \"quoted\"", i), N: int64(i)}
	}
	return rows
}

func TestFormatsGiveTheirRecordsInOrder(t *testing.T) {
	rows := someRows(10)
	texts := make([]string, len(rows))
	objects := make([]string, len(rows))
	for i, r := range rows {
		texts[i] = r.Text
		b, _ := json.Marshal(map[string]any{"n": r.N, "text": r.Text})
		objects[i] = string(b)
	}
	pq := parquetOf(t, rows, 4)
	if got := records(t, pq, "x.parquet", "parquet", "text"); !reflect.DeepEqual(got, texts) {
		t.Fatalf("parquet text: %q", got)
	}
	if got := records(t, pq, "x.parquet", "parquet", ""); !reflect.DeepEqual(got, objects) {
		t.Fatalf("parquet rows: %q\nwant %q", got, objects)
	}
	f, _ := parseFormat("parquet", "n")
	if _, _, err := newRecordReaderAt(bytes.NewReader(pq), int64(len(pq)), "x.parquet", f); err == nil {
		t.Fatal("a number column as a field")
	}
	for _, file := range []bool{false, true} {
		data := arrowOf(t, rows, file)
		if got := records(t, data, "x.arrow", "arrow", "text"); !reflect.DeepEqual(got, texts) {
			t.Fatalf("arrow (file %v) text: %q", file, got)
		}
		got := records(t, data, "x.arrow", "arrow", "")
		for i := range got {
			var a, b map[string]any
			json.Unmarshal([]byte(got[i]), &a)
			json.Unmarshal([]byte(objects[i]), &b)
			if !reflect.DeepEqual(a, b) {
				t.Fatalf("arrow (file %v) row %d: %s, want %s", file, i, got[i], objects[i])
			}
		}
	}
	var csvText, tsvText bytes.Buffer
	csvText.WriteString("n,text\n")
	tsvText.WriteString("n\ttext\n")
	for _, r := range rows {
		fmt.Fprintf(&csvText, "%d,\"%s\"\n", r.N, bytes.ReplaceAll([]byte(r.Text), []byte(`"`), []byte(`""`)))
		fmt.Fprintf(&tsvText, "%d\t%s\n", r.N, r.Text)
	}
	if got := records(t, csvText.Bytes(), "x.csv", "csv", "text"); !reflect.DeepEqual(got, texts) {
		t.Fatalf("csv text: %q", got)
	}
	if got := records(t, tsvText.Bytes(), "x.tsv", "tsv", "text"); !reflect.DeepEqual(got, texts) {
		t.Fatalf("tsv text: %q", got)
	}
	got := records(t, csvText.Bytes(), "x.csv", "csv", "")
	if want := fmt.Sprintf(`{"n":"0","text":%q}`, rows[0].Text); got[0] != want || len(got) != len(rows) {
		t.Fatalf("csv rows: %s, want %s", got[0], want)
	}
	var tarred bytes.Buffer
	tw := tar.NewWriter(&tarred)
	put := func(name, body string) {
		tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body)), Typeflag: tar.TypeReg})
		tw.Write([]byte(body))
	}
	put("shard/000.jpg", "image 0")
	put("shard/000.json", `{"label":0}`)
	put("shard/001.jpg", "image 1")
	put("shard/001.json", `{"label":1}`)
	put("shard/002.seg.png", "mask 2")
	tw.Close()
	wf, _ := parseFormat("webdataset", "json")
	wr, wclose, _ := newRecordReader(bytes.NewReader(tarred.Bytes()), "x.tar", wf)
	var labels []string
	var werr error
	for {
		rec, err := wr.next()
		if err != nil {
			werr = err
			break
		}
		labels = append(labels, string(rec))
	}
	wclose()
	if !reflect.DeepEqual(labels, []string{`{"label":0}`, `{"label":1}`}) || werr == nil || werr == io.EOF {
		t.Fatalf("webdataset json: %q, then %v", labels, werr)
	}
	samples := records(t, tarred.Bytes(), "x.tar", "webdataset", "")
	if len(samples) != 3 {
		t.Fatalf("%d samples", len(samples))
	}
	if got := decodeSample(t, []byte(samples[1])); !reflect.DeepEqual(got, map[string]string{"__key__": "shard/001", "jpg": "image 1", "json": `{"label":1}`}) {
		t.Fatalf("sample 1: %v", got)
	}
	if got := decodeSample(t, []byte(samples[2])); got["seg.png"] != "mask 2" {
		t.Fatalf("sample 2: %v", got)
	}
}

func decodeSample(t *testing.T, b []byte) map[string]string {
	t.Helper()
	out := map[string]string{}
	n := binary.LittleEndian.Uint32(b)
	b = b[4:]
	for i := uint32(0); i < n; i++ {
		l := binary.LittleEndian.Uint32(b)
		name := string(b[4 : 4+l])
		b = b[4+l:]
		l = binary.LittleEndian.Uint32(b)
		out[name] = string(b[4 : 4+l])
		b = b[4+l:]
	}
	if len(b) != 0 {
		t.Fatalf("%d bytes after the sample", len(b))
	}
	return out
}

func TestAParquetSourceIsStreamedAndResumed(t *testing.T) {
	dir := t.TempDir()
	var files []File
	var want []string
	for i := 0; i < 2; i++ {
		rows := someRows(7)
		for j := range rows {
			rows[j].Text = fmt.Sprintf("f%d-%d", i, j)
			want = append(want, rows[j].Text)
		}
		data := parquetOf(t, rows, 3)
		name := fmt.Sprintf("p-%d.parquet", i)
		os.WriteFile(filepath.Join(dir, name), data, 0o644)
		f, err := Identify(bytes.NewReader(data), name, 256)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	spec := Spec{Sources: []SourceSpec{{Name: "p", Weight: 1, Format: "parquet", Field: "text", Files: files}}, Seed: 3, Block: 1, Epochs: 1}
	full := collect(t, spec, dir, 1, nil)[0]
	if len(full) != len(want) {
		t.Fatalf("%d items, want %d", len(full), len(want))
	}
	for i, item := range full {
		if item != fmt.Sprintf("%d.0:%s", i+1, want[i]) {
			t.Fatalf("item %d: %s, want %s", i, item, want[i])
		}
	}
	from := collect(t, spec, dir, 1, []Position{{Record: 9}})[0]
	if !reflect.DeepEqual(from, full[9:]) {
		t.Fatalf("from record 9: %v", from)
	}
}

type countingReader struct {
	r    io.Reader
	read int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.read += int64(n)
	return n, err
}

func TestACSVRowIsNotReadPastTheLongestARecordMayBe(t *testing.T) {
	f, err := parseFormat("csv", "")
	if err != nil {
		t.Fatal(err)
	}
	var text bytes.Buffer
	text.WriteString("n,text\n1,\"")
	text.Write(bytes.Repeat([]byte("x"), 1<<20))
	src := &countingReader{r: &text}
	c := newCSVReader(src, "x.csv", f)
	c.limit = 1 << 10
	if _, err := c.next(); !errors.Is(err, errRecordTooLong) {
		t.Fatalf("a row with an unended quote: %v", err)
	}
	if src.read > c.limit+csvReadAhead+(64<<10) {
		t.Fatalf("%d bytes read for a row past %d", src.read, c.limit)
	}
}

func TestAWebDatasetSampleIsNotHeldPastTheLongestARecordMayBe(t *testing.T) {
	member := func(tw *tar.Writer, name string, size int) {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(size), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(bytes.Repeat([]byte("v"), size)); err != nil {
			t.Fatal(err)
		}
	}
	var picked bytes.Buffer
	tw := tar.NewWriter(&picked)
	member(tw, "s0.json", 10)
	member(tw, "s0.mp4", 4<<10)
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	w := &webDatasetReader{t: tar.NewReader(&picked), name: "x.tar", field: "json", limit: 1 << 10}
	if got, err := w.next(); err != nil || len(got) != 10 {
		t.Fatalf("the json of a sample beside a member longer than a record: %d bytes, %v", len(got), err)
	}

	var whole bytes.Buffer
	tw = tar.NewWriter(&whole)
	for i := range 10 {
		member(tw, fmt.Sprintf("s0.part%d", i), 600)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	total := int64(whole.Len())
	src := &countingReader{r: &whole}
	w = &webDatasetReader{t: tar.NewReader(src), name: "x.tar", limit: 1 << 10}
	if _, err := w.next(); err == nil {
		t.Fatal("a sample of 6000 bytes taken as a record of at most 1024")
	}
	if src.read >= total/2 {
		t.Fatalf("%d bytes read before a sample past its limit was refused", src.read)
	}
}

func TestACSVColumnIsNotTakenPastTheLongestARecordMayBe(t *testing.T) {
	f, err := parseFormat("csv", "x")
	if err != nil {
		t.Fatal(err)
	}
	c := newCSVReader(bytes.NewReader([]byte("x\n123456789\n")), "x.csv", f)
	c.limit = 8
	if got, err := c.next(); err == nil {
		t.Fatalf("a 9-byte column taken as a record of at most 8: %q", got)
	}
}
