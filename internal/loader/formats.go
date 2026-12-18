package loader

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/bzip2"
	"compress/gzip"
	"encoding/binary"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"sort"
	"strings"

	"github.com/klauspost/compress/zstd"
)

const (
	FramingText       = "text"
	FramingJSONL      = "jsonl"
	FramingLenBin     = "lenbin"
	FramingFile       = "file"
	FramingCSV        = "csv"
	FramingTSV        = "tsv"
	FramingParquet    = "parquet"
	FramingArrow      = "arrow"
	FramingWebDataset = "webdataset"
)

var Framings = []string{FramingText, FramingJSONL, FramingLenBin, FramingFile, FramingCSV, FramingTSV, FramingParquet, FramingArrow, FramingWebDataset}

func RandomAccess(format string) bool {
	framing, _, _ := strings.Cut(format, ".")
	return framing == FramingParquet || framing == FramingArrow
}

var fieldFramings = map[string]bool{FramingJSONL: true, FramingCSV: true, FramingTSV: true, FramingParquet: true, FramingArrow: true, FramingWebDataset: true}

const maxRecordBytes = 256 << 20

type format struct {
	framing     string
	compression string
	field       string
}

func parseFormat(s, field string) (format, error) {
	f := format{field: field}
	name, compression, _ := strings.Cut(s, ".")
	known := false
	for _, framing := range Framings {
		known = known || name == framing
	}
	if !known {
		return f, fmt.Errorf("format %q: the framing is one of %s", s, strings.Join(Framings, ", "))
	}
	f.framing = name
	switch compression {
	case "", "zst", "gz", "bz2":
		f.compression = compression
	default:
		return f, fmt.Errorf("format %q: compression is zst, gz or bz2", s)
	}
	if compression != "" && RandomAccess(name) {
		return f, fmt.Errorf("format %q: %s files compress inside and are read at random: no compression around them", s, name)
	}
	if field != "" && !fieldFramings[f.framing] {
		return f, fmt.Errorf("format %q: a field is of jsonl, csv, tsv, parquet, arrow or webdataset only", s)
	}
	return f, nil
}

func CountKey(format, field, fileName string) (string, error) {
	f, err := parseFormat(format, field)
	if err != nil {
		return "", err
	}
	return f.framing + "|" + f.compressionOf(fileName) + "|" + field, nil
}

func CountRecords(r io.Reader, name, format, field string) (int64, error) {
	f, err := parseFormat(format, field)
	if err != nil {
		return 0, err
	}
	records, closeFn, err := newRecordReader(r, name, f)
	if err != nil {
		return 0, err
	}
	defer closeFn()
	var n int64
	for {
		if _, err := records.next(); err == io.EOF {
			return n, nil
		} else if err != nil {
			return n, err
		}
		n++
	}
}

func RecordsKey(sha256, format, field, fileName string) (string, error) {
	key, err := CountKey(format, field, fileName)
	if err != nil {
		return "", err
	}
	return sha256 + "|" + key, nil
}

func (f format) compressionOf(name string) string {
	if RandomAccess(f.framing) {
		return ""
	}
	if f.compression != "" {
		return f.compression
	}
	for _, c := range []string{"zst", "gz", "bz2"} {
		if strings.HasSuffix(name, "."+c) {
			return c
		}
	}
	return ""
}

func decompress(r io.Reader, compression string) (io.Reader, func(), error) {
	switch compression {
	case "zst":
		d, err := zstd.NewReader(r, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return nil, nil, err
		}
		return d, d.Close, nil
	case "gz":
		g, err := gzip.NewReader(r)
		if err != nil {
			return nil, nil, err
		}
		return g, func() { g.Close() }, nil
	case "bz2":
		return bzip2.NewReader(r), func() {}, nil
	}
	return r, func() {}, nil
}

type recordReader interface {
	next() ([]byte, error)
}

func newRecordReader(r io.Reader, name string, f format) (recordReader, func(), error) {
	plain, closeFn, err := decompress(r, f.compressionOf(name))
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", name, err)
	}
	b := bufio.NewReaderSize(plain, 1<<20)
	switch f.framing {
	case FramingText:
		return &lineReader{r: b, name: name}, closeFn, nil
	case FramingJSONL:
		return &jsonlReader{lines: lineReader{r: b, name: name}, field: f.field}, closeFn, nil
	case FramingLenBin:
		return &lenBinReader{r: b, name: name}, closeFn, nil
	case FramingCSV, FramingTSV:
		return newCSVReader(b, name, f), closeFn, nil
	case FramingWebDataset:
		return &webDatasetReader{t: tar.NewReader(b), name: name, field: f.field, limit: maxRecordBytes}, closeFn, nil
	case FramingParquet, FramingArrow:
		closeFn()
		return nil, nil, fmt.Errorf("%s: a %s file is read at random", name, f.framing)
	}
	return &wholeReader{r: b, name: name}, closeFn, nil
}

func newRecordReaderAt(r io.ReaderAt, size int64, name string, f format) (recordReader, func(), error) {
	switch f.framing {
	case FramingParquet:
		p, err := newParquetReader(r, size, name, f.field)
		if err != nil {
			return nil, nil, err
		}
		return p, p.close, nil
	case FramingArrow:
		a, err := newArrowBatches(r, size, name)
		if err != nil {
			return nil, nil, err
		}
		return &rowsReader{name: name, field: f.field, batches: a}, a.close, nil
	}
	return nil, nil, fmt.Errorf("%s: a %s file is read as a stream", name, f.framing)
}

func CountRecordsAt(r io.ReaderAt, size int64, name, format, field string) (int64, error) {
	f, err := parseFormat(format, field)
	if err != nil {
		return 0, err
	}
	if !RandomAccess(f.framing) {
		return CountRecords(io.NewSectionReader(r, 0, size), name, format, field)
	}
	if f.framing == FramingParquet && field == "" {
		return parquetRows(r, size)
	}
	records, closeFn, err := newRecordReaderAt(r, size, name, f)
	if err != nil {
		return 0, err
	}
	defer closeFn()
	var n int64
	for {
		if _, err := records.next(); err == io.EOF {
			return n, nil
		} else if err != nil {
			return n, err
		}
		n++
	}
}

type csvReader struct {
	r      *csv.Reader
	bound  *boundedReader
	limit  int64
	name   string
	field  string
	header []string
	column int
	row    int64
}

type boundedReader struct {
	r          io.Reader
	read, upTo int64
}

var errRecordTooLong = errors.New("a record runs longer than a record may be")

const csvReadAhead = 1 << 16

func (b *boundedReader) Read(p []byte) (int, error) {
	room := b.upTo - b.read
	if room <= 0 {
		return 0, errRecordTooLong
	}
	if int64(len(p)) > room {
		p = p[:room]
	}
	n, err := b.r.Read(p)
	b.read += int64(n)
	return n, err
}

func newCSVReader(r io.Reader, name string, f format) *csvReader {
	bound := &boundedReader{r: r}
	c := csv.NewReader(bound)
	if f.framing == FramingTSV {
		c.Comma, c.LazyQuotes = '\t', true
	}
	c.ReuseRecord = true
	return &csvReader{r: c, bound: bound, limit: maxRecordBytes, name: name, field: f.field, column: -1}
}

func (c *csvReader) read() ([]string, error) {
	c.bound.upTo = c.r.InputOffset() + c.limit + csvReadAhead
	return c.r.Read()
}

func (c *csvReader) next() ([]byte, error) {
	if c.header == nil {
		header, err := c.read()
		if err == io.EOF {
			return nil, io.EOF
		}
		if err != nil {
			return nil, fmt.Errorf("%s header: %w", c.name, err)
		}
		c.header = append([]string(nil), header...)
		if c.field != "" {
			for i, name := range c.header {
				if name == c.field {
					c.column = i
				}
			}
			if c.column < 0 {
				return nil, fmt.Errorf("%s: no column %q in its header", c.name, c.field)
			}
		}
	}
	row, err := c.read()
	if err != nil {
		if err != io.EOF {
			err = fmt.Errorf("%s row %d: %w", c.name, c.row+1, err)
		}
		return nil, err
	}
	c.row++
	if c.column >= 0 {
		if int64(len(row[c.column])) > c.limit {
			return nil, fmt.Errorf("%s row %d: column %q has more than %d bytes", c.name, c.row, c.field, c.limit)
		}
		return []byte(row[c.column]), nil
	}
	var b bytes.Buffer
	b.WriteByte('{')
	for i, name := range c.header {
		if i > 0 {
			b.WriteByte(',')
		}
		key, _ := json.Marshal(name)
		value, _ := json.Marshal(row[i])
		b.Write(key)
		b.WriteByte(':')
		b.Write(value)
	}
	b.WriteByte('}')
	if int64(b.Len()) > c.limit {
		return nil, fmt.Errorf("%s row %d: more than %d bytes", c.name, c.row, c.limit)
	}
	return b.Bytes(), nil
}

type webDatasetReader struct {
	t       *tar.Reader
	name    string
	field   string
	limit   int64
	pending *sampleMember
	samples int64
	ended   bool
}

type sampleMember struct {
	key, ext string
	data     []byte
}

func sampleKey(p string) (string, string) {
	dir, base := path.Split(p)
	stem, ext, _ := strings.Cut(base, ".")
	return dir + stem, ext
}

func (w *webDatasetReader) member() (*sampleMember, error) {
	for {
		h, err := w.t.Next()
		if err != nil {
			return nil, err
		}
		if h.Typeflag != tar.TypeReg {
			continue
		}
		key, ext := sampleKey(h.Name)
		if w.field != "" && ext != w.field {
			return &sampleMember{key: key, ext: ext}, nil
		}
		if h.Size > w.limit {
			return nil, fmt.Errorf("%s: member %s: more than %d bytes", w.name, h.Name, w.limit)
		}
		data, err := io.ReadAll(w.t)
		if err != nil {
			return nil, fmt.Errorf("%s: member %s: %w", w.name, h.Name, err)
		}
		return &sampleMember{key: key, ext: ext, data: data}, nil
	}
}

func (w *webDatasetReader) next() ([]byte, error) {
	if w.ended {
		return nil, io.EOF
	}
	first := w.pending
	w.pending = nil
	if first == nil {
		m, err := w.member()
		if err == io.EOF {
			w.ended = true
			return nil, io.EOF
		}
		if err != nil {
			return nil, err
		}
		first = m
	}
	members := []sampleMember{*first}
	size := int64(len(first.data))
	for {
		m, err := w.member()
		if err == io.EOF {
			w.ended = true
			break
		}
		if err != nil {
			return nil, err
		}
		if m.key != first.key {
			w.pending = m
			break
		}
		if size += int64(len(m.data)); size > w.limit {
			return nil, fmt.Errorf("%s sample %s: more than %d bytes", w.name, first.key, w.limit)
		}
		members = append(members, *m)
	}
	w.samples++
	if w.field != "" {
		for _, m := range members {
			if m.ext == w.field {
				return m.data, nil
			}
		}
		return nil, fmt.Errorf("%s sample %s: no member .%s", w.name, first.key, w.field)
	}
	parts := map[string][]byte{"__key__": []byte(first.key)}
	for _, m := range members {
		parts[m.ext] = m.data
	}
	out := EncodeSample(parts)
	if int64(len(out)) > w.limit {
		return nil, fmt.Errorf("%s sample %s: more than %d bytes", w.name, first.key, w.limit)
	}
	return out, nil
}

func EncodeSample(parts map[string][]byte) []byte {
	names := make([]string, 0, len(parts))
	size := 4
	for name, data := range parts {
		names = append(names, name)
		size += 8 + len(name) + len(data)
	}
	sort.Strings(names)
	out := make([]byte, 0, size)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(names)))
	for _, name := range names {
		out = binary.LittleEndian.AppendUint32(out, uint32(len(name)))
		out = append(out, name...)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(parts[name])))
		out = append(out, parts[name]...)
	}
	return out
}

type lineReader struct {
	r    *bufio.Reader
	name string
	line int64
	buf  []byte
}

func (l *lineReader) next() ([]byte, error) {
	l.buf = l.buf[:0]
	for {
		part, err := l.r.ReadSlice('\n')
		l.buf = append(l.buf, part...)
		if len(l.buf) > maxRecordBytes {
			return nil, fmt.Errorf("%s line %d: more than %d bytes", l.name, l.line+1, maxRecordBytes)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err == io.EOF && len(l.buf) > 0 {
			err = nil
		}
		if err != nil {
			return nil, err
		}
		l.line++
		out := bytes.TrimSuffix(l.buf, []byte("\n"))
		out = bytes.TrimSuffix(out, []byte("\r"))
		return append([]byte(nil), out...), nil
	}
}

type jsonlReader struct {
	lines lineReader
	field string
}

func (j *jsonlReader) next() ([]byte, error) {
	line, err := j.lines.next()
	if err != nil || j.field == "" {
		return line, err
	}
	value, err := jsonStringField(line, j.field)
	if err != nil {
		return nil, fmt.Errorf("%s line %d: %w", j.lines.name, j.lines.line, err)
	}
	return value, nil
}

func jsonStringField(line []byte, field string) ([]byte, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(line, &object); err != nil {
		return nil, err
	}
	raw, ok := object[field]
	var value string
	var err error
	if ok {
		if raw = bytes.TrimSpace(raw); len(raw) == 0 || raw[0] != '"' {
			ok = false
		} else {
			err = json.Unmarshal(raw, &value)
		}
	}
	if !ok || err != nil {
		return nil, fmt.Errorf("no string field %q", field)
	}
	return []byte(value), nil
}

type lenBinReader struct {
	r     *bufio.Reader
	name  string
	count int64
}

func (l *lenBinReader) next() ([]byte, error) {
	var size [4]byte
	if _, err := io.ReadFull(l.r, size[:]); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("%s record %d: cut short", l.name, l.count+1)
		}
		return nil, err
	}
	n := binary.LittleEndian.Uint32(size[:])
	if n > maxRecordBytes {
		return nil, fmt.Errorf("%s record %d: %d bytes, more than %d", l.name, l.count+1, n, maxRecordBytes)
	}
	out := make([]byte, n)
	if _, err := io.ReadFull(l.r, out); err != nil {
		return nil, fmt.Errorf("%s record %d: cut short", l.name, l.count+1)
	}
	l.count++
	return out, nil
}

type wholeReader struct {
	r    *bufio.Reader
	name string
	done bool
}

func (w *wholeReader) next() ([]byte, error) {
	if w.done {
		return nil, io.EOF
	}
	w.done = true
	out, err := io.ReadAll(io.LimitReader(w.r, maxRecordBytes+1))
	if err != nil {
		return nil, err
	}
	if len(out) > maxRecordBytes {
		return nil, fmt.Errorf("%s: more than %d bytes", w.name, maxRecordBytes)
	}
	return out, nil
}
