package loader

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/klauspost/compress/zstd"
)

const (
	unitsMagic             = "KAIROUN1"
	unitsVersion           = 1
	unitsFrameBytesDefault = 256 << 10
	unitsTrailer           = 8 + 8 + 8 + 4 + 8
	maxUnitsFrames         = 1 << 26
)

var unitsFrameBytes = unitsFrameBytesDefault

func UnitsFileName(sha, format, field, name string) (string, error) {
	key, err := CountKey(format, field, name)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("units|%d|%s", unitsVersion, key)))
	return sha + ".u" + hex.EncodeToString(sum[:8]), nil
}

func ReadAsUnits(format, field, name string) bool {
	f, err := parseFormat(format, field)
	if err != nil {
		return false
	}
	return f.framing != FramingParquet && f.framing != FramingFile && !lineUnits(f, name)
}

var unitsEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
})

var unitsDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
	return zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
})

func writeUnits(records recordReader, out io.Writer) (int64, error) {
	enc, err := unitsEncoder()
	if err != nil {
		return 0, err
	}
	w := bufio.NewWriterSize(out, 1<<20)
	var frame, index []byte
	var at, first, n uint64
	flush := func() error {
		if len(frame) == 0 {
			return nil
		}
		packed := enc.EncodeAll(frame, nil)
		if _, err := w.Write(packed); err != nil {
			return err
		}
		index = binary.LittleEndian.AppendUint64(index, at)
		index = binary.LittleEndian.AppendUint64(index, first)
		at += uint64(len(packed))
		frame = frame[:0]
		return nil
	}
	for {
		rec, err := records.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, err
		}
		if len(frame) == 0 {
			first = n
		}
		frame = binary.LittleEndian.AppendUint32(frame, uint32(len(rec)))
		frame = append(frame, rec...)
		n++
		if len(frame) >= unitsFrameBytes {
			if err := flush(); err != nil {
				return 0, err
			}
		}
	}
	if err := flush(); err != nil {
		return 0, err
	}
	trailer := binary.LittleEndian.AppendUint64(nil, at)
	trailer = binary.LittleEndian.AppendUint64(trailer, uint64(len(index)/16))
	trailer = binary.LittleEndian.AppendUint64(trailer, n)
	trailer = binary.LittleEndian.AppendUint32(trailer, unitsVersion)
	trailer = append(trailer, unitsMagic...)
	if _, err := w.Write(index); err != nil {
		return 0, err
	}
	if _, err := w.Write(trailer); err != nil {
		return 0, err
	}
	return int64(n), w.Flush()
}

func BuildUnitsFile(src, name, format, field, dst string) (int64, error) {
	f, err := parseFormat(format, field)
	if err != nil {
		return 0, err
	}
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	var records recordReader
	var closeFn func()
	if RandomAccess(f.framing) {
		info, err := in.Stat()
		if err != nil {
			return 0, err
		}
		records, closeFn, err = newRecordReaderAt(in, info.Size(), name, f)
		if err != nil {
			return 0, err
		}
	} else if records, closeFn, err = newRecordReader(in, name, f); err != nil {
		return 0, err
	}
	defer closeFn()
	return writeUnitsAtomic(records, dst)
}

func writeUnitsAtomic(records recordReader, dst string) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return 0, err
	}
	tmp := dst + ".partial"
	out, err := os.Create(tmp)
	if err != nil {
		return 0, err
	}
	n, err := writeUnits(records, out)
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, dst)
	}
	if err != nil {
		os.Remove(tmp)
		return 0, err
	}
	return n, nil
}

type unitsFile struct {
	r       io.ReaderAt
	closer  io.Closer
	offsets []uint64
	firsts  []uint64
	indexAt uint64
	records int64
}

func openUnitsFile(path string) (*unitsFile, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	u, err := readUnitsIndex(f, info.Size())
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	u.closer = f
	return u, nil
}

func readUnitsIndex(r io.ReaderAt, size int64) (*unitsFile, error) {
	if size < unitsTrailer {
		return nil, errors.New("not a units file: too short")
	}
	t := make([]byte, unitsTrailer)
	if _, err := r.ReadAt(t, size-unitsTrailer); err != nil {
		return nil, err
	}
	indexAt, frames, records := binary.LittleEndian.Uint64(t), binary.LittleEndian.Uint64(t[8:]), binary.LittleEndian.Uint64(t[16:])
	if string(t[28:]) != unitsMagic || binary.LittleEndian.Uint32(t[24:]) != unitsVersion || frames > maxUnitsFrames || indexAt+frames*16+unitsTrailer != uint64(size) {
		return nil, errors.New("not a units file of this kairo")
	}
	index := make([]byte, frames*16)
	if _, err := r.ReadAt(index, int64(indexAt)); err != nil {
		return nil, err
	}
	u := &unitsFile{r: r, indexAt: indexAt, records: int64(records), offsets: make([]uint64, frames), firsts: make([]uint64, frames)}
	for i := range u.offsets {
		u.offsets[i], u.firsts[i] = binary.LittleEndian.Uint64(index[16*i:]), binary.LittleEndian.Uint64(index[16*i+8:])
		if i > 0 && (u.offsets[i] <= u.offsets[i-1] || u.firsts[i] <= u.firsts[i-1]) || u.offsets[i] >= indexAt || u.firsts[i] >= records {
			return nil, errors.New("a units file whose index is out of order")
		}
	}
	return u, nil
}

func (u *unitsFile) Close() error {
	if u.closer != nil {
		return u.closer.Close()
	}
	return nil
}

func (u *unitsFile) read(from, to int64) ([][]byte, error) {
	if from < 0 || to > u.records || from > to {
		return nil, fmt.Errorf("records %d to %d of a units file of %d", from, to, u.records)
	}
	dec, err := unitsDecoder()
	if err != nil {
		return nil, err
	}
	out := make([][]byte, 0, to-from)
	i := sort.Search(len(u.firsts), func(i int) bool { return int64(u.firsts[i]) > from }) - 1
	for ; i >= 0 && i < len(u.firsts) && int64(u.firsts[i]) < to; i++ {
		end, last := u.indexAt, uint64(u.records)
		if i+1 < len(u.offsets) {
			end, last = u.offsets[i+1], u.firsts[i+1]
		}
		packed := make([]byte, end-u.offsets[i])
		if _, err := u.r.ReadAt(packed, int64(u.offsets[i])); err != nil {
			return nil, err
		}
		plain, err := dec.DecodeAll(packed, nil)
		if err != nil {
			return nil, fmt.Errorf("frame %d of a units file: %w", i, err)
		}
		k := int64(u.firsts[i])
		for len(plain) > 0 {
			if len(plain) < 4 {
				return nil, fmt.Errorf("frame %d of a units file is cut short", i)
			}
			size := int(binary.LittleEndian.Uint32(plain))
			if size > len(plain)-4 {
				return nil, fmt.Errorf("frame %d of a units file is cut short", i)
			}
			if k >= from && k < to {
				out = append(out, plain[4:4+size:4+size])
			}
			plain = plain[4+size:]
			k++
		}
		if k != int64(last) {
			return nil, fmt.Errorf("frame %d of a units file holds %d records, its index says %d", i, k-int64(u.firsts[i]), int64(last)-int64(u.firsts[i]))
		}
	}
	if int64(len(out)) != to-from {
		return nil, fmt.Errorf("records %d to %d of a units file gave %d", from, to, len(out))
	}
	return out, nil
}

func UnitsRecords(path string) (int64, error) {
	u, err := openUnitsFile(path)
	if err != nil {
		return 0, err
	}
	defer u.Close()
	return u.records, nil
}
