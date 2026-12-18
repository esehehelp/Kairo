package executor

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"

	"kairo/internal/machine"
	"kairo/internal/store"
)

const (
	packsDirName     = "packs"
	packSuffix       = ".tar.zst"
	manifestSuffix   = ".files.tsv"
	partialSuffix    = ".partial"
	packInterval     = time.Minute
	packRoundTimeout = 12 * time.Hour
	manifestHeader   = "path\tbytes\tsha256\tmtime_ns"
)

var (
	errPackChanged  = errors.New("a file changed while it was packed")
	errPackName     = errors.New("a name that is not UTF-8")
	errPackReadBack = errors.New("the pack does not read back as it was written")
)

var packKeepsLanded = false

type packResult struct {
	packPath, manifestPath   string
	packBytes, contentBytes  int64
	files, skipped           int64
	links                    int64
	changing                 int64
	packSHA256, manifestHash string
	listBody                 string
	file                     bool
	markerRestored           bool
	presentListed            bool
	present                  []string
}

func kindOf(objectKind string) (dirKind, bool) {
	switch objectKind {
	case store.ObjectOutput, store.ObjectOutputMove:
		return kindOutput, true
	case store.ObjectScratch:
		return kindScratch, true
	}
	return dirKind{}, false
}

func (localStoreFS) Pack(ctx context.Context, root string, kind dirKind, id, objectID string) (packResult, error) {
	return packKind(ctx, root, kind, id, objectID, false)
}

func (localStoreFS) Identify(ctx context.Context, root string, kind dirKind, id, objectID string) (packResult, error) {
	return packKind(ctx, root, kind, id, objectID, true)
}

func (localStoreFS) PackSince(ctx context.Context, root string, kind dirKind, id, objectID string, since time.Time, previous []string) (packResult, error) {
	listed := make(map[string]bool, len(previous))
	for _, line := range previous {
		listed[line] = true
	}
	return packKindOpts(ctx, root, kind, id, objectID, false, packOpts{marker: kind.marker, live: true, since: since, present: true, previous: listed})
}

func packKind(ctx context.Context, root string, kind dirKind, id, objectID string, identity bool) (packResult, error) {
	return packKindOpts(ctx, root, kind, id, objectID, identity, packOpts{marker: kind.marker})
}

func packKindOpts(ctx context.Context, root string, kind dirKind, id, objectID string, identity bool, opts packOpts) (packResult, error) {
	var res packResult
	if !validScratchID(id) || !validScratchID(objectID) {
		return res, fmt.Errorf("%w: id %q, object %q", errOutsideRoot, id, objectID)
	}
	root = filepath.Clean(root)
	r, err := openDirPath(root, false)
	if err != nil {
		return res, err
	}
	defer r.Close()
	kr, err := openPlainDir(r, kind.dir)
	if err != nil {
		return res, err
	}
	defer kr.Close()
	sr, err := openPlainDir(kr, id)
	if errors.Is(err, fs.ErrNotExist) {
		return res, fmt.Errorf("%w: %s", errDirGone, filepath.Join(root, kind.dir, id))
	}
	if err != nil {
		return res, err
	}
	defer sr.Close()
	named, err := readKindMarker(kr, kind, id)
	if errors.Is(err, fs.ErrNotExist) {
		if err = writeKindMarkers(kr, sr, kind, id); err == nil {
			named, res.markerRestored = id, true
		}
	}
	if err != nil || named != id {
		return res, fmt.Errorf("%w: %s (%v)", errScratchMarker, filepath.Join(root, kind.dir, id), err)
	}
	src := filepath.Join(root, kind.dir, id)
	mounts, err := mountsUnderFn(src)
	if err != nil {
		return res, err
	}
	restored := res.markerRestored
	res, err = packInto(ctx, r, root, sr, src, mounts, opts, objectID, identity)
	res.markerRestored = restored
	return res, err
}

func (localStoreFS) PackDir(ctx context.Context, root, dir, objectID string) (packResult, error) {
	return packDir(ctx, root, dir, objectID, false)
}

func (localStoreFS) IdentifyDir(ctx context.Context, root, dir, objectID string) (packResult, error) {
	return packDir(ctx, root, dir, objectID, true)
}

func packDir(ctx context.Context, root, dir, objectID string, identity bool) (packResult, error) {
	var res packResult
	if !validScratchID(objectID) || !filepath.IsAbs(dir) {
		return res, fmt.Errorf("%w: directory %q, object %q", errOutsideRoot, dir, objectID)
	}
	root, dir = filepath.Clean(root), filepath.Clean(dir)
	r, err := openDirPath(root, false)
	if err != nil {
		return res, err
	}
	defer r.Close()
	sr, err := openDirPath(dir, false)
	if errors.Is(err, fs.ErrNotExist) {
		return res, sourceGone(dir, err)
	}
	if err != nil {
		parent, name, regular, ferr := openFileParent(dir)
		if ferr != nil {
			return res, ferr
		}
		defer parent.Close()
		if !regular {
			return res, err
		}
		res, err = packInto(ctx, r, root, parent, filepath.Dir(dir), nil, packOpts{only: name, live: true}, objectID, identity)
		res.file = true
		return res, err
	}
	defer sr.Close()
	mounts, err := mountsUnderFn(dir)
	if err != nil {
		return res, err
	}
	return packInto(ctx, r, root, sr, dir, mounts, packOpts{live: true}, objectID, identity)
}

var errSourceGone = errors.New("the imported path is gone")

var errDirGone = errors.New("the directory to pack is gone")

func dirGone(root string, kind dirKind, id string) error {
	if !validScratchID(id) {
		return nil
	}
	r, err := openDirPath(filepath.Clean(root), false)
	if err != nil {
		return nil
	}
	defer r.Close()
	kr, err := openPlainDir(r, kind.dir)
	if err == nil {
		defer kr.Close()
		_, err = kr.Lstat(id)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return fmt.Errorf("%w: %s", errDirGone, filepath.Join(root, kind.dir, id))
}

func sourceGone(p string, err error) error {
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if _, verr := os.Stat(filepath.VolumeName(p) + string(filepath.Separator)); verr != nil {
		return err
	}
	return fmt.Errorf("%w: %v", errSourceGone, err)
}

func openFileParent(p string) (*os.Root, string, bool, error) {
	p = filepath.Clean(p)
	parent, err := openDirPath(filepath.Dir(p), false)
	if err != nil {
		return nil, "", false, sourceGone(p, err)
	}
	name := filepath.Base(p)
	info, err := parent.Lstat(name)
	if err != nil {
		parent.Close()
		return nil, "", false, sourceGone(p, err)
	}
	return parent, name, info.Mode().IsRegular(), nil
}

type packOpts struct {
	marker, only string
	live         bool
	since        time.Time
	present      bool
	previous     map[string]bool
}

var fileChangedAt = changedAt

func (o packOpts) unchanged(srcPath, rel, line string, info fs.FileInfo) bool {
	if o.since.IsZero() || !o.previous[line] || info.ModTime().After(o.since) {
		return false
	}
	return !fileChangedAt(filepath.Join(srcPath, filepath.FromSlash(rel)), info).After(o.since)
}

const (
	presentListName   = ".kairo-present.tsv"
	presentListHeader = "type\tpath"
)

func writePresentList(tw *tar.Writer, entries []string) (string, error) {
	sort.Slice(entries, func(i, j int) bool { return entries[i][2:] < entries[j][2:] })
	body := []byte(presentListHeader + "\n" + strings.Join(entries, "\n"))
	if len(entries) != 0 {
		body = append(body, '\n')
	}
	at := time.Now()
	if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: presentListName, Size: int64(len(body)), Mode: 0o644, ModTime: at, Format: tar.FormatPAX}); err != nil {
		return "", err
	}
	if _, err := tw.Write(body); err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	return fmt.Sprintf("%s\t%d\t%s\t%d", escapeListPath(presentListName), len(body), hex.EncodeToString(sum[:]), at.Round(0).UnixNano()), nil
}

func packInto(ctx context.Context, r *os.Root, root string, sr *os.Root, src string, mounts []string, opts packOpts, objectID string, identity bool) (packResult, error) {
	var res packResult
	err := r.Mkdir(packsDirName, 0o755)
	if err != nil && !errors.Is(err, fs.ErrExist) {
		return res, err
	}
	pr, err := openPlainDir(r, packsDirName)
	if err != nil {
		return res, err
	}
	defer pr.Close()
	if err = checkParentNotMounted(root, dirKind{dir: packsDirName}); err != nil {
		return res, err
	}
	res, err = writePack(ctx, sr, src, mounts, opts, pr, objectID+packSuffix, identity)
	if err != nil {
		return res, err
	}
	res.packPath = filepath.Join(root, packsDirName, objectID+packSuffix)
	res.manifestPath = res.packPath + manifestSuffix
	listSHA, _, err := hashUncached(pr, objectID+packSuffix+manifestSuffix, res.manifestPath)
	if identity {
		res.packPath = ""
		if err == nil && listSHA != res.manifestHash {
			err = fmt.Errorf("%w: list sha256 %s; written %s", errPackReadBack, listSHA, res.manifestHash)
		}
		if err != nil {
			_ = pr.Remove(objectID + packSuffix + manifestSuffix)
		}
		return res, err
	}
	if err == nil {
		var packSHA string
		var packBytes int64
		packSHA, packBytes, err = hashUncached(pr, objectID+packSuffix, res.packPath)
		if err == nil && (packSHA != res.packSHA256 || packBytes != res.packBytes || listSHA != res.manifestHash) {
			err = fmt.Errorf("%w: %d bytes, sha256 %s (list %s); written %d bytes, sha256 %s (list %s)",
				errPackReadBack, packBytes, packSHA, listSHA, res.packBytes, res.packSHA256, res.manifestHash)
		}
	}
	if err != nil {
		_ = pr.Remove(objectID + packSuffix)
		_ = pr.Remove(objectID + packSuffix + manifestSuffix)
		return res, err
	}
	return res, nil
}

func symlinkTarget(src *os.Root, rel string, info fs.FileInfo) (string, bool) {
	if info.Mode()&os.ModeSymlink == 0 {
		if info.Mode()&os.ModeIrregular != 0 {
			return lxSymlinkTarget(src, rel)
		}
		return "", false
	}
	target, err := src.Readlink(filepath.FromSlash(rel))
	if err != nil || target == "" || !utf8.ValidString(target) {
		return "", false
	}
	return target, true
}

type countWriter struct{ n int64 }

func (c *countWriter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}

func writePack(ctx context.Context, src *os.Root, srcPath string, mounts []string, opts packOpts, packs *os.Root, packName string, identity bool) (packResult, error) {
	marker, only := opts.marker, opts.only
	var res packResult
	listName := packName + manifestSuffix
	for _, name := range []string{packName + partialSuffix, listName + partialSuffix} {
		if err := packs.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return res, err
		}
	}
	var f *os.File
	var zw io.WriteCloser = nopWriteCloser{io.Discard}
	packHash, counted := sha256.New(), &countWriter{}
	written := false
	if !identity {
		var err error
		f, err = packs.OpenFile(packName+partialSuffix, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return res, err
		}
		defer func() {
			if !written {
				f.Close()
				_ = packs.Remove(packName + partialSuffix)
			}
		}()
		if zw, err = zstd.NewWriter(io.MultiWriter(f, packHash, counted), zstd.WithEncoderLevel(zstd.SpeedBetterCompression)); err != nil {
			return res, err
		}
	}
	tw := tar.NewWriter(zw)
	stable := stableFileIDs(srcPath)
	mounted := map[string]bool{}
	for _, m := range mounts {
		mounted[filepath.Clean(m)] = true
	}
	type listLine struct{ path, line string }
	var lines []listLine
	var present []string
	pending := []string{"."}
	for len(pending) != 0 {
		dir := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		var infos []fs.FileInfo
		if err := eachEntry(ctx, src, filepath.FromSlash(dir), func(info fs.FileInfo) { infos = append(infos, info) }); err != nil {
			return res, err
		}
		sort.Slice(infos, func(i, j int) bool { return infos[i].Name() < infos[j].Name() })
		var subdirs []string
		for _, info := range infos {
			if err := ctx.Err(); err != nil {
				return res, err
			}
			if only != "" && (dir != "." || info.Name() != only) {
				continue
			}
			rel := path.Join(dir, info.Name())
			if !utf8.ValidString(rel) {
				return res, fmt.Errorf("%w: %q", errPackName, rel)
			}
			switch {
			case dir == "." && info.Name() == marker:
			case dir == "." && info.Name() == landedMarker && !packKeepsLanded:
			case opts.present && dir == "." && info.Name() == presentListName:
			case isLink(info):
				target, ok := symlinkTarget(src, rel, info)
				if !ok {
					res.skipped++
					continue
				}
				line := "l\t" + escapeListPath(rel)
				present = append(present, line)
				if opts.unchanged(srcPath, rel, line, info) {
					continue
				}
				if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeSymlink, Name: rel, Linkname: target, ModTime: info.ModTime(), Format: tar.FormatPAX}); err != nil {
					return res, err
				}
				res.links++
			case info.IsDir():
				if mounted[filepath.Join(srcPath, filepath.FromSlash(rel))] {
					res.skipped++
					continue
				}
				if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeDir, Name: rel + "/", Mode: int64(info.Mode().Perm()), ModTime: info.ModTime(), Format: tar.FormatPAX}); err != nil {
					return res, err
				}
				present = append(present, "d\t"+escapeListPath(rel))
				subdirs = append(subdirs, rel)
			case info.Mode().IsRegular():
				if entry := "f\t" + escapeListPath(rel); opts.unchanged(srcPath, rel, entry, info) {
					present = append(present, entry)
					continue
				}
				var line string
				var size int64
				var err error
				switch {
				case opts.live && identity && time.Since(info.ModTime()) < liveWindow:
					line, size, err = hashLiveFile(ctx, src, rel, &res)
				case opts.live && time.Since(info.ModTime()) < liveWindow:
					line, size, err = packLiveFile(ctx, src, packs, packName+stageSuffix, tw, rel, &res)
				default:
					line, size, err = packFile(src, tw, rel, info, stable)
				}
				if opts.live && errors.Is(err, fs.ErrNotExist) {
					res.skipped++
					continue
				}
				if err != nil {
					return res, err
				}
				present = append(present, "f\t"+escapeListPath(rel))
				lines = append(lines, listLine{rel, line})
				res.files++
				res.contentBytes += size
			default:
				res.skipped++
			}
		}
		for i := len(subdirs) - 1; i >= 0; i-- {
			pending = append(pending, subdirs[i])
		}
	}
	if only != "" && res.files != 1 {
		return res, fmt.Errorf("%w: %s", errSourceGone, filepath.Join(srcPath, only))
	}
	res.present = present
	if opts.present {
		line, err := writePresentList(tw, present)
		if err != nil {
			return res, err
		}
		lines = append(lines, listLine{presentListName, line})
		res.presentListed = true
	}
	if err := tw.Close(); err != nil {
		return res, err
	}
	if err := zw.Close(); err != nil {
		return res, err
	}
	if !identity {
		if err := f.Sync(); err != nil {
			return res, err
		}
		if err := f.Close(); err != nil {
			return res, err
		}
		res.packBytes, res.packSHA256 = counted.n, hex.EncodeToString(packHash.Sum(nil))
	}
	written = true
	sort.Slice(lines, func(i, j int) bool { return lines[i].path < lines[j].path })
	var list strings.Builder
	list.WriteString(manifestHeader + "\n")
	for _, l := range lines {
		list.WriteString(l.line + "\n")
	}
	body := list.String()
	res.listBody = body
	listHash := sha256.Sum256([]byte(body))
	res.manifestHash = hex.EncodeToString(listHash[:])
	if err := writeNew(packs, listName+partialSuffix, []byte(body)); err != nil {
		_ = packs.Remove(packName + partialSuffix)
		return res, err
	}
	if err := packs.Rename(listName+partialSuffix, listName); err != nil {
		return res, err
	}
	if identity {
		if err := syncRenamed(packs, listName); err != nil {
			return res, err
		}
		if fi, err := packs.Lstat(listName); err != nil || !fi.Mode().IsRegular() || fi.Size() != int64(len(body)) {
			return res, fmt.Errorf("%w: %s not there as written (%v)", errPackReadBack, listName, err)
		}
		return res, nil
	}
	if err := packs.Rename(packName+partialSuffix, packName); err != nil {
		return res, err
	}
	if err := syncRenamed(packs, listName, packName); err != nil {
		return res, err
	}
	for name, size := range map[string]int64{packName: res.packBytes, listName: int64(len(body))} {
		if fi, err := packs.Lstat(name); err != nil || !fi.Mode().IsRegular() || fi.Size() != size {
			return res, fmt.Errorf("%w: %s not there as written (%v)", errPackReadBack, name, err)
		}
	}
	return res, nil
}

func sameListedFile(listed, opened fs.FileInfo, stableIDs bool) bool {
	if os.SameFile(listed, opened) {
		return true
	}
	return !stableIDs && listed.Size() == opened.Size() && listed.ModTime().Equal(opened.ModTime())
}

func packFile(src *os.Root, tw *tar.Writer, rel string, info fs.FileInfo, stableIDs bool) (string, int64, error) {
	fh, err := openTreeEntry(src, filepath.FromSlash(rel), os.O_RDONLY|markerOpenFlags)
	if err != nil {
		return "", 0, err
	}
	defer fh.Close()
	opened, err := fh.Stat()
	if err != nil {
		return "", 0, err
	}
	if !opened.Mode().IsRegular() || !sameListedFile(info, opened, stableIDs) {
		return "", 0, fmt.Errorf("%w: %s is not the file listed", errPackChanged, rel)
	}
	size := opened.Size()
	if err = tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: rel, Size: size, Mode: packedMode(fh, opened), ModTime: opened.ModTime(), Format: tar.FormatPAX}); err != nil {
		return "", 0, err
	}
	var h hash.Hash = sha256.New()
	n, err := io.Copy(tw, io.TeeReader(io.LimitReader(fh, size), h))
	if err != nil {
		return "", 0, err
	}
	if n != size {
		return "", 0, fmt.Errorf("%w: %s shrank from %d to %d bytes", errPackChanged, rel, size, n)
	}
	var more [1]byte
	if m, _ := fh.Read(more[:]); m > 0 {
		return "", 0, fmt.Errorf("%w: %s grew past %d bytes", errPackChanged, rel, size)
	}
	after, err := fh.Stat()
	if err != nil {
		return "", 0, err
	}
	if after.Size() != size || !after.ModTime().Equal(opened.ModTime()) {
		return "", 0, fmt.Errorf("%w: %s was written while it was read", errPackChanged, rel)
	}
	return fmt.Sprintf("%s\t%d\t%s\t%d", escapeListPath(rel), size, hex.EncodeToString(h.Sum(nil)), opened.ModTime().UnixNano()), size, nil
}

var (
	liveWindow     = time.Hour
	liveTries      = 5
	liveRetryDelay = time.Second
)

const stageSuffix = ".stage"

func hashLiveFile(ctx context.Context, src *os.Root, rel string, res *packResult) (string, int64, error) {
	var size int64
	var listed fs.FileInfo
	var sum []byte
	stable := false
	for try := 1; ; try++ {
		fh, err := openTreeEntry(src, filepath.FromSlash(rel), os.O_RDONLY|markerOpenFlags)
		if err != nil {
			return "", 0, err
		}
		before, err := fh.Stat()
		if err == nil && !before.Mode().IsRegular() {
			err = fmt.Errorf("%w: %s is not a regular file", errPackChanged, rel)
		}
		h := sha256.New()
		var n int64
		var after fs.FileInfo
		if err == nil {
			n, err = io.Copy(h, fh)
		}
		if err == nil {
			after, err = fh.Stat()
		}
		fh.Close()
		if err != nil {
			return "", 0, err
		}
		size, listed, sum = n, before, h.Sum(nil)
		stable = before.Size() == n && after.Size() == n && after.ModTime().Equal(before.ModTime())
		if stable || try >= liveTries {
			break
		}
		select {
		case <-ctx.Done():
			return "", 0, ctx.Err()
		case <-time.After(liveRetryDelay):
		}
	}
	if !stable {
		res.changing++
	}
	return fmt.Sprintf("%s\t%d\t%s\t%d", escapeListPath(rel), size, hex.EncodeToString(sum), listed.ModTime().UnixNano()), size, nil
}

func packLiveFile(ctx context.Context, src *os.Root, packs *os.Root, stageName string, tw *tar.Writer, rel string, res *packResult) (string, int64, error) {
	defer packs.Remove(stageName)
	var size, mode int64
	var listed fs.FileInfo
	stable := false
	for try := 1; ; try++ {
		fh, err := openTreeEntry(src, filepath.FromSlash(rel), os.O_RDONLY|markerOpenFlags)
		if err != nil {
			return "", 0, err
		}
		before, err := fh.Stat()
		if err == nil && !before.Mode().IsRegular() {
			err = fmt.Errorf("%w: %s is not a regular file", errPackChanged, rel)
		}
		var st *os.File
		if err == nil {
			mode = packedMode(fh, before)
			st, err = packs.OpenFile(stageName, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
		}
		var n int64
		var after fs.FileInfo
		if err == nil {
			n, err = io.Copy(st, fh)
			if cerr := st.Close(); err == nil {
				err = cerr
			}
		}
		if err == nil {
			after, err = fh.Stat()
		}
		fh.Close()
		if err != nil {
			return "", 0, err
		}
		size, listed = n, before
		stable = before.Size() == n && after.Size() == n && after.ModTime().Equal(before.ModTime())
		if stable || try >= liveTries {
			break
		}
		select {
		case <-ctx.Done():
			return "", 0, ctx.Err()
		case <-time.After(liveRetryDelay):
		}
	}
	if !stable {
		res.changing++
	}
	st, err := packs.Open(stageName)
	if err != nil {
		return "", 0, err
	}
	defer st.Close()
	if err = tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: rel, Size: size, Mode: mode, ModTime: listed.ModTime(), Format: tar.FormatPAX}); err != nil {
		return "", 0, err
	}
	var h hash.Hash = sha256.New()
	n, err := io.Copy(tw, io.TeeReader(io.LimitReader(st, size), h))
	if err != nil {
		return "", 0, err
	}
	if n != size {
		return "", 0, fmt.Errorf("%w: the copy of %s shrank from %d to %d bytes", errPackChanged, rel, size, n)
	}
	return fmt.Sprintf("%s\t%d\t%s\t%d", escapeListPath(rel), size, hex.EncodeToString(h.Sum(nil)), listed.ModTime().UnixNano()), size, nil
}

func escapeListPath(p string) string {
	if !strings.ContainsAny(p, "\\\t\r\n") {
		return p
	}
	return strings.NewReplacer(`\`, `\\`, "\t", `\t`, "\r", `\r`, "\n", `\n`).Replace(p)
}

func writeNew(dir *os.Root, name string, body []byte) error {
	f, err := dir.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if _, err = f.Write(body); err != nil {
		f.Close()
		_ = dir.Remove(name)
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		_ = dir.Remove(name)
		return err
	}
	return f.Close()
}

func (e *storeWorker) makePacks() {
	e.startRound(&e.packs, packInterval, packRoundTimeout, e.packDue)
}

func (e *storeWorker) packDue(ctx context.Context) {
	orders, err := e.Store.PacksToMake(ctx, e.ID)
	if err != nil {
		e.packProblem("", "packs to make not read", err)
		return
	}
	e.packProblem("", "", nil)
	served := map[string]servedStore{}
	for _, s := range e.servedStores() {
		served[s.decl.ID] = s
	}
	for _, o := range orders {
		s, ok := served[o.StoreID]
		if o.Drop {
			e.dropTransferPack(ctx, o, s, ok)
			continue
		}
		if o.Kind == store.ObjectImport {
			e.packImport(ctx, o, s, ok)
			continue
		}
		if o.Kind == store.ObjectRunSnapshot {
			e.packRunSnapshot(ctx, o, s, ok)
			continue
		}
		kind, known := kindOf(o.Kind)
		if known && ok && s.decl.MovedFrom != "" && machine.StoreRootKey(s.decl.MovedFrom) == machine.StoreRootKey(o.Root) {
			if gone := dirGone(o.Root, kind, o.SourceID); gone != nil {
				if err := e.Store.AbandonPack(ctx, e.ID, o.ObjectID, gone.Error()); err != nil {
					e.packProblem(o.ObjectID, "directory gone, not abandoned", err)
					continue
				}
				e.packProblem(o.ObjectID, "", nil)
				e.Logger.Warn("pack abandoned: its directory is gone", "object_id", o.ObjectID, "kind", o.Kind, "source_id", o.SourceID, "error", gone)
				continue
			}
			if s.decl.MoveWait == "" {
				continue
			}
			s.decl.Root, s.usable = o.Root, true
		}
		switch {
		case !known:
			e.packProblem(o.ObjectID, "not packed", fmt.Errorf("unknown object kind %q", o.Kind))
			continue
		case !ok || !s.usable || s.decl.Root != o.Root:
			continue
		case e.inUse(kind, o.SourceID) || !e.due(&e.packs, o.ObjectID):
			continue
		}
		var need int64
		if !o.Identity || o.Transfer {
			if o.Bytes != nil {
				need = *o.Bytes
			} else if size, err := s.fs.Size(ctx, kindPath(s.fs, s.decl.Root, kind, o.SourceID)); err == nil {
				need = size
			}
			if err := removeUnrecordedPack(s, o.ObjectID, false); err != nil {
				e.packProblem(o.ObjectID, "not packed: an earlier unrecorded pack not removed", err)
				continue
			}
		}
		release, err := e.claimRoom(ctx, s, need, o.LeaveFree)
		if err != nil {
			e.packProblem(o.ObjectID, "not packed", err)
			e.retryWithin(&e.packs, o.ObjectID, roomRetryMost)
			continue
		}
		started := time.Now()
		pack := s.fs.Pack
		if o.Identity && !o.Transfer {
			pack = s.fs.Identify
		}
		res, err := pack(ctx, s.decl.Root, kind, o.SourceID, o.ObjectID)
		release()
		if err == nil {
			err = checkTransferPack(s, o, res)
		}
		if err == nil {
			err = e.Store.RecordPack(ctx, packMade(e.ID, o, res))
		}
		if errors.Is(err, errDirGone) {
			if aerr := e.Store.AbandonPack(ctx, e.ID, o.ObjectID, err.Error()); aerr != nil {
				e.packProblem(o.ObjectID, "directory gone, not abandoned", aerr)
				continue
			}
			e.packProblem(o.ObjectID, "", nil)
			e.Logger.Warn("pack abandoned: its directory is gone", "object_id", o.ObjectID, "kind", o.Kind, "source_id", o.SourceID, "error", err)
			continue
		}
		if err != nil {
			e.packProblem(o.ObjectID, "not packed", err)
			continue
		}
		e.packProblem(o.ObjectID, "", nil)
		if res.markerRestored {
			e.Logger.Warn("the marker of a directory to pack was gone (the work removed it): written back", "object_id", o.ObjectID, "kind", o.Kind, "source_id", o.SourceID)
		}
		e.Logger.Info("packed", "object_id", o.ObjectID, "kind", o.Kind, "source_id", o.SourceID, "files", res.files,
			"content_bytes", res.contentBytes, "pack_bytes", res.packBytes, "skipped", res.skipped, "seconds", time.Since(started).Seconds())
	}
}

const minHeadroom = 1 << 30

func headroom(s servedStore, leave int64) int64 {
	if s.decl.ReserveFreeBytes > 0 {
		return max(s.decl.ReserveFreeBytes, leave)
	}
	return max(minHeadroom, leave)
}

func (e *storeWorker) packImport(ctx context.Context, o store.PackOrder, s servedStore, served bool) {
	if !served || !s.usable || s.decl.Root != o.Root || !e.due(&e.packs, o.ObjectID) {
		return
	}
	var err error
	if !o.Identity || o.Transfer {
		err = removeUnrecordedPack(s, o.ObjectID, false)
		var size int64
		if err == nil {
			size, err = s.fs.Size(ctx, o.Path)
		}
		if err == nil {
			var free int64
			if _, free, err = s.fs.Usage(ctx, s.decl.Root); err == nil && free-size < headroom(s, o.LeaveFree) {
				err = fmt.Errorf("%d bytes free on %s, %d to pack, %d to leave free", free, s.decl.ID, size, headroom(s, o.LeaveFree))
			}
		}
	}
	started := time.Now()
	var res packResult
	if err == nil {
		pack := s.fs.PackDir
		if o.Identity && !o.Transfer {
			pack = s.fs.IdentifyDir
		}
		res, err = pack(ctx, s.decl.Root, o.Path, o.ObjectID)
		if err == nil {
			err = checkTransferPack(s, o, res)
		}
	}
	if err == nil {
		err = e.Store.RecordPack(ctx, packMade(e.ID, o, res))
	}
	if errors.Is(err, errSourceGone) {
		if aerr := e.Store.AbandonPack(ctx, e.ID, o.ObjectID, err.Error()); aerr != nil {
			e.packProblem(o.ObjectID, "imported path gone, not abandoned", aerr)
			return
		}
		e.packProblem(o.ObjectID, "", nil)
		e.Logger.Warn("import abandoned: its path is gone", "object_id", o.ObjectID, "path", o.Path, "error", err)
		return
	}
	if err != nil {
		e.packProblem(o.ObjectID, "imported directory not packed", err)
		return
	}
	e.packProblem(o.ObjectID, "", nil)
	e.Logger.Info("packed", "object_id", o.ObjectID, "kind", o.Kind, "path", o.Path, "files", res.files,
		"content_bytes", res.contentBytes, "pack_bytes", res.packBytes, "skipped", res.skipped, "changing", res.changing, "seconds", time.Since(started).Seconds())
}

func (e *storeWorker) packRunSnapshot(ctx context.Context, o store.PackOrder, s servedStore, served bool) {
	if !served || !s.usable || s.decl.Root != o.Root || !e.due(&e.packs, o.ObjectID) {
		return
	}
	if o.Superseded {
		if err := removeUnrecordedPack(s, o.ObjectID, true); err != nil {
			e.packProblem(o.ObjectID, "superseded run snapshot's unrecorded pack not removed", err)
			return
		}
		if err := e.Store.AbandonPack(ctx, e.ID, o.ObjectID, "its run's output is packed in its place"); err != nil {
			e.packProblem(o.ObjectID, "superseded run snapshot not abandoned", err)
			return
		}
		if err := removePackFiles(s.fs, s.decl.Root, o.ObjectID, snapshotListName(store.RunOfSnapshot(o.SourceID))); err != nil && !errors.Is(err, fs.ErrNotExist) {
			e.Logger.Warn("file list of a superseded run's last snapshot not removed", "source_id", o.SourceID, "error", err)
		}
		e.packProblem(o.ObjectID, "", nil)
		e.Logger.Info("run snapshot abandoned: its run ended and its output is packed in its place", "object_id", o.ObjectID, "source_id", o.SourceID)
		return
	}
	if err := removeUnrecordedPack(s, o.ObjectID, false); err != nil {
		e.packProblem(o.ObjectID, "run snapshot not packed: an earlier unrecorded pack not removed", err)
		return
	}
	var since time.Time
	if o.Since != "" {
		t, err := time.Parse(time.RFC3339Nano, o.Since)
		if err != nil {
			e.packProblem(o.ObjectID, "run snapshot not packed", err)
			return
		}
		since = t
	}
	run := store.RunOfSnapshot(o.SourceID)
	var previous []string
	if !since.IsZero() {
		var of string
		of, previous = readSnapshotList(s.decl.Root, run)
		if o.Previous == "" || of != o.Previous {
			e.Logger.Info("run snapshot packed whole: the previous one's file list is not kept here", "object_id", o.ObjectID, "previous", o.Previous, "kept_for", of)
			since, previous = time.Time{}, nil
		}
	}
	var need int64
	dir := kindPath(s.fs, s.decl.Root, kindOutput, store.RunOfSnapshot(o.SourceID))
	if _, local := s.fs.(localStoreFS); local {
		need = bytesSince(dir, since)
	} else if size, err := s.fs.Size(ctx, dir); err == nil {
		need = size
	}
	release, err := e.claimRoom(ctx, s, need, o.LeaveFree)
	if err != nil {
		e.packProblem(o.ObjectID, "run snapshot not packed", err)
		e.retryWithin(&e.packs, o.ObjectID, roomRetryMost)
		return
	}
	started := time.Now()
	res, err := s.fs.PackSince(ctx, s.decl.Root, kindOutput, run, o.ObjectID, since, previous)
	release()
	if err == nil {
		if kerr := keepSnapshotList(s.decl.Root, run, o.ObjectID, res.present); kerr != nil {
			e.Logger.Warn("run snapshot's file list not kept: the next is packed whole", "object_id", o.ObjectID, "error", kerr)
		}
		err = e.Store.RecordPack(ctx, packMade(e.ID, o, res))
	}
	if err != nil {
		e.packProblem(o.ObjectID, "run snapshot not packed", err)
		return
	}
	e.packProblem(o.ObjectID, "", nil)
	e.Logger.Info("run snapshot packed", "object_id", o.ObjectID, "source_id", o.SourceID, "files", res.files, "content_bytes", res.contentBytes,
		"pack_bytes", res.packBytes, "changing", res.changing, "seconds", time.Since(started).Seconds())
}

const snapshotListSuffix = ".snapshot-present.tsv"

func snapshotListName(run string) string { return run + snapshotListSuffix }

func readSnapshotList(root, run string) (string, []string) {
	if !validScratchID(run) {
		return "", nil
	}
	r, err := openDirPath(filepath.Clean(root), false)
	if err != nil {
		return "", nil
	}
	defer r.Close()
	pr, err := openPlainDir(r, packsDirName)
	if err != nil {
		return "", nil
	}
	defer pr.Close()
	f, err := pr.OpenFile(snapshotListName(run), os.O_RDONLY|markerOpenFlags, 0)
	if err != nil {
		return "", nil
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil || !fi.Mode().IsRegular() {
		return "", nil
	}
	body, err := io.ReadAll(io.LimitReader(f, maxListBytes+1))
	if err != nil || len(body) > maxListBytes {
		return "", nil
	}
	lines := strings.Split(strings.TrimSuffix(string(body), "\n"), "\n")
	of, ok := strings.CutPrefix(lines[0], "object\t")
	if !ok || !validScratchID(of) {
		return "", nil
	}
	return of, lines[1:]
}

func keepSnapshotList(root, run, objectID string, present []string) error {
	if !validScratchID(run) {
		return fmt.Errorf("%w: run %q", errOutsideRoot, run)
	}
	r, err := openDirPath(filepath.Clean(root), false)
	if err != nil {
		return err
	}
	defer r.Close()
	pr, err := openPlainDir(r, packsDirName)
	if err != nil {
		return err
	}
	defer pr.Close()
	body := "object\t" + objectID + "\n"
	for _, line := range present {
		body += line + "\n"
	}
	name := snapshotListName(run)
	if err := writeRootFile(pr, name+partialSuffix, []byte(body)); err != nil {
		return err
	}
	if err := pr.Rename(name+partialSuffix, name); err != nil {
		return err
	}
	return syncRenamed(pr, name)
}

func removeUnrecordedPack(s servedStore, objectID string, withList bool) error {
	names := []string{objectID + packSuffix, objectID + packSuffix + partialSuffix, objectID + packSuffix + stageSuffix}
	if withList {
		names = append(names, objectID+packSuffix+manifestSuffix, objectID+packSuffix+manifestSuffix+partialSuffix)
	}
	if err := removePackFiles(s.fs, s.decl.Root, objectID, names...); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func packMade(executorID string, o store.PackOrder, res packResult) store.PackMade {
	made := store.PackMade{ObjectID: o.ObjectID, ExecutorID: executorID, PackPath: res.packPath, ManifestPath: res.manifestPath,
		PackBytes: res.packBytes, ContentBytes: res.contentBytes, Files: res.files, Skipped: res.skipped,
		PackSHA256: res.packSHA256, ManifestSHA256: res.manifestHash}
	if o.Identity {
		made.Identity, made.Manifest = true, res.listBody
	}
	made.Transfer = o.Transfer
	made.File = res.file
	made.MarkerRestored = res.markerRestored
	made.PresentListed = res.presentListed
	return made
}

func checkTransferPack(s servedStore, o store.PackOrder, res packResult) error {
	if !o.Transfer || res.manifestHash == o.ManifestSHA256 {
		return nil
	}
	_ = removePackOnly(s.fs, s.decl.Root, o.ObjectID)
	return fmt.Errorf("its files changed since it was identified (list sha256 %s, identity %s): not brought", res.manifestHash, o.ManifestSHA256)
}

func (e *storeWorker) dropTransferPack(ctx context.Context, o store.PackOrder, s servedStore, served bool) {
	if !served || s.decl.Root != o.Root {
		return
	}
	if o.DropSource && (!validScratchID(o.SourceID) || e.inUse(kindOutput, o.SourceID)) {
		return
	}
	err := removePackOnly(s.fs, s.decl.Root, o.ObjectID)
	if err == nil && o.DropSource {
		err = s.fs.RemoveKind(ctx, s.decl.Root, kindOutput, kindPath(s.fs, s.decl.Root, kindOutput, o.SourceID), o.SourceID, false)
	}
	if err == nil {
		err = e.Store.RecordPack(ctx, store.PackMade{ObjectID: o.ObjectID, ExecutorID: e.ID, Dropped: true, SourceRemoved: o.DropSource})
	}
	if err != nil {
		e.packProblem(o.ObjectID, "pack made for a move not removed", err)
		return
	}
	e.packProblem(o.ObjectID, "", nil)
	if o.DropSource {
		e.forgetOutputSize(o.SourceID)
		e.Logger.Info("removed a run's output directory moved to another node, with its pack", "object_id", o.ObjectID, "run_id", o.SourceID)
		return
	}
	e.Logger.Info("removed the pack made to bring temporal data to another node", "object_id", o.ObjectID)
}

type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }

func (e *storeWorker) packProblem(objectID, message string, err error) {
	e.mu.Lock()
	before := e.packs.problems[objectID]
	e.mu.Unlock()
	e.roundProblem(&e.packs, objectID, message, err)
	if objectID == "" {
		return
	}
	now := ""
	if message != "" {
		now = message + ": " + err.Error()
	}
	if now == before {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), scratchCallTimeout)
	defer cancel()
	if rerr := e.Store.RecordPackProblem(ctx, e.ID, objectID, now); rerr != nil {
		e.Logger.Warn("pack problem not recorded", "object_id", objectID, "error", rerr)
	}
}
