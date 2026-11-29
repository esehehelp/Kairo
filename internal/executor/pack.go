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

// What Kairo keeps is packed where it was written (store.PacksToMake): the
// executor that made a run's output directory or a scratch packs it, once
// the daemon says so, into <root>/packs/<object id>.tar.zst (tar, PAX,
// compressed with zstd) with its file list <object id>.tar.zst.files.tsv: a
// header line "path\tbytes\tsha256\tmtime_ns", then one line per regular
// file, sorted by path (relative, "/"-separated; a backslash, tab, CR or LF
// in it written \\, \t, \r, \n), the format example-app's own packs on the
// durable store use. Both are written under a ".partial" name and renamed
// once complete and synced (the file list first), so a pack that is there is
// whole; a round cut short starts the object again.
//
// The directory is reached as the store's rules say (storefs.go): derived
// from the root, its kind and its id (never a path the daemon sends), opened
// one directory at a time through handles, its marker checked to name it.
// Inside, regular files and directories are packed; links, special files
// and (on Linux) mount points are not followed or entered, only counted as
// skipped; the marker itself is left out. A file must be the one listed and
// keep its size and mtime while it is read, and hold no more than its size
// (nothing writes there any more), else the round fails and is tried again;
// a name that is not UTF-8 is refused (the file list could not name it).
// Once renamed, the directory is synced and both are read back from disk
// around the cache: only a pack that reads back as written is recorded.

const (
	packsDirName   = "packs"
	packSuffix     = ".tar.zst"
	manifestSuffix = ".files.tsv"
	partialSuffix  = ".partial"
	// packInterval: how often what is to be packed is asked for.
	packInterval = time.Minute
	// packRoundTimeout bounds one packing round.
	packRoundTimeout = 12 * time.Hour
	// manifestHeader is the file list's first line.
	manifestHeader = "path\tbytes\tsha256\tmtime_ns"
)

var (
	// errPackChanged: a file changed while it was packed.
	errPackChanged = errors.New("a file changed while it was packed")
	// errPackName: a name the file list cannot hold.
	errPackName = errors.New("a name that is not UTF-8")
	// errPackReadBack: a pack that does not read back as it was written.
	errPackReadBack = errors.New("the pack does not read back as it was written")
)

// packResult is a pack made: its paths, sizes, contents and sha256s.
type packResult struct {
	packPath, manifestPath  string
	packBytes, contentBytes int64
	files, skipped          int64
	// links: symbolic links packed as links (in the pack, not its file list)
	links int64
	// changing: files of an import written all the while they were read,
	// packed as last read (packLiveFile)
	changing                 int64
	packSHA256, manifestHash string
	// listBody: the file list as written (an identity's, recorded with it)
	listBody string
	// file: what was packed is an imported regular file, alone
	file bool
}

// kindOf is the directory kind of an object kind.
func kindOf(objectKind string) (dirKind, bool) {
	switch objectKind {
	case store.ObjectOutput, store.ObjectOutputMove:
		// a move's: the run's output directory, packed to be brought to
		// another node (store/outputlandings.go)
		return kindOutput, true
	case store.ObjectScratch:
		return kindScratch, true
	}
	return dirKind{}, false
}

func (localStoreFS) Pack(ctx context.Context, root string, kind dirKind, id, objectID string) (packResult, error) {
	return packKind(ctx, root, kind, id, objectID, false)
}

// Identify makes the identity of a temporal object (store/temporal.go): the
// file list Pack would write, from reading every file as Pack does, with no
// pack beside it.
func (localStoreFS) Identify(ctx context.Context, root string, kind dirKind, id, objectID string) (packResult, error) {
	return packKind(ctx, root, kind, id, objectID, true)
}

// PackSince: see storeFS.
func (localStoreFS) PackSince(ctx context.Context, root string, kind dirKind, id, objectID string, since time.Time) (packResult, error) {
	return packKindOpts(ctx, root, kind, id, objectID, false, packOpts{marker: kind.marker, live: true, since: since})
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
		// the store is there, the directory not: gone
		return res, fmt.Errorf("%w: %s", errDirGone, filepath.Join(root, kind.dir, id))
	}
	if err != nil {
		return res, err
	}
	defer sr.Close()
	if named, err := readMarkerOf(sr, kind.marker); err != nil || named != id {
		return res, fmt.Errorf("%w: %s (%v)", errScratchMarker, filepath.Join(root, kind.dir, id), err)
	}
	src := filepath.Join(root, kind.dir, id)
	mounts, err := mountsUnderFn(src)
	if err != nil {
		return res, err
	}
	return packInto(ctx, r, root, sr, src, mounts, opts, objectID, identity)
}

// PackDir packs an imported directory dir (store.ImportData: outside every
// store; not Kairo's, only read) into <root>/packs as Pack packs a
// directory of Kairo's: dir is opened one directory at a time from its
// volume's root through handles (no link on its path), and there is no
// marker to leave out. An imported regular file (a published checkpoint:
// store.ProtectCheckpoint) is packed alone, by its name, opened through its
// directory. Nothing there (fs.ErrNotExist) is errSourceGone.
func (localStoreFS) PackDir(ctx context.Context, root, dir, objectID string) (packResult, error) {
	return packDir(ctx, root, dir, objectID, false)
}

// IdentifyDir is Identify for an imported directory.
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

// errSourceGone: what an import names is not there any more.
var errSourceGone = errors.New("the imported path is gone")

// errDirGone: a directory of Kairo's to pack (a run's output, a scratch) is
// not there any more, its store's root being there.
var errDirGone = errors.New("the directory to pack is gone")

// dirGone is errDirGone (wrapped) when the directory of kind and id under
// root is not there while root is; nil otherwise (there, or not known to be
// gone).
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

// sourceGone is err (a path missing on the way to p) as errSourceGone when
// p's volume is there: an unplugged disk is not a deleted source.
func sourceGone(p string, err error) error {
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if _, verr := os.Stat(filepath.VolumeName(p) + string(filepath.Separator)); verr != nil {
		return err
	}
	return fmt.Errorf("%w: %v", errSourceGone, err)
}

// openFileParent opens the directory holding p through handles and says
// whether p is a regular file there (name its name); p missing is
// errSourceGone.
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

// packOpts says what of a directory is packed: marker, if any, left out;
// with only, just that regular file of it; live, an import's (outside every
// store, which may still be written: packLiveFile).
type packOpts struct {
	marker, only string
	live         bool
	// since: only regular files changed after it (a run snapshot); zero,
	// every file
	since time.Time
}

// packInto packs src (opened as sr; opts) into the packs directory of the
// store opened as r at root, and reads the pack back; with identity, only the
// file list is written and read back.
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
		// not recorded: made again at the next round
		_ = pr.Remove(objectID + packSuffix)
		_ = pr.Remove(objectID + packSuffix + manifestSuffix)
		return res, err
	}
	return res, nil
}

// symlinkTarget is what the symbolic link rel under src points at, as it
// says (never resolved); false for a link of another kind (a junction or
// other reparse point) or one that cannot be read. A WSL symbolic link (a
// Linux container's, on NTFS) is one too, though Go takes it for an
// irregular file: a venv's bin/python, uv's cache entries.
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

// countWriter counts the bytes written through it.
type countWriter struct{ n int64 }

func (c *countWriter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}

// writePack packs src (opened at srcPath) into packName and its file list in
// packs, leaving out the marker at its top. See above for what goes in.
func writePack(ctx context.Context, src *os.Root, srcPath string, mounts []string, opts packOpts, packs *os.Root, packName string, identity bool) (packResult, error) {
	marker, only := opts.marker, opts.only
	var res packResult
	listName := packName + manifestSuffix
	for _, name := range []string{packName + partialSuffix, listName + partialSuffix} {
		if err := packs.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return res, err
		}
	}
	// An identity reads and lists every file as a pack does, writing no pack.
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
			case isLink(info):
				// a symbolic link goes in as one (what it points at is
				// recorded, never followed); another kind of link is left out
				target, ok := symlinkTarget(src, rel, info)
				if !ok {
					res.skipped++
					continue
				}
				if !opts.since.IsZero() && !info.ModTime().After(opts.since) {
					continue // unchanged since the run's previous snapshot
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
				subdirs = append(subdirs, rel)
			case info.Mode().IsRegular():
				if !opts.since.IsZero() && !info.ModTime().After(opts.since) {
					continue // unchanged since the run's previous snapshot
				}
				var line string
				var size int64
				var err error
				if opts.live && time.Since(info.ModTime()) < liveWindow {
					line, size, err = packLiveFile(ctx, src, packs, packName+stageSuffix, tw, rel, &res)
				} else {
					line, size, err = packFile(src, tw, rel, info, stable)
				}
				if opts.live && errors.Is(err, fs.ErrNotExist) {
					// gone since it was listed (nothing of it written): an
					// import is what is there as it is read
					res.skipped++
					continue
				}
				if err != nil {
					return res, err
				}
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
		// gone, or no longer a regular file, while it was packed
		return res, fmt.Errorf("%w: %s", errSourceGone, filepath.Join(srcPath, only))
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
	// sorted by path, not by the escaped line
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
	// The file list first: a pack that is there has its list beside it.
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

// sameListedFile reports whether opened is the file listed: the same file
// by its id, or, where ids are not stable (stableFileIDs: exFAT, FAT), one of
// the size and mtime listed.
func sameListedFile(listed, opened fs.FileInfo, stableIDs bool) bool {
	if os.SameFile(listed, opened) {
		return true
	}
	return !stableIDs && listed.Size() == opened.Size() && listed.ModTime().Equal(opened.ModTime())
}

// packFile writes the regular file rel (as info listed it) to tw and returns
// its file list line and size. The file opened must be the one listed
// (sameListedFile), must hold no more than its size and keep its size and
// mtime while it is read.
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
	if err = tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: rel, Size: size, Mode: int64(opened.Mode().Perm()), ModTime: opened.ModTime(), Format: tar.FormatPAX}); err != nil {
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

// An import's directory is not Kairo's and may still be written (a
// collector's): a file of it written within liveWindow is copied aside
// first (packLiveFile), so a write while it is packed does not spoil the pack.
// One written while an older one is read fails the pack as for outputs; at the
// next round it is a recent one.
var (
	liveWindow     = time.Hour
	liveTries      = 5
	liveRetryDelay = time.Second
)

// stageSuffix names the copy of a live file, beside the pack being made.
const stageSuffix = ".stage"

// packLiveFile packs rel, a file of an import written lately, from a copy
// (stageName in packs): copied until one is read with nothing written to the
// file meanwhile, at most liveTries times, the last copy taken as it was read
// (counted in res.changing). A file gone is fs.ErrNotExist, nothing written.
func packLiveFile(ctx context.Context, src *os.Root, packs *os.Root, stageName string, tw *tar.Writer, rel string, res *packResult) (string, int64, error) {
	defer packs.Remove(stageName)
	var size int64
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
	if err = tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: rel, Size: size, Mode: int64(listed.Mode().Perm()), ModTime: listed.ModTime(), Format: tar.FormatPAX}); err != nil {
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

// escapeListPath writes a backslash, tab, CR or LF in a path as \\, \t, \r,
// \n, so each file is one line of the file list.
func escapeListPath(p string) string {
	if !strings.ContainsAny(p, "\\\t\r\n") {
		return p
	}
	return strings.NewReplacer(`\`, `\\`, "\t", `\t`, "\r", `\r`, "\n", `\n`).Replace(p)
}

// writeNew creates name in dir (nothing may be there) with body, synced.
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

// makePacks packs, in the background, what the daemon says is to be packed
// now (at most every packInterval), once the daemon has answered for stores.
func (e *storeWorker) makePacks() {
	e.startRound(&e.packs, packInterval, packRoundTimeout, e.packDue)
}

// packDue packs every object the daemon says is due on a usable store this
// executor serves, one at a time, and records each. A failure is warned once
// per object (again when it changes) and tried again later (roundProblem).
// A source an attempt this executor launched still runs in is left for
// later.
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
			// a store being moved waits for its packs: one whose directory
			// is gone at the old root is abandoned
			if gone := dirGone(o.Root, kind, o.SourceID); gone != nil {
				if err := e.Store.AbandonPack(ctx, e.ID, o.ObjectID, gone.Error()); err != nil {
					e.packProblem(o.ObjectID, "directory gone, not abandoned", err)
					continue
				}
				e.packProblem(o.ObjectID, "", nil)
				e.Logger.Warn("pack abandoned: its directory is gone", "object_id", o.ObjectID, "kind", o.Kind, "source_id", o.SourceID, "error", gone)
				continue
			}
			// and one whose directory is there is made there, at the old
			// root, while the move still waits (the copy starts once
			// nothing is packed there: none is under way meanwhile); else
			// the move and the pack each wait for the other for good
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
			// not served here as ordered now: asked again next round
			continue
		case e.inUse(kind, o.SourceID) || !e.due(&e.packs, o.ObjectID):
			continue
		}
		if o.Bytes != nil {
			if _, free, err := s.fs.Usage(ctx, s.decl.Root); err == nil && free-*o.Bytes < headroom(s, o.LeaveFree) {
				e.packProblem(o.ObjectID, "not packed", fmt.Errorf("%d bytes free on %s, %d to pack, %d to leave free", free, s.decl.ID, *o.Bytes, headroom(s, o.LeaveFree)))
				continue
			}
		}
		started := time.Now()
		pack := s.fs.Pack
		if o.Identity && !o.Transfer {
			pack = s.fs.Identify
		}
		res, err := pack(ctx, s.decl.Root, kind, o.SourceID, o.ObjectID)
		if err == nil {
			err = checkTransferPack(s, o, res)
		}
		if err == nil {
			err = e.Store.RecordPack(ctx, packMade(e.ID, o, res))
		}
		if errors.Is(err, errDirGone) {
			// nothing left to pack: abandoned (store.AbandonPack), asked no more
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
		e.Logger.Info("packed", "object_id", o.ObjectID, "kind", o.Kind, "source_id", o.SourceID, "files", res.files,
			"content_bytes", res.contentBytes, "pack_bytes", res.packBytes, "skipped", res.skipped, "seconds", time.Since(started).Seconds())
	}
}

// packImport packs an imported directory (store.ImportData) onto the store
// it was ordered packed on, once there is room there for all it holds.
// minHeadroom is the free space a pack or a fetch leaves on its store's
// filesystem when the store declares no reserve_free_bytes.
const minHeadroom = 1 << 30

// headroom is the free space a pack or a fetch must leave on its store's
// filesystem: what its order says (leave, the store's reserve and the room
// what runs there writes into, store/growth.go), at least the store's
// reserve_free_bytes, else minHeadroom. What else is on that filesystem (a
// running attempt's checkpoints, the system) must not find it full because
// Kairo packed or brought something there.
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
	size, err := s.fs.Size(ctx, o.Path)
	if err == nil {
		var free int64
		if _, free, err = s.fs.Usage(ctx, s.decl.Root); err == nil && free-size < headroom(s, o.LeaveFree) {
			err = fmt.Errorf("%d bytes free on %s, %d to pack, %d to leave free", free, s.decl.ID, size, headroom(s, o.LeaveFree))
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
		// nothing left to pack: abandoned (store.AbandonPack), asked no more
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

// packRunSnapshot packs the files of a running run's output directory
// changed since its previous snapshot (store/runsnapshots.go): while the run
// writes there, files still being written are packed from copies.
func (e *storeWorker) packRunSnapshot(ctx context.Context, o store.PackOrder, s servedStore, served bool) {
	if !served || !s.usable || s.decl.Root != o.Root || !e.due(&e.packs, o.ObjectID) {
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
	started := time.Now()
	res, err := s.fs.PackSince(ctx, s.decl.Root, kindOutput, store.RunOfSnapshot(o.SourceID), o.ObjectID, since)
	if err == nil {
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

// packMade is what is recorded of a pack (or an identity, o.Identity) made
// for an order.
func packMade(executorID string, o store.PackOrder, res packResult) store.PackMade {
	made := store.PackMade{ObjectID: o.ObjectID, ExecutorID: executorID, PackPath: res.packPath, ManifestPath: res.manifestPath,
		PackBytes: res.packBytes, ContentBytes: res.contentBytes, Files: res.files, Skipped: res.skipped,
		PackSHA256: res.packSHA256, ManifestSHA256: res.manifestHash}
	if o.Identity {
		made.Identity, made.Manifest = true, res.listBody
	}
	made.Transfer = o.Transfer
	made.File = res.file
	return made
}

// checkTransferPack checks that a pack made to bring temporal data to
// another node (o.Transfer) holds what its identity lists; one that does
// not is removed (the directory changed since it was identified: it is not
// brought).
func checkTransferPack(s servedStore, o store.PackOrder, res packResult) error {
	if !o.Transfer || res.manifestHash == o.ManifestSHA256 {
		return nil
	}
	_ = removePackOnly(s.fs, s.decl.Root, o.ObjectID)
	return fmt.Errorf("its files changed since it was identified (list sha256 %s, identity %s): not brought", res.manifestHash, o.ManifestSHA256)
}

// dropTransferPack removes the pack made to bring temporal data to another
// node once nothing waits for it there (o.Drop); its file list, the
// object's identity, stays. A run's output directory packed to move it
// (o.DropSource) is removed with it once it has landed where it went
// (store/outputlandings.go): the run's directory is that one now.
func (e *storeWorker) dropTransferPack(ctx context.Context, o store.PackOrder, s servedStore, served bool) {
	if !served || s.decl.Root != o.Root {
		return
	}
	if o.DropSource && (!validScratchID(o.SourceID) || e.inUse(kindOutput, o.SourceID)) {
		return // an attempt of the run runs here: asked again later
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

// nopWriteCloser is a Writer with a Close that does nothing.
type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }

// packProblem is roundProblem for packing.
func (e *storeWorker) packProblem(objectID, message string, err error) {
	e.mu.Lock()
	before := e.packs.problems[objectID]
	e.mu.Unlock()
	e.roundProblem(&e.packs, objectID, message, err)
	if objectID == "" {
		return
	}
	// the daemon is told when it changes, for kairo data list and the
	// wait of a task reading the object (issue #53)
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
