package executor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"
)

const (
	scratchDirName    = "scratch"
	scratchMarkerName = ".kairo-scratch"
	outputDirName     = "outputs"
	outputMarkerName  = ".kairo-output"
	scratchListBatch  = 1024
)

var (
	errOutsideRoot     = errors.New("not a scratch directory of the store's root")
	errScratchLink     = errors.New("a link, mount point or non-directory where a plain directory must be")
	errRaced           = errors.New("changed while it was opened")
	errScratchMarker   = errors.New("scratch marker does not name the attempt")
	errScratchNotEmpty = errors.New("scratch directory holds more than its marker")
)

type dirKind struct{ dir, marker string }

var (
	kindScratch = dirKind{dir: scratchDirName, marker: scratchMarkerName}
	kindOutput  = dirKind{dir: outputDirName, marker: outputMarkerName}
)

type storeFS interface {
	Ensure(ctx context.Context, root, filesystem string, create bool) error
	Usage(ctx context.Context, root string) (total, free int64, err error)
	Place(ctx context.Context, root string) (string, error)
	List(ctx context.Context, root string) (ids, unread []string, err error)
	Create(ctx context.Context, root, attemptID string) (string, error)
	Remove(ctx context.Context, root, dir, attemptID string, onlyEmpty bool) error
	PackDir(ctx context.Context, root, dir, objectID string) (packResult, error)
	Identify(ctx context.Context, root string, kind dirKind, id, objectID string) (packResult, error)
	IdentifyDir(ctx context.Context, root, dir, objectID string) (packResult, error)
	PackSince(ctx context.Context, root string, kind dirKind, id, objectID string, since time.Time, previous []string) (packResult, error)
	Size(ctx context.Context, dir string) (int64, error)
	ListKind(ctx context.Context, root string, kind dirKind) (ids, unread []string, err error)
	CreateKind(ctx context.Context, root string, kind dirKind, id string) (string, error)
	RemoveKind(ctx context.Context, root string, kind dirKind, dir, id string, onlyEmpty bool) error
	Pack(ctx context.Context, root string, kind dirKind, id, objectID string) (packResult, error)
}

func scanScratch(ctx context.Context, sfs storeFS, root string) (map[string]int64, error) {
	ids, _, err := sfs.List(ctx, root)
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	for _, id := range ids {
		if size, err := sfs.Size(ctx, scratchPath(sfs, root, id)); err == nil {
			out[id] = size
		}
	}
	return out, nil
}

func scratchPath(sfs storeFS, root, id string) string { return kindPath(sfs, root, kindScratch, id) }

func kindPath(_ storeFS, root string, kind dirKind, id string) string {
	return filepath.Join(root, kind.dir, id)
}

func validScratchID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

type localStoreFS struct{}

func (localStoreFS) Ensure(_ context.Context, root, filesystem string, create bool) error {
	root = filepath.Clean(root)
	r, err := openDirPath(root, create)
	if !create && errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("root %s is not there (Kairo makes no durable store's root: one missing may be a disk not mounted): %w", root, err)
	}
	if err != nil {
		return err
	}
	r.Close()
	if err = checkResolvesTo(root); err != nil {
		return err
	}
	if err = checkFilesystemType(root); err != nil {
		return err
	}
	on, err := onFilesystem(root, filesystem)
	if err != nil {
		return fmt.Errorf("check that root %s is on %s: %w", root, filesystem, err)
	}
	if !on {
		return fmt.Errorf("root %s is not on filesystem %s", root, filesystem)
	}
	return probeWrite(root)
}

var probeCreate = func(r *os.Root, name string) (*os.File, error) {
	return r.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
}

const probeName = ".kairo-probe"

func probeWrite(root string) error {
	r, err := openDirPath(root, false)
	if err != nil {
		return err
	}
	defer r.Close()
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	name := probeName + "-" + hex.EncodeToString(nonce[:])
	f, err := probeCreate(r, name)
	if err == nil {
		_, err = f.Write([]byte{0})
		if err == nil {
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
	}
	if err == nil {
		err = r.Remove(name)
	}
	if err != nil {
		return fmt.Errorf("root %s cannot be written (its disk may be failing or gone): %w", root, err)
	}
	return nil
}

func (localStoreFS) Usage(_ context.Context, root string) (int64, int64, error) {
	return diskUsage(filepath.Clean(root))
}

func (localStoreFS) Place(_ context.Context, root string) (string, error) {
	return placeOf(filepath.Clean(root))
}

func (l localStoreFS) List(ctx context.Context, root string) ([]string, []string, error) {
	return l.ListKind(ctx, root, kindScratch)
}

func (localStoreFS) ListKind(ctx context.Context, root string, kind dirKind) ([]string, []string, error) {
	r, err := openDirPath(root, false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	defer r.Close()
	sr, err := openPlainDir(r, kind.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	defer sr.Close()
	names, err := readNames(ctx, sr)
	if err != nil {
		return nil, nil, err
	}
	var ids, unread []string
	now := time.Now()
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if !validScratchID(name) {
			removeOrphanMarker(sr, kind, name, now)
			continue
		}
		ar, err := openPlainDir(sr, name)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, errScratchLink) {
				unread = append(unread, name)
			}
			continue
		}
		ar.Close()
		id, err := readKindMarker(sr, kind, name)
		switch {
		case err == nil:
			if id == name {
				ids = append(ids, name)
			}
		case !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, errScratchMarker):
			unread = append(unread, name)
		}
	}
	return ids, unread, nil
}

func (l localStoreFS) Scan(ctx context.Context, root string) (map[string]int64, error) {
	return scanScratch(ctx, l, root)
}

func (l localStoreFS) Create(ctx context.Context, root, attemptID string) (string, error) {
	return l.CreateKind(ctx, root, kindScratch, attemptID)
}

func (localStoreFS) CreateKind(_ context.Context, root string, kind dirKind, attemptID string) (string, error) {
	if !validScratchID(attemptID) {
		return "", fmt.Errorf("%w: id %q", errOutsideRoot, attemptID)
	}
	root = filepath.Clean(root)
	r, err := openDirPath(root, true)
	if err != nil {
		return "", err
	}
	defer r.Close()
	if err = r.Mkdir(kind.dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", err
	}
	sr, err := openPlainDir(r, kind.dir)
	if err != nil {
		return "", err
	}
	defer sr.Close()
	if err = checkParentNotMounted(root, kind); err != nil {
		return "", err
	}
	dir := filepath.Join(root, kind.dir, attemptID)
	if err = sr.Mkdir(attemptID, 0o755); errors.Is(err, fs.ErrExist) {
		id, markerErr := readKindMarker(sr, kind, attemptID)
		if markerErr == nil && id == attemptID {
			return dir, nil
		}
		return "", err
	} else if err != nil {
		return "", err
	}
	ar, err := openPlainDir(sr, attemptID)
	if err != nil {
		_ = sr.Remove(attemptID)
		return "", err
	}
	if err = writeKindMarkers(sr, ar, kind, attemptID); err != nil {
		_ = ar.Remove(kind.marker)
		ar.Close()
		_ = sr.Remove(attemptID)
		return "", err
	}
	ar.Close()
	return dir, nil
}

func (localStoreFS) Remove(ctx context.Context, root, dir, attemptID string, onlyEmpty bool) error {
	return removeScratch(ctx, root, dir, attemptID, onlyEmpty)
}

func (localStoreFS) RemoveKind(ctx context.Context, root string, kind dirKind, dir, id string, onlyEmpty bool) error {
	return removeKindDir(ctx, root, kind, dir, id, onlyEmpty)
}

func (localStoreFS) Size(ctx context.Context, dir string) (int64, error) {
	dir = filepath.Clean(dir)
	r, err := openDirPath(dir, false)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		parent, name, regular, ferr := openFileParent(dir)
		if ferr != nil || !regular {
			if ferr == nil {
				parent.Close()
			}
			return 0, err
		}
		defer parent.Close()
		info, ferr := parent.Lstat(name)
		if ferr != nil {
			return 0, ferr
		}
		return info.Size(), nil
	}
	defer r.Close()
	mounts, err := mountsUnderFn(dir)
	if err != nil {
		return 0, err
	}
	return treeSize(ctx, r, dir, mounts)
}

func openDirPath(p string, create bool) (*os.Root, error) {
	p = filepath.Clean(p)
	if !filepath.IsAbs(p) {
		return nil, fmt.Errorf("%w: %s is not an absolute path", errOutsideRoot, p)
	}
	volume := filepath.VolumeName(p)
	r, err := os.OpenRoot(volume + string(filepath.Separator))
	if err != nil {
		return nil, err
	}
	rest := strings.Trim(p[len(volume):], string(filepath.Separator))
	if rest == "" {
		return r, nil
	}
	for _, name := range strings.Split(rest, string(filepath.Separator)) {
		if create {
			if err = r.Mkdir(name, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
				r.Close()
				return nil, fmt.Errorf("make %s: %w", p, err)
			}
		}
		next, err := openPlainDir(r, name)
		r.Close()
		if err != nil {
			return nil, err
		}
		r = next
	}
	return r, nil
}

func openPlainDir(parent *os.Root, name string) (*os.Root, error) {
	fi, err := parent.Lstat(name)
	if err != nil {
		return nil, err
	}
	if isLink(fi) || !fi.IsDir() {
		return nil, fmt.Errorf("%w: %s", errScratchLink, filepath.Join(parent.Name(), name))
	}
	sub, err := parent.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	opened, err := sub.Stat(".")
	if err != nil {
		sub.Close()
		return nil, err
	}
	if !os.SameFile(fi, opened) {
		sub.Close()
		return nil, fmt.Errorf("%w: %s", errRaced, filepath.Join(parent.Name(), name))
	}
	return sub, nil
}

func readMarker(dir *os.Root) (string, error) { return readMarkerOf(dir, scratchMarkerName) }

func readMarkerOf(dir *os.Root, marker string) (string, error) {
	fi, err := dir.Lstat(marker)
	if err != nil {
		return "", err
	}
	notMarker := fmt.Errorf("%w: %s is not a small regular file", errScratchMarker, filepath.Join(dir.Name(), marker))
	if isLink(fi) || !fi.Mode().IsRegular() || fi.Size() > 1024 {
		return "", notMarker
	}
	f, err := dir.OpenFile(marker, os.O_RDONLY|markerOpenFlags, 0)
	if err != nil {
		return "", err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(fi, opened) {
		return "", notMarker
	}
	body, err := io.ReadAll(io.LimitReader(f, 1024))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(body)), nil
}

func writeMarker(dir *os.Root, attemptID string) error {
	return writeMarkerOf(dir, scratchMarkerName, attemptID)
}

const markerTempInfix = ".tmp-"

func writeMarkerOf(dir *os.Root, marker, attemptID string) error {
	if _, err := dir.Lstat(marker); err == nil {
		return &fs.PathError{Op: "create", Path: marker, Err: fs.ErrExist}
	}
	var suffix [8]byte
	_, _ = rand.Read(suffix[:])
	tmp := marker + markerTempInfix + hex.EncodeToString(suffix[:])
	f, err := dir.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.WriteString(attemptID + "\n")
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	defer dir.Remove(tmp)
	if err != nil {
		return err
	}
	err = dir.Link(tmp, marker)
	if err == nil || errors.Is(err, fs.ErrExist) {
		return err
	}
	if _, lerr := dir.Lstat(marker); lerr == nil {
		return &fs.PathError{Op: "create", Path: marker, Err: fs.ErrExist}
	}
	return dir.Rename(tmp, marker)
}

func markerTemp(name string) bool { return strings.Contains(name, markerTempInfix) }

func readNames(ctx context.Context, dir *os.Root) ([]string, error) {
	f, err := dir.Open(".")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var names []string
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batch, err := f.Readdirnames(scratchListBatch)
		names = append(names, batch...)
		if errors.Is(err, io.EOF) || err == nil && len(batch) == 0 {
			slices.Sort(names)
			return names, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func samePath(a, b string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(a, b)
	}
	return a == b
}

func checkScratchParentNotMounted(root string) error { return checkParentNotMounted(root, kindScratch) }

func checkParentNotMounted(root string, kind dirKind) error {
	parent := filepath.Join(root, kind.dir)
	mounts, err := mountsUnderFn(parent)
	if err != nil {
		return err
	}
	for _, m := range mounts {
		if samePath(m, parent) {
			return fmt.Errorf("%w: %s is a mount point", errScratchLink, parent)
		}
	}
	return nil
}

func removeScratch(ctx context.Context, root, dir, attemptID string, onlyEmpty bool) error {
	return removeKindDir(ctx, root, kindScratch, dir, attemptID, onlyEmpty)
}

func removeKindDir(ctx context.Context, root string, kind dirKind, dir, attemptID string, onlyEmpty bool) error {
	if !validScratchID(attemptID) {
		return fmt.Errorf("%w: id %q", errOutsideRoot, attemptID)
	}
	root = filepath.Clean(root)
	if !filepath.IsAbs(root) {
		return fmt.Errorf("%w: root %s is not absolute", errOutsideRoot, root)
	}
	want := filepath.Join(root, kind.dir, attemptID)
	if dir == "" || !samePath(filepath.Clean(dir), want) {
		return fmt.Errorf("%w: %s is not %s", errOutsideRoot, dir, want)
	}
	r, err := openDirPath(root, false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer r.Close()
	sr, err := openPlainDir(r, kind.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer sr.Close()
	mounts, err := mountsUnderFn(filepath.Join(root, kind.dir))
	if err != nil {
		return err
	}
	for _, m := range mounts {
		if samePath(m, filepath.Join(root, kind.dir)) || samePath(m, want) || strings.HasPrefix(m, want+string(filepath.Separator)) {
			return fmt.Errorf("%w: %s is a mount point", errScratchLink, m)
		}
	}
	if fi, err := sr.Lstat(attemptID); err == nil && !isLink(fi) && fi.IsDir() && fi.Mode().Perm()&0o700 != 0o700 {
		_ = chmodDir(sr, attemptID, fi.Mode().Perm()|0o700)
	}
	if err := removeAside(ctx, sr, attemptID+deletingSuffix); err != nil {
		return err
	}
	ar, err := openPlainDir(sr, attemptID)
	if errors.Is(err, fs.ErrNotExist) {
		return removeOuterMarker(sr, kind, attemptID)
	}
	if err != nil {
		return err
	}
	closed := false
	closeAttempt := func() {
		if !closed {
			ar.Close()
			closed = true
		}
	}
	defer closeAttempt()
	id, markerErr := readKindMarker(sr, kind, attemptID)
	if markerErr != nil {
		if errors.Is(markerErr, fs.ErrNotExist) {
			names, err := readNames(ctx, ar)
			if err == nil && len(names) == 0 {
				closeAttempt()
				if err = sr.Remove(attemptID); err == nil || errors.Is(err, fs.ErrNotExist) {
					return nil
				}
			}
		}
		if errors.Is(markerErr, fs.ErrNotExist) || errors.Is(markerErr, errScratchMarker) {
			return fmt.Errorf("%w: %s: %v", errScratchMarker, want, markerErr)
		}
		return fmt.Errorf("read the marker of %s: %w", want, markerErr)
	}
	if id != attemptID {
		return fmt.Errorf("%w: %s names %q, not %q", errScratchMarker, want, id, attemptID)
	}
	if onlyEmpty {
		names, err := readNames(ctx, ar)
		if err != nil {
			return err
		}
		for _, name := range names {
			if name != kind.marker {
				return fmt.Errorf("%w: %s", errScratchNotEmpty, want)
			}
		}
	} else {
		closeAttempt()
		aside := attemptID + deletingSuffix
		if err = renameSettled(ctx, sr, attemptID, aside, nil); err != nil {
			return err
		}
		if err = removeAside(ctx, sr, aside); err != nil {
			return err
		}
		return removeOuterMarker(sr, kind, attemptID)
	}
	if err = ar.Remove(kind.marker); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	closeAttempt()
	if err = sr.Remove(attemptID); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return removeOuterMarker(sr, kind, attemptID)
}

const deletingSuffix = ".kairo-deleting"

func removeAside(ctx context.Context, parent *os.Root, name string) error {
	ar, err := openPlainDir(parent, name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	err = removeContents(ctx, ar, "")
	ar.Close()
	if err != nil {
		return err
	}
	if err = parent.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func removeContents(ctx context.Context, dir *os.Root, keep string) error {
	for {
		names, err := readBatch(dir)
		if err != nil {
			return err
		}
		left := 0
		for _, name := range names {
			if name == keep {
				continue
			}
			left++
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := dir.RemoveAll(name); err != nil {
				if !makeDirsWritable(ctx, dir, name) {
					return err
				}
				if err = dir.RemoveAll(name); err != nil {
					return err
				}
			}
		}
		if left == 0 {
			return nil
		}
	}
}

func readBatch(dir *os.Root) ([]string, error) {
	f, err := dir.Open(".")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	names, err := f.Readdirnames(scratchListBatch)
	if errors.Is(err, io.EOF) {
		return nil, nil
	}
	return names, err
}

func reservedWindowsPath(name string) bool {
	return runtime.GOOS == "windows" && fs.ValidPath(name) &&
		!strings.ContainsAny(name, "\\:?\x00") && !filepath.IsLocal(name)
}

func eachEntry(ctx context.Context, r *os.Root, name string, fn func(fs.FileInfo)) error {
	f, err := openTreeEntry(r, name, os.O_RDONLY)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		infos, err := f.Readdir(scratchListBatch)
		for _, info := range infos {
			fn(info)
		}
		if errors.Is(err, io.EOF) || err == nil && len(infos) == 0 {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func makeDirsWritable(ctx context.Context, dir *os.Root, name string) bool {
	fi, err := dir.Lstat(name)
	if err != nil || isLink(fi) || !fi.IsDir() {
		return false
	}
	changed := false
	pending := []string{filepath.ToSlash(name)}
	if perm := fi.Mode().Perm(); perm&0o700 != 0o700 {
		if chmodDir(dir, name, perm|0o700) != nil {
			return false
		}
		changed = true
	}
	for len(pending) != 0 && ctx.Err() == nil {
		p := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		_ = eachEntry(ctx, dir, filepath.FromSlash(p), func(info fs.FileInfo) {
			if isLink(info) || !info.IsDir() {
				return
			}
			child := path.Join(p, info.Name())
			if perm := info.Mode().Perm(); perm&0o700 != 0o700 {
				if chmodDir(dir, filepath.FromSlash(child), perm|0o700) != nil {
					return
				}
				changed = true
			}
			pending = append(pending, child)
		})
	}
	return changed
}

func treeSize(ctx context.Context, r *os.Root, root string, mounts []string) (int64, error) {
	mounted := map[string]bool{}
	for _, m := range mounts {
		mounted[filepath.Clean(m)] = true
	}
	var total int64
	pending := []string{"."}
	for len(pending) != 0 {
		name := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		err := eachEntry(ctx, r, filepath.FromSlash(name), func(info fs.FileInfo) {
			child := path.Join(name, info.Name())
			switch {
			case isLink(info):
			case info.IsDir():
				if !mounted[filepath.Join(root, filepath.FromSlash(child))] {
					pending = append(pending, child)
				}
			case info.Mode().IsRegular():
				total += info.Size()
			}
		})
		if err != nil {
			return 0, err
		}
	}
	return total, nil
}

func placesOverlap(a, b string) bool {
	under := func(p, q string) bool { return p == q || strings.HasPrefix(p, strings.TrimSuffix(q, "/")+"/") }
	return a != "" && b != "" && (under(a, b) || under(b, a))
}

var mountsUnderFn = mountsUnder
