package executor

import (
	"archive/tar"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"

	"kairo/internal/sourcesnap"
	"kairo/internal/store"
)

const sourcesDirName = "sources"

type SourcePack struct {
	ID           string
	PackPath     string
	ListPath     string
	List         string
	PackBytes    int64
	PackSHA256   string
	ListSHA256   string
	Files        int64
	ContentBytes int64
	Skipped      int64
}

func PackSource(ctx context.Context, root string, paths, exclude []string, dir string) (SourcePack, error) {
	var sp SourcePack
	for _, pattern := range exclude {
		if _, err := path.Match(pattern, ""); err != nil {
			return sp, fmt.Errorf("exclude %q: %w", pattern, err)
		}
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return sp, err
	}
	defer r.Close()
	type file struct {
		rel  string
		info fs.FileInfo
	}
	var files []file
	seen := map[string]bool{}
	var add func(rel string) error
	add = func(rel string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if sourceExcluded(rel, exclude) || seen[rel] {
			return nil
		}
		info, err := r.Lstat(filepath.FromSlash(rel))
		if err != nil {
			return err
		}
		switch {
		case isLink(info):
			sp.Skipped++
		case info.Mode().IsRegular():
			if !utf8.ValidString(rel) {
				return fmt.Errorf("%w: %q", errPackName, rel)
			}
			seen[rel] = true
			files = append(files, file{rel, info})
		case info.IsDir():
			var entries []fs.FileInfo
			if err := eachEntry(ctx, r, filepath.FromSlash(rel), func(info fs.FileInfo) { entries = append(entries, info) }); err != nil {
				return err
			}
			for _, e := range entries {
				if err := add(path.Join(rel, e.Name())); err != nil {
					return err
				}
			}
		default:
			sp.Skipped++
		}
		return nil
	}
	for _, p := range paths {
		rel := path.Clean(filepath.ToSlash(p))
		if rel == "." || rel == ".." || strings.HasPrefix(rel, "../") || path.IsAbs(rel) {
			return sp, fmt.Errorf("path %q is not under the source's root", p)
		}
		if err := add(rel); err != nil {
			return sp, fmt.Errorf("%s: %w", p, err)
		}
	}
	if len(files) == 0 {
		return sp, errors.New("nothing to snapshot: the paths hold no regular file")
	}
	sort.Slice(files, func(i, j int) bool { return files[i].rel < files[j].rel })
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return sp, err
	}
	tmp, err := os.CreateTemp(dir, "snapshot-*.tar.zst")
	if err != nil {
		return sp, err
	}
	defer func() {
		tmp.Close()
		_ = os.Remove(tmp.Name())
	}()
	packHash, counted := sha256.New(), &countWriter{}
	zw, err := zstd.NewWriter(io.MultiWriter(tmp, packHash, counted), zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
	if err != nil {
		return sp, err
	}
	tw := tar.NewWriter(zw)
	var list strings.Builder
	list.WriteString(manifestHeader + "\n")
	stable := stableFileIDs(root)
	for _, f := range files {
		line, size, err := packFile(r, tw, f.rel, f.info, stable)
		if err != nil {
			return sp, err
		}
		list.WriteString(line + "\n")
		sp.Files++
		sp.ContentBytes += size
	}
	if err := tw.Close(); err != nil {
		return sp, err
	}
	if err := zw.Close(); err != nil {
		return sp, err
	}
	if err := tmp.Close(); err != nil {
		return sp, err
	}
	sp.List = list.String()
	if sp.ID, err = sourcesnap.ID(sp.List); err != nil {
		return sp, err
	}
	sp.PackBytes, sp.PackSHA256 = counted.n, hex.EncodeToString(packHash.Sum(nil))
	listHash := sha256.Sum256([]byte(sp.List))
	sp.ListSHA256 = hex.EncodeToString(listHash[:])
	sp.PackPath = filepath.Join(dir, sp.ID+packSuffix)
	sp.ListPath = sp.PackPath + manifestSuffix
	if err := os.WriteFile(sp.ListPath, []byte(sp.List), 0o644); err != nil {
		return sp, err
	}
	if err := os.Rename(tmp.Name(), sp.PackPath); err != nil {
		return sp, err
	}
	return sp, nil
}

func sourceExcluded(rel string, exclude []string) bool {
	for _, pattern := range exclude {
		if strings.Contains(pattern, "/") {
			if ok, _ := path.Match(pattern, rel); ok {
				return true
			}
			continue
		}
		for _, element := range strings.Split(rel, "/") {
			if ok, _ := path.Match(pattern, element); ok {
				return true
			}
		}
	}
	return false
}

type SourceFetcher interface {
	FetchSource(ctx context.Context, id, file string, w io.Writer) error
}

func (e *storeWorker) sourceStore(storeID ...string) *servedStore {
	var s *servedStore
	for _, served := range e.servedStores() {
		if served.usable && served.decl.Class == "volatile" {
			if len(storeID) > 0 && storeID[0] != "" && served.decl.ID == storeID[0] {
				return &served
			}
			if s == nil {
				s = &served
			}
		}
	}
	return s
}

func (e *storeWorker) ensureSource(ctx context.Context, src *store.LaunchSource, storeID ...string) (string, error) {
	fetch, ok := e.Store.(SourceFetcher)
	if !ok {
		return "", errors.New("this executor cannot fetch code snapshots")
	}
	if !sourcesnap.ValidID(src.ID) {
		return "", fmt.Errorf("%q is not a snapshot id", src.ID)
	}
	s := e.sourceStore(storeID...)
	if s == nil {
		return "", errors.New("no usable volatile store to unpack the code snapshot on")
	}
	if _, ok := s.fs.(localStoreFS); !ok {
		return "", errors.New("code snapshots are unpacked on a local store only")
	}
	base := filepath.Join(s.decl.Root, sourcesDirName)
	final := filepath.Join(base, src.ID)
	unlock, err := lockSourceDir(ctx, final)
	if err != nil {
		return "", err
	}
	defer unlock()
	dir, err := openSourcesDir(s.decl.Root, true)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	here, changes, err := checkUnpacked(dir, src.ID)
	if err != nil {
		return "", fmt.Errorf("check the unpacked snapshot: %w", err)
	}
	if here && len(changes) == 0 {
		markSourceUsed(dir, src.ID)
		return final, nil
	}
	if here {
		aside := fmt.Sprintf("%s%s%d", src.ID, changedInfix, time.Now().UnixNano())
		if err := renameSettled(ctx, dir, src.ID, aside, nil); err != nil {
			return "", fmt.Errorf("the unpacked snapshot was changed in place (%s) and cannot be set aside: %w", strings.Join(changes, ", "), err)
		}
		_ = dir.Remove(src.ID + stateSuffix)
		e.Logger.Warn("code snapshot was changed in place: set aside, unpacked again", "source_id", src.ID, "set_aside", filepath.Join(base, aside), "changes", strings.Join(changes, ", "))
	}
	release, err := e.claimRoom(ctx, *s, sourceUnpackFactor*max(src.PackBytes, 0), 0)
	if err != nil {
		return "", err
	}
	defer release()
	token := make([]byte, 6)
	if _, err := rand.Read(token); err != nil {
		return "", err
	}
	tmp := src.ID + "." + hex.EncodeToString(token)
	packName, listName, partial, statePartial := tmp+packSuffix+partialSuffix, tmp+packSuffix+manifestSuffix+partialSuffix, tmp+partialSuffix, tmp+stateSuffix+partialSuffix
	defer func() {
		_ = dir.Remove(packName)
		_ = dir.Remove(listName)
		_ = dir.Remove(statePartial)
		removeUnpacked(dir, partial)
	}()
	for _, f := range []struct {
		name, file, sha string
		bytes           int64
	}{{listName, "list", src.ListSHA256, -1}, {packName, "pack", src.PackSHA256, src.PackBytes}} {
		w, err := dir.OpenFile(f.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return "", err
		}
		h, counted := sha256.New(), &countWriter{}
		err = fetch.FetchSource(ctx, src.ID, f.file, io.MultiWriter(w, h, counted))
		if err == nil {
			err = w.Sync()
		}
		if closeErr := w.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return "", fmt.Errorf("fetch the snapshot's %s: %w", f.file, err)
		}
		if got := hex.EncodeToString(h.Sum(nil)); got != f.sha || f.bytes >= 0 && counted.n != f.bytes {
			return "", fmt.Errorf("%w: the snapshot's %s is %d bytes, sha256 %s; recorded %d bytes, sha256 %s", errInputMismatch, f.file, counted.n, got, f.bytes, f.sha)
		}
	}
	if err := dir.Mkdir(partial, 0o755); err != nil {
		return "", err
	}
	into, err := dir.OpenRoot(partial)
	if err != nil {
		return "", err
	}
	var skipped []string
	_, err = unpackChecked(ctx, dir, packName, listName, into, true, false, &skipped)
	if err == nil {
		err = makeReadOnly(into)
	}
	var state string
	if err == nil {
		state, err = treeState(into)
	}
	into.Close()
	if err != nil {
		return "", fmt.Errorf("unpack the snapshot: %w", err)
	}
	if err := writeRootFile(dir, statePartial, []byte(state)); err != nil {
		return "", err
	}
	if err := renameSettled(ctx, dir, statePartial, src.ID+stateSuffix, nil); err != nil {
		return "", err
	}
	there := func() bool {
		here, changes, err := checkUnpacked(dir, src.ID)
		return err == nil && here && len(changes) == 0
	}
	if err := renameSettled(ctx, dir, partial, src.ID, there); err != nil {
		if there() {
			markSourceUsed(dir, src.ID)
			return final, nil
		}
		if _, statErr := dir.Lstat(src.ID); errors.Is(statErr, fs.ErrNotExist) {
			_ = dir.Remove(src.ID + stateSuffix)
		}
		return "", err
	}
	if len(skipped) != 0 {
		e.Logger.Warn("code snapshot entries not made: symbolic links, reserved Windows names", "source_id", src.ID, "paths", skipped)
	}
	e.Logger.Info("code snapshot brought", "source_id", src.ID, "path", final)
	return final, nil
}

const (
	stateSuffix  = ".state"
	changedInfix = ".changed-"
	stateHeader  = "kairo source state 1"
)

func openSourcesDir(root string, create bool) (*os.Root, error) {
	r, err := openDirPath(root, false)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if create {
		if err := r.Mkdir(sourcesDirName, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
	}
	return openPlainDir(r, sourcesDirName)
}

var sourceDirLocks sync.Map

func lockSourceDir(ctx context.Context, path string) (unlock func(), err error) {
	m, _ := sourceDirLocks.LoadOrStore(path, make(chan struct{}, 1))
	busy := m.(chan struct{})
	select {
	case busy <- struct{}{}:
		return func() { <-busy }, nil
	case <-ctx.Done():
		return func() {}, ctx.Err()
	}
}

func markSourceUsed(dir *os.Root, id string) {
	now := time.Now()
	_ = dir.Chtimes(id+stateSuffix, now, now)
}

func makeReadOnly(r *os.Root) error {
	var dirs []string
	err := fs.WalkDir(r.FS(), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			dirs = append(dirs, name)
			return nil
		case info.Mode().IsRegular():
			return r.Chmod(filepath.FromSlash(name), info.Mode().Perm()&^0o222)
		default:
			return fmt.Errorf("%w: %s is neither a directory nor a regular file", errInputMismatch, name)
		}
	})
	if err != nil || runtime.GOOS == "windows" {
		return err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := r.Chmod(filepath.FromSlash(dirs[i]), 0o555); err != nil {
			return err
		}
	}
	return nil
}

func removeUnpacked(dir *os.Root, name string) {
	if runtime.GOOS != "windows" {
		if r, err := openPlainDir(dir, name); err == nil {
			_ = fs.WalkDir(r.FS(), ".", func(p string, d fs.DirEntry, err error) error {
				if err != nil || !d.IsDir() {
					return nil
				}
				if info, err := d.Info(); err == nil {
					_ = r.Chmod(filepath.FromSlash(p), info.Mode().Perm()|0o700)
				}
				return nil
			})
			r.Close()
		}
	}
	_ = dir.RemoveAll(name)
}

func treeState(r *os.Root) (string, error) {
	var b strings.Builder
	b.WriteString(stateHeader + "\n")
	err := fs.WalkDir(r.FS(), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if name == "." {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			fmt.Fprintf(&b, "d\t%s\n", escapeListPath(name))
		case info.Mode().IsRegular():
			fmt.Fprintf(&b, "f\t%s\t%d\t%d\t%o\n", escapeListPath(name), info.Size(), info.ModTime().UnixNano(), info.Mode().Perm())
		default:
			fmt.Fprintf(&b, "?\t%s\t%s\n", escapeListPath(name), info.Mode().Type())
		}
		return nil
	})
	return b.String(), err
}

func checkUnpacked(dir *os.Root, id string) (here bool, changes []string, err error) {
	info, err := dir.Lstat(id)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil, nil
	}
	if err != nil {
		return false, nil, err
	}
	if !info.IsDir() || isLink(info) {
		return true, []string{"not a directory"}, nil
	}
	want, err := dir.ReadFile(id + stateSuffix)
	if errors.Is(err, fs.ErrNotExist) {
		return true, []string{"no record of how it was unpacked"}, nil
	}
	if err != nil {
		return true, nil, err
	}
	r, err := dir.OpenRoot(id)
	if err != nil {
		return true, nil, err
	}
	got, err := treeState(r)
	r.Close()
	if err != nil {
		return true, nil, err
	}
	if got == string(want) {
		return true, nil, nil
	}
	return true, stateChanges(string(want), got, 5), nil
}

func stateChanges(want, got string, max int) []string {
	entries := func(state string) map[string]string {
		m := map[string]string{}
		lines := strings.Split(strings.TrimSuffix(state, "\n"), "\n")
		for _, line := range lines[min(1, len(lines)):] {
			kind, rest, _ := strings.Cut(line, "\t")
			name, attrs, _ := strings.Cut(rest, "\t")
			m[name] = kind + "\t" + attrs
		}
		return m
	}
	w, g := entries(want), entries(got)
	var all []string
	for name, attrs := range g {
		if old, ok := w[name]; !ok {
			all = append(all, "added "+name)
		} else if old != attrs {
			all = append(all, "changed "+name)
		}
	}
	for name := range w {
		if _, ok := g[name]; !ok {
			all = append(all, "removed "+name)
		}
	}
	if len(all) == 0 {
		all = append(all, "record differs")
	}
	sort.Strings(all)
	if len(all) > max {
		all = append(all[:max], fmt.Sprintf("%d more", len(all)-max))
	}
	return all
}

func writeRootFile(dir *os.Root, name string, body []byte) error {
	f, err := dir.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(body)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

type SourceKeeper interface {
	SourcesInUse(ctx context.Context, executorID string) ([]string, error)
}

var _ SourceKeeper = (*store.Store)(nil)

const (
	sourceCleanInterval = time.Hour
	sourceCleanTimeout  = time.Hour
	sourceKeep          = 3 * 24 * time.Hour
	sourceAsideKeep     = time.Hour
	sourcePartialKeep   = 24 * time.Hour
)

func (e *storeWorker) makeSourceCleanups() {
	e.startRound(&e.sourceCleanups, sourceCleanInterval, sourceCleanTimeout, e.cleanSources)
}

func (e *storeWorker) cleanSources(ctx context.Context) {
	keeper, ok := e.Store.(SourceKeeper)
	if !ok {
		return
	}
	ids, err := keeper.SourcesInUse(ctx, e.ID)
	if err != nil {
		e.roundProblem(&e.sourceCleanups, "", "code snapshots in use not read", err)
		return
	}
	e.roundProblem(&e.sourceCleanups, "", "", nil)
	inUse := make(map[string]bool, len(ids))
	for _, id := range ids {
		inUse[id] = true
	}
	for _, s := range e.servedStores() {
		if _, local := s.fs.(localStoreFS); !s.usable || s.decl.Class != "volatile" || !local {
			continue
		}
		e.cleanSourcesIn(s.decl.Root, inUse, time.Now())
	}
}

func (e *storeWorker) cleanSourcesIn(root string, inUse map[string]bool, now time.Time) {
	base := filepath.Join(root, sourcesDirName)
	dir, err := openSourcesDir(root, false)
	if errors.Is(err, fs.ErrNotExist) {
		e.roundProblem(&e.sourceCleanups, base, "", nil)
		return
	}
	if err != nil {
		e.roundProblem(&e.sourceCleanups, base, "code snapshots not cleaned up", err)
		return
	}
	defer dir.Close()
	entries, err := fs.ReadDir(dir.FS(), ".")
	if err != nil {
		e.roundProblem(&e.sourceCleanups, base, "code snapshots not listed", err)
		return
	}
	e.roundProblem(&e.sourceCleanups, base, "", nil)
	idLen := len("src_") + 32
	for _, entry := range entries {
		name := entry.Name()
		if len(name) < idLen || !sourcesnap.ValidID(name[:idLen]) || entry.Type()&fs.ModeSymlink != 0 {
			continue
		}
		id, rest := name[:idLen], name[idLen:]
		info, err := entry.Info()
		if err != nil {
			continue
		}
		removed := ""
		switch {
		case rest == "" && entry.IsDir():
			if inUse[id] {
				continue
			}
			unlock, _ := lockSourceDir(context.Background(), filepath.Join(base, id))
			used := info.ModTime()
			if state, err := dir.Lstat(id + stateSuffix); err == nil {
				used = state.ModTime()
			}
			if now.Sub(used) >= sourceKeep {
				_ = dir.Remove(id + stateSuffix)
				removeUnpacked(dir, id)
				removed = "unpacked code snapshot removed: not used"
			}
			unlock()
		case rest == stateSuffix:
			if _, err := dir.Lstat(id); errors.Is(err, fs.ErrNotExist) && !inUse[id] && now.Sub(info.ModTime()) >= sourcePartialKeep {
				_ = dir.Remove(name)
			}
		case strings.HasPrefix(rest, changedInfix) && entry.IsDir():
			at, err := strconv.ParseInt(rest[len(changedInfix):], 10, 64)
			if err != nil || inUse[id] || now.Sub(time.Unix(0, at)) < sourceAsideKeep {
				continue
			}
			removeUnpacked(dir, name)
			removed = "code snapshot set aside as changed removed"
		case strings.HasSuffix(rest, partialSuffix):
			if now.Sub(info.ModTime()) < sourcePartialKeep {
				continue
			}
			if entry.IsDir() {
				removeUnpacked(dir, name)
			} else {
				_ = dir.Remove(name)
			}
		}
		if removed == "" {
			continue
		}
		if _, err := dir.Lstat(name); err == nil {
			e.roundProblem(&e.sourceCleanups, name, "code snapshot not removed", errors.New("still there"))
			continue
		}
		e.roundProblem(&e.sourceCleanups, name, "", nil)
		e.Logger.Info(removed, "source_id", id, "path", filepath.Join(base, name))
	}
}
