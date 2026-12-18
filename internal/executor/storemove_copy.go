package executor

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"kairo/internal/machine"
)

const movePartialSuffix = ".kairo-move-partial"

type storeCopy struct {
	from, to       string
	total, written atomic.Int64
	done           chan struct{}
	err            error
}

var storeCopies sync.Map

var renameStore = os.Rename

var storeCopied = func(string) {}

func copyStoreAcross(decl machine.Store, from, to string) (done bool, problem string) {
	storeID := decl.ID
	partial := to + movePartialSuffix
	fresh := &storeCopy{from: from, to: to, done: make(chan struct{})}
	if v, loaded := storeCopies.LoadOrStore(storeID, fresh); loaded {
		c := v.(*storeCopy)
		select {
		case <-c.done:
			storeCopies.Delete(storeID)
			if c.err != nil {
				return false, fmt.Sprintf("being copied from %s to %s (another filesystem): %v; begun again at the next refresh", from, to, c.err)
			}
			if err := renameStore(partial, to); err != nil {
				return false, fmt.Sprintf("copied from %s to %s, but: %v", from, partial, err)
			}
			if err := syncDir(filepath.Dir(to)); err != nil {
				return false, fmt.Sprintf("copied from %s to %s, but the copy is not on disk yet: %v", from, to, err)
			}
			return true, ""
		default:
			return false, fmt.Sprintf("being copied from %s to %s (another filesystem): %d of %d MiB", from, to, c.written.Load()>>20, c.total.Load()>>20)
		}
	}
	c := fresh
	go func() {
		defer close(c.done)
		c.err = copyTree(decl, from, partial, c)
	}()
	return false, fmt.Sprintf("being copied from %s to %s (another filesystem): begun", from, to)
}

func copyTree(decl machine.Store, from, partial string, c *storeCopy) error {
	if fi, err := os.Lstat(partial); err == nil {
		if isLink(fi) || !fi.IsDir() {
			return fmt.Errorf("%s is there and is no copy this move made", partial)
		}
		r, err := openDirPath(partial, false)
		if err != nil {
			return fmt.Errorf("%s is there and is no copy this move made: %w", partial, err)
		}
		mine := hasMoveMarker(r, decl)
		r.Close()
		if !mine {
			return fmt.Errorf("%s is there and is no copy this move made", partial)
		}
		if err := os.RemoveAll(partial); err != nil {
			return err
		}
	}
	var total int64
	counted := map[string]bool{}
	err := filepath.WalkDir(from, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type().IsRegular() {
			info, err := d.Info()
			if err != nil {
				return err
			}
			if key, linked := fileIdentity(p, info); linked {
				if counted[key] {
					return nil
				}
				counted[key] = true
			}
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		return err
	}
	c.total.Store(total)
	type dirTime struct {
		path  string
		mtime time.Time
		info  fs.FileInfo
	}
	var dirs []dirTime
	files := map[string]int64{}
	mtimes := map[string]time.Time{}
	linked := map[string]string{}
	err = filepath.WalkDir(from, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, p)
		if err != nil {
			return err
		}
		if rel == storeMoveDone {
			if d.Type().IsRegular() {
				return nil
			}
			return fmt.Errorf("%s at the root is no file of Kairo's, and the move writes its own there", rel)
		}
		dst := filepath.Join(partial, rel)
		info, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			if err := os.Mkdir(longPath(dst), 0o700); errors.Is(err, fs.ErrExist) {
				return fmt.Errorf("%s: the name is taken in %s already (names that differ only in case?)", rel, partial)
			} else if err != nil {
				return err
			}
			dirs = append(dirs, dirTime{dst, info.ModTime(), info})
		case d.Type()&fs.ModeSymlink != 0:
			target, err := os.Readlink(longPath(p))
			if err != nil {
				return fmt.Errorf("%s: %w", rel, err)
			}
			if err := os.Symlink(target, longPath(dst)); err != nil {
				return fmt.Errorf("%s: a symbolic link cannot be made here: %w", rel, err)
			}
			if err := keepOwner(longPath(dst), info); err != nil {
				return fmt.Errorf("%s: %w", rel, err)
			}
		case d.Type().IsRegular():
			key, multi := fileIdentity(p, info)
			if first, ok := linked[key]; multi && ok {
				if err := os.Link(longPath(first), longPath(dst)); err == nil {
					files[rel], mtimes[rel] = info.Size(), info.ModTime()
					return nil
				}
			}
			if err := copyFile(p, dst, info, c); err != nil {
				return fmt.Errorf("%s: %w", rel, err)
			}
			if err := keepOwner(longPath(dst), info); err != nil {
				return fmt.Errorf("%s: %w", rel, err)
			}
			if multi {
				if _, ok := linked[key]; !ok {
					linked[key] = dst
				}
			}
			files[rel], mtimes[rel] = info.Size(), info.ModTime()
		case d.Type()&fs.ModeIrregular != 0:
			if copied, err := copyLXLink(longPath(p), longPath(dst)); err != nil {
				return fmt.Errorf("%s: %w", rel, err)
			} else if !copied {
				return fmt.Errorf("%s: a file of this kind (%v) cannot be copied", rel, d.Type())
			}
		default:
			return fmt.Errorf("%s: a file of this kind (%v) cannot be copied", rel, d.Type())
		}
		return nil
	})
	if err != nil {
		return err
	}
	sort.Slice(dirs, func(i, j int) bool { return len(dirs[i].path) > len(dirs[j].path) })
	settle := func(d dirTime) error {
		if err := keepOwner(longPath(d.path), d.info); err != nil {
			return err
		}
		if err := os.Chmod(longPath(d.path), d.info.Mode().Perm()); err != nil {
			return err
		}
		_ = os.Chtimes(longPath(d.path), d.mtime, d.mtime)
		return nil
	}
	var top *dirTime
	for i := range dirs {
		if dirs[i].path == partial {
			top = &dirs[i]
			continue
		}
		if err := settle(dirs[i]); err != nil {
			return err
		}
	}
	storeCopied(from)
	listed := 0
	err = filepath.WalkDir(from, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		rel, err := filepath.Rel(from, p)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if rel == storeMoveMarker || rel == storeMoveDone {
			return nil
		}
		size, copied := files[rel]
		if !copied || size != info.Size() || !mtimes[rel].Equal(info.ModTime()) {
			return fmt.Errorf("%s changed while the store was copied", rel)
		}
		listed++
		return nil
	})
	if err != nil {
		return err
	}
	expected := len(files)
	if _, ok := files[storeMoveMarker]; ok {
		expected--
	}
	if listed != expected {
		return fmt.Errorf("%d of the %d files copied are gone from %s since", expected-listed, expected, from)
	}
	for rel, size := range files {
		info, err := os.Lstat(longPath(filepath.Join(partial, rel)))
		if err != nil || !info.Mode().IsRegular() || info.Size() != size {
			return fmt.Errorf("%s is not as copied (%v)", rel, err)
		}
	}
	for _, d := range dirs {
		if d.path == partial {
			continue
		}
		if err := syncDir(longPath(d.path)); err != nil {
			return err
		}
	}
	r, err := openDirPath(partial, false)
	if err != nil {
		return err
	}
	err = writeRootFile(r, storeMoveDone, []byte(storeMoveMarkerBody(decl)))
	r.Close()
	if err != nil {
		return err
	}
	if top != nil {
		if err := settle(*top); err != nil {
			return err
		}
	}
	return syncDir(longPath(partial))
}

func copyFile(src, dst string, info fs.FileInfo, c *storeCopy) error {
	in, err := os.Open(longPath(src))
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(longPath(dst), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	n, err := io.CopyBuffer(out, io.LimitReader(in, info.Size()), make([]byte, 4<<20))
	c.written.Add(n)
	if err == nil && n != info.Size() {
		err = errors.New("changed while it was copied")
	}
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Chmod(longPath(dst), info.Mode().Perm()); err != nil {
		return err
	}
	return os.Chtimes(longPath(dst), info.ModTime(), info.ModTime())
}
