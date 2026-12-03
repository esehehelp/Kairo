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
)

// A store moved to another filesystem (another drive, another device: a
// rename cannot cross it) is copied there instead, in the background, by the
// executor serving it, once nothing uses it (as any move waits): its tree
// goes to <new root>.kairo-move-partial beside the new root (regular files
// with their contents, modes and mtimes, which later checks against packs
// compare; a file's other names (hard links, as raw views make) as links to
// its first copy, not copies of their own; directories; symbolic links as
// links, where the system lets one be made), is compared with the old (each
// regular file's path and size), and
// is renamed to the new root, on its own filesystem. The old root is left as
// it was, for its operator to remove (Kairo no longer uses it). A copy cut
// short is begun again.

// movePartialSuffix names the copy being made beside a moved store's new root.
const movePartialSuffix = ".kairo-move-partial"

// storeCopy is the background copy of a store being moved to another
// filesystem.
type storeCopy struct {
	from, to       string
	total, written atomic.Int64
	done           chan struct{}
	err            error
}

// storeCopies are the copies in progress, by store.
var storeCopies sync.Map

// renameStore renames a store's root (a variable for tests).
var renameStore = os.Rename

var storeCopied = func(string) {}

// copyStoreAcross is where the move of a store from from to to, which a
// rename cannot make (crossDevice), stands: done once the copy is at to,
// else why not yet.
func copyStoreAcross(storeID, from, to string) (done bool, problem string) {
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
			return true, ""
		default:
			return false, fmt.Sprintf("being copied from %s to %s (another filesystem): %d of %d MiB", from, to, c.written.Load()>>20, c.total.Load()>>20)
		}
	}
	c := fresh
	go func() {
		defer close(c.done)
		c.err = copyTree(from, partial, c)
	}()
	return false, fmt.Sprintf("being copied from %s to %s (another filesystem): begun", from, to)
}

// copyTree copies the tree at from to partial (made anew: a partial copy
// there from before is removed first, and only one this move made), then
// checks every regular file of from is at partial with its size.
func copyTree(from, partial string, c *storeCopy) error {
	if _, err := os.Lstat(partial); err == nil {
		marker, err := os.ReadFile(filepath.Join(partial, storeMoveMarker))
		if err != nil {
			return fmt.Errorf("%s is there and is no copy this move made: %w", partial, err)
		}
		mine, err := os.ReadFile(filepath.Join(from, storeMoveMarker))
		if err != nil || string(marker) != string(mine) {
			return fmt.Errorf("%s is there and is the copy of another move", partial)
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
	// the copy of each file with other names, by its identity
	linked := map[string]string{}
	err = filepath.WalkDir(from, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, p)
		if err != nil {
			return err
		}
		dst := filepath.Join(partial, rel)
		info, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			if err := os.MkdirAll(longPath(dst), 0o700); err != nil {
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
				// another name of a file copied already: a link to its copy
				// (a copy of its own where a link cannot be made)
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
			// a WSL symbolic link (Go takes it for an irregular file) as
			// the same link: a venv without its bin/python is broken
			if _, err := copyLXLink(longPath(p), longPath(dst)); err != nil {
				return fmt.Errorf("%s: %w", rel, err)
			}
		}
		// anything else (a socket, a pipe, a junction) holds nothing to copy
		return nil
	})
	if err != nil {
		return err
	}
	// directories' mtimes last, deepest first (their files changed them)
	sort.Slice(dirs, func(i, j int) bool { return len(dirs[i].path) > len(dirs[j].path) })
	for _, d := range dirs {
		if err := keepOwner(longPath(d.path), d.info); err != nil {
			return err
		}
		if err := os.Chmod(longPath(d.path), d.info.Mode().Perm()); err != nil {
			return err
		}
		_ = os.Chtimes(longPath(d.path), d.mtime, d.mtime)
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
		if rel == storeMoveMarker {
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
	// every regular file is there, with its size
	for rel, size := range files {
		info, err := os.Lstat(longPath(filepath.Join(partial, rel)))
		if err != nil || !info.Mode().IsRegular() || info.Size() != size {
			return fmt.Errorf("%s is not as copied (%v)", rel, err)
		}
	}
	return nil
}

// copyFile copies regular file src (as info said) to dst, synced, with its
// mode and mtime.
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
