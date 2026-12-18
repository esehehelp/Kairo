package executor

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"kairo/internal/machine"
)

const (
	storeMoveMarker = ".kairo-store-move"
	storeMoveDone   = ".kairo-store-moved"
	storeMoveHeader = "kairo store move 1"
)

func storeMoveMarkerBody(decl machine.Store) string {
	return fmt.Sprintf("%s\nstore\t%s\nfrom\t%s\nto\t%s\n", storeMoveHeader, decl.ID, machine.StoreRootKey(decl.MovedFrom), machine.StoreRootKey(decl.Root))
}

func (e *storeWorker) moveStore(sfs storeFS, decl machine.Store) (moved bool, problem string) {
	from, to := filepath.Clean(decl.MovedFrom), filepath.Clean(decl.Root)
	switch r, err := openDirPath(to, false); {
	case err == nil:
		marked, done := hasMoveMarker(r, decl), hasMoveFile(r, storeMoveDone, decl)
		r.Close()
		switch {
		case marked && (done || absent(from)):
			return true, ""
		case marked:
			return false, fmt.Sprintf("being moved from %s, but %s holds this move's marker while %s is still there and no copy was finished there (a copy that stopped part way?)", from, to, from)
		}
		return false, fmt.Sprintf("being moved from %s, but %s is there already and was not moved there by Kairo (no marker of this move in it)", from, to)
	case !errors.Is(err, fs.ErrNotExist):
		return false, fmt.Sprintf("being moved from %s to %s: %v", from, to, err)
	}
	if decl.MoveWait != "" {
		return false, fmt.Sprintf("being moved from %s once nothing uses it there: %s", from, decl.MoveWait)
	}
	if decl.MoveIdentity != "" {
		if now, ok := dirIdentity(from); !ok || now != decl.MoveIdentity {
			return false, fmt.Sprintf("being moved from %s, but the directory there is not the one the store was last seen at (a disk not mounted?): it was %s, it is %q", from, decl.MoveIdentity, now)
		}
	}
	src, err := openDirPath(from, false)
	if err != nil {
		return false, fmt.Sprintf("being moved from %s: %v", from, err)
	}
	if !hasMoveMarker(src, decl) {
		err = writeRootFile(src, storeMoveMarker, []byte(storeMoveMarkerBody(decl)))
	}
	src.Close()
	if err != nil {
		return false, fmt.Sprintf("being moved from %s: its marker: %v", from, err)
	}
	parentDir := filepath.Dir(to)
	parent, err := openDirPath(parentDir, false)
	if err != nil {
		return false, fmt.Sprintf("being moved to %s: %v", to, err)
	}
	parent.Close()
	if decl.Filesystem != "" {
		if on, err := onFilesystem(parentDir, decl.Filesystem); err != nil {
			return false, fmt.Sprintf("being moved to %s: check that %s is on %s: %v", to, parentDir, decl.Filesystem, err)
		} else if !on {
			return false, fmt.Sprintf("being moved to %s, but %s is not on %s (its disk not mounted?)", to, parentDir, decl.Filesystem)
		}
	}
	if err = renameStore(from, to); crossDevice(err) {
		copied, problem := copyStoreAcross(decl, from, to)
		if !copied {
			return false, problem
		}
	} else if err != nil {
		return false, fmt.Sprintf("being moved from %s to %s: %v", from, to, err)
	} else if err = syncDirs(parentDir, filepath.Dir(from)); err != nil {
		return false, fmt.Sprintf("moved from %s to %s, but the move is not on disk yet: %v", from, to, err)
	}
	r, err := openDirPath(to, false)
	if err != nil {
		return false, fmt.Sprintf("moved from %s to %s, but: %v", from, to, err)
	}
	ok := hasMoveMarker(r, decl)
	r.Close()
	if !ok {
		return false, fmt.Sprintf("moved from %s to %s, but its marker is not there", from, to)
	}
	e.Logger.Info("store moved", "executor_id", e.ID, "store_id", decl.ID, "from", from, "to", to)
	return true, ""
}

func hasMoveMarker(root *os.Root, decl machine.Store) bool {
	return hasMoveFile(root, storeMoveMarker, decl)
}

func hasMoveFile(root *os.Root, name string, decl machine.Store) bool {
	body, ok := readMoveFile(root, name)
	return ok && body == storeMoveMarkerBody(decl)
}

func readMoveFile(root *os.Root, name string) (string, bool) {
	fi, err := root.Lstat(name)
	if err != nil || isLink(fi) || !fi.Mode().IsRegular() || fi.Size() > 4096 {
		return "", false
	}
	body, err := root.ReadFile(name)
	return string(body), err == nil
}

func absent(p string) bool {
	_, err := os.Lstat(p)
	return errors.Is(err, fs.ErrNotExist)
}

func syncDirs(dirs ...string) error {
	for _, d := range dirs {
		if err := syncDir(d); err != nil {
			return err
		}
	}
	return nil
}

func dropMoveMarker(root, storeID string) {
	r, err := openDirPath(filepath.Clean(root), false)
	if err != nil {
		return
	}
	defer r.Close()
	mine := storeMoveHeader + "\nstore\t" + storeID + "\n"
	for _, name := range []string{storeMoveMarker, storeMoveDone} {
		if body, ok := readMoveFile(r, name); ok && strings.HasPrefix(body, mine) {
			_ = r.Remove(name)
		}
	}
}
