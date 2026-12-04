package executor

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"kairo/internal/machine"
)

const (
	storeMoveMarker = ".kairo-store-move"
	storeMoveHeader = "kairo store move 1"
)

func storeMoveMarkerBody(decl machine.Store) string {
	return fmt.Sprintf("%s\nstore\t%s\nfrom\t%s\nto\t%s\n", storeMoveHeader, decl.ID, machine.StoreRootKey(decl.MovedFrom), machine.StoreRootKey(decl.Root))
}

func (e *storeWorker) moveStore(sfs storeFS, decl machine.Store) (moved bool, problem string) {
	from, to := filepath.Clean(decl.MovedFrom), filepath.Clean(decl.Root)
	switch r, err := openDirPath(to, false); {
	case err == nil:
		ok := hasMoveMarker(r, decl)
		r.Close()
		if ok {
			return true, ""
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
	parent, err := openDirPath(filepath.Dir(to), false)
	if err != nil {
		return false, fmt.Sprintf("being moved to %s: %v", to, err)
	}
	parent.Close()
	if err = renameStore(from, to); crossDevice(err) {
		copied, problem := copyStoreAcross(decl.ID, from, to)
		if !copied {
			return false, problem
		}
	} else if err != nil {
		return false, fmt.Sprintf("being moved from %s to %s: %v", from, to, err)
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
	fi, err := root.Lstat(storeMoveMarker)
	if err != nil || isLink(fi) || !fi.Mode().IsRegular() || fi.Size() > 4096 {
		return false
	}
	body, err := root.ReadFile(storeMoveMarker)
	return err == nil && string(body) == storeMoveMarkerBody(decl)
}

func dropMoveMarker(root string) {
	r, err := openDirPath(filepath.Clean(root), false)
	if err != nil {
		return
	}
	defer r.Close()
	if fi, err := r.Lstat(storeMoveMarker); err == nil && fi.Mode().IsRegular() {
		_ = r.Remove(storeMoveMarker)
	}
}
