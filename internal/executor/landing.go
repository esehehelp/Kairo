package executor

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store"
)

const landingPrefix = "land-"

func (e *storeWorker) landOne(ctx context.Context, s servedStore, o store.FetchOrder, served map[string]servedStore) (store.FetchMade, error) {
	made := store.FetchMade{ObjectID: o.ObjectID, StoreID: o.StoreID, ExecutorID: e.ID, RunID: o.RunID}
	if !validScratchID(o.ObjectID) || !validScratchID(o.RunID) || o.Source.Month != "" && !machine.ValidMonth(o.Source.Month) {
		return made, fmt.Errorf("%w: object %q, run %q, month %q", errOutsideRoot, o.ObjectID, o.RunID, o.Source.Month)
	}
	root := filepath.Clean(s.decl.Root)
	made.Path = kindPath(s.fs, root, kindOutput, o.RunID)
	r, err := openDirPath(root, false)
	if err != nil {
		return made, err
	}
	defer r.Close()
	outs, err := openMade(r, kindOutput.dir)
	if err != nil {
		return made, err
	}
	there, err := landedThere(outs, o.RunID)
	outs.Close()
	if err != nil {
		return made, fmt.Errorf("%s: %w", made.Path, err)
	}
	if there {
		made.Bytes, err = s.fs.Size(ctx, made.Path)
		return made, err
	}
	if o.Empty {
		made.Path, err = s.fs.CreateKind(ctx, root, kindOutput, o.RunID)
		return made, err
	}
	if err = checkParentNotMounted(root, kindOutput); err != nil {
		return made, err
	}
	dir, err := openMade(r, inputsDirName)
	if err != nil {
		return made, err
	}
	defer dir.Close()
	name := landingPrefix + o.RunID
	packName, listName := name+packSuffix, name+packSuffix+manifestSuffix
	needed := fetchBytesNeeded(dir, packName, o)
	release, err := e.claimRoom(ctx, s, needed, o.LeaveFree)
	if err != nil {
		var short *roomShort
		if errors.As(err, &short) {
			return made, &fetchNoRoom{store: short.store, free: short.free - short.held, need: short.need, leave: short.leave}
		}
		return made, err
	}
	defer release()
	copyOrder := store.CopyOrder{ObjectID: o.ObjectID, PackBytes: o.PackBytes, PackSHA256: o.PackSHA256, ManifestSHA256: o.ManifestSHA256, Source: o.Source}
	if err = e.fetchAs(ctx, copyOrder, served, dir, o.ObjectID+packSuffix, o.ObjectID+packSuffix+manifestSuffix, packName, listName); err != nil {
		return made, err
	}
	dirPath := filepath.Join(root, inputsDirName)
	listSHA, _, _, err := hashUncachedFile(dir, listName+partialSuffix, filepath.Join(dirPath, listName+partialSuffix))
	if err != nil {
		return made, err
	}
	packSHA, packBytes, _, err := hashUncachedFile(dir, packName+partialSuffix, filepath.Join(dirPath, packName+partialSuffix))
	if err != nil {
		return made, err
	}
	if packSHA != o.PackSHA256 || packBytes != o.PackBytes || listSHA != o.ManifestSHA256 {
		_ = dir.Remove(packName + partialSuffix)
		_ = dir.Remove(listName + partialSuffix)
		return made, fmt.Errorf("%w: %d bytes, sha256 %s (list %s); the pack has %d bytes, sha256 %s (list %s)",
			errCopyMismatch, packBytes, packSHA, listSHA, o.PackBytes, o.PackSHA256, o.ManifestSHA256)
	}
	unpacking := name + partialSuffix
	if err = dir.RemoveAll(unpacking); err != nil {
		return made, err
	}
	if err = dir.Mkdir(unpacking, 0o755); err != nil {
		return made, err
	}
	into, err := openPlainDir(dir, unpacking)
	if err != nil {
		return made, err
	}
	var skipped []string
	made.Bytes, err = unpackChecked(ctx, dir, packName+partialSuffix, listName+partialSuffix, into, false, true, &skipped)
	if err == nil {
		err = writeMarkerOf(into, kindOutput.marker, o.RunID)
	}
	into.Close()
	if err == nil && len(skipped) != 0 {
		err = fmt.Errorf("%w: %s", errLinkNotMade, strings.Join(skipped, ", "))
	}
	if err != nil {
		_ = dir.RemoveAll(unpacking)
		return made, err
	}
	if err = renameSettled(ctx, r, filepath.Join(inputsDirName, unpacking), filepath.Join(kindOutput.dir, o.RunID), nil); err != nil {
		return made, err
	}
	outs, err = openPlainDir(r, kindOutput.dir)
	if err != nil {
		return made, err
	}
	err = writeOuterMarker(outs, kindOutput, o.RunID)
	outs.Close()
	if err != nil {
		return made, err
	}
	_ = dir.Remove(packName + partialSuffix)
	_ = dir.Remove(listName + partialSuffix)
	e.forgetOutputSize(o.RunID)
	return made, nil
}

func landedThere(outs *os.Root, runID string) (bool, error) {
	fi, err := outs.Lstat(runID)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !fi.IsDir() || isLink(fi) {
		return false, errors.New("something other than a directory is there")
	}
	if named, err := readKindMarker(outs, kindOutput, runID); err != nil || named != runID {
		return false, fmt.Errorf("%w: a directory not the run's is there (%v)", errScratchMarker, err)
	}
	return true, nil
}
