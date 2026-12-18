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

const (
	landingPrefix = "land-"
	landedMarker  = ".kairo-landed"
)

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
	there, landed, err := landedThere(outs, o.RunID)
	outs.Close()
	if err != nil {
		return made, fmt.Errorf("%s: %w", made.Path, err)
	}
	switch {
	case there && landed == o.ObjectID:
		made.Bytes, err = s.fs.Size(ctx, made.Path)
		return made, err
	case there && e.inUse(kindOutput, o.RunID):
		return made, fmt.Errorf("%s, not landed from %s (%q), is in use here: not landed over", made.Path, o.ObjectID, landed)
	case there:
		if err = s.fs.RemoveKind(ctx, root, kindOutput, made.Path, o.RunID, false); err != nil {
			return made, fmt.Errorf("%s, not landed from %s (%q), not removed: %w", made.Path, o.ObjectID, landed, err)
		}
		e.Logger.Info("run's output directory not landed from this object removed, to land it again", "run_id", o.RunID, "object_id", o.ObjectID, "landed_from", landed, "path", made.Path)
	}
	if o.Empty {
		if made.Path, err = s.fs.CreateKind(ctx, root, kindOutput, o.RunID); err != nil {
			return made, err
		}
		ar, err := openDirPath(made.Path, false)
		if err != nil {
			return made, err
		}
		defer ar.Close()
		if err = writeMarkerOf(ar, landedMarker, o.ObjectID); err != nil && !errors.Is(err, fs.ErrExist) {
			return made, err
		}
		return made, nil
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
	chained := o.PresentListed || len(o.Chain) != 0
	removeChainParts(dir, o)
	needed := fetchBytesNeeded(o) + chainBytesNeeded(o)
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
	dirPath := filepath.Join(root, inputsDirName)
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
	if chained {
		err = e.unpackChain(ctx, o, served, dir, dirPath, into, packName, true, &skipped)
	} else {
		made.Bytes, err = e.unpackFetched(ctx, copyOrder, served, dir, dirPath, o.ObjectID+packSuffix, packName, into, unpackOpts{links: true, skipped: &skipped})
	}
	if err == nil {
		err = dropArchivedMarkers(into)
	}
	if err == nil {
		err = writeMarkerOf(into, kindOutput.marker, o.RunID)
	}
	if err == nil {
		err = writeMarkerOf(into, landedMarker, o.ObjectID)
	}
	into.Close()
	if err == nil && len(skipped) != 0 {
		err = fmt.Errorf("%w: %s", errLinkNotMade, strings.Join(skipped, ", "))
	}
	if err == nil && chained {
		made.Bytes, err = s.fs.Size(ctx, filepath.Join(dirPath, unpacking))
	}
	if err != nil {
		_ = dir.RemoveAll(unpacking)
		if errors.Is(err, errCopyMismatch) {
			removeChainParts(dir, o)
		}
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
	removeChainParts(dir, o)
	e.forgetOutputSize(o.RunID)
	return made, nil
}

func landedThere(outs *os.Root, runID string) (bool, string, error) {
	fi, err := outs.Lstat(runID)
	if errors.Is(err, fs.ErrNotExist) {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	if !fi.IsDir() || isLink(fi) {
		return false, "", errors.New("something other than a directory is there")
	}
	if named, err := readKindMarker(outs, kindOutput, runID); err != nil || named != runID {
		return false, "", fmt.Errorf("%w: a directory not the run's is there (%v)", errScratchMarker, err)
	}
	ar, err := openPlainDir(outs, runID)
	if err != nil {
		return false, "", err
	}
	defer ar.Close()
	landed, err := readMarkerOf(ar, landedMarker)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, "", err
	}
	return true, landed, nil
}

func dropArchivedMarkers(into *os.Root) error {
	for _, name := range []string{kindOutput.marker, landedMarker} {
		if err := into.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("the %s the pack brought: %w", name, err)
		}
	}
	return nil
}
