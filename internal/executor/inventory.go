package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
)

const (
	inventoryEvery        = time.Hour
	inventoryRoundTimeout = 30 * time.Minute
	adoptBatch            = 200
)

func (e *storeWorker) makeInventories() {
	e.startRound(&e.inventories, inventoryEvery, inventoryRoundTimeout, e.inventoryDue)
}

func (e *storeWorker) inventoryDue(ctx context.Context) {
	e.checkInPlaceSources(ctx)
	for _, s := range e.servedStores() {
		if !s.usable || s.decl.Class != machine.StoreDurable || s.decl.MovedFrom != "" {
			continue
		}
		if _, isLocal := s.fs.(localStoreFS); !isLocal {
			continue
		}
		e.inventoryOne(ctx, s)
	}
}

func (e *storeWorker) inventoryOne(ctx context.Context, s servedStore) {
	lock := storeLock(s.decl.ID)
	lock.Lock()
	defer lock.Unlock()
	listedAt := time.Now().UTC().Format(time.RFC3339Nano)
	copies, err := listDurableCopies(ctx, s.decl.Root)
	if err != nil {
		e.roundProblem(&e.inventories, s.decl.ID, "durable store not listed", err)
		return
	}
	inv, err := e.Store.InventoryDurable(ctx, store.DurableListing{ExecutorID: e.ID, StoreID: s.decl.ID, Root: s.decl.Root, ListedAt: listedAt, Copies: copies})
	if err != nil {
		e.roundProblem(&e.inventories, s.decl.ID, "durable store's listing not taken", err)
		return
	}
	if inv.Missing > 0 {
		e.Logger.Warn("copies recorded on a durable store are not in its directory: marked damaged", "store_id", s.decl.ID, "missing", inv.Missing)
	}
	adopted, refused := e.adoptCopies(ctx, s, copies, inv.Unknown)
	if adopted > 0 || refused > 0 {
		e.Logger.Info("copies found on a durable store adopted", "store_id", s.decl.ID, "adopted", adopted, "not adopted", refused)
	}
	e.roundProblem(&e.inventories, s.decl.ID, "", nil)
}

var storeLocks sync.Map

func storeLock(id string) *sync.Mutex {
	lock, _ := storeLocks.LoadOrStore(id, &sync.Mutex{})
	return lock.(*sync.Mutex)
}

func (e *storeWorker) checkInPlaceSources(ctx context.Context) {
	sources, err := e.Store.InPlaceSources(ctx, e.ID)
	if err != nil {
		e.roundProblem(&e.inventories, "", "in-place sources not read", err)
		return
	}
	gone, files := 0, 0
	for _, src := range sources {
		info, err := os.Lstat(src.Path)
		if err == nil && info.Mode().IsRegular() {
			if err := e.Store.InputIsFile(ctx, e.ID, src.ObjectID, src.Path); err != nil {
				e.roundProblem(&e.inventories, src.ObjectID, "file source not recorded", err)
				continue
			}
			files++
			continue
		}
		if err == nil || !errors.Is(sourceGone(src.Path, err), errSourceGone) {
			continue
		}
		if err := e.Store.InputGone(ctx, e.ID, src.ObjectID, src.Path); err != nil {
			e.roundProblem(&e.inventories, src.ObjectID, "gone source not recorded", err)
			continue
		}
		gone++
	}
	if gone > 0 {
		e.Logger.Warn("sources read in place are gone: recorded, brought from durable copies instead", "count", gone)
	}
	if files > 0 {
		e.Logger.Info("imports of one file read in place: recorded, brought as a directory holding the file instead", "count", files)
	}
}

func (e *storeWorker) adoptCopies(ctx context.Context, s servedStore, months map[string]string, ids []string) (adopted, refused int) {
	var batch []store.AdoptedCopy
	send := func(copies []store.AdoptedCopy) error {
		n, err := e.Store.AdoptCopies(ctx, e.ID, s.decl.ID, s.decl.Root, copies)
		adopted += n
		return err
	}
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := send(batch); err != nil {
			for _, c := range batch {
				if err := send([]store.AdoptedCopy{c}); err != nil {
					refused++
					e.roundProblem(&e.inventories, c.Description.ObjectID, "copy found on a durable store not adopted", err)
				}
			}
		}
		batch = batch[:0]
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		desc, err := readDescription(s.decl.Root, months[id], id)
		if err == nil {
			err = checkFound(s.decl.Root, months[id], id, desc)
		}
		if err != nil {
			refused++
			e.roundProblem(&e.inventories, id, "copy found on a durable store not adopted", err)
			continue
		}
		batch = append(batch, store.AdoptedCopy{Month: months[id], Description: desc})
		if len(batch) == adoptBatch {
			flush()
		}
	}
	flush()
	return adopted, refused
}

func listDurableCopies(ctx context.Context, root string) (map[string]string, error) {
	r, err := openDirPath(root, false)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	out := map[string]string{}
	var months []fs.FileInfo
	if err = eachEntry(ctx, r, "objects", func(info fs.FileInfo) { months = append(months, info) }); err != nil {
		return nil, err
	}
	for _, m := range months {
		if !m.IsDir() || !machine.ValidMonth(m.Name()) {
			continue
		}
		names := map[string]bool{}
		if err = eachEntry(ctx, r, filepath.Join("objects", m.Name()), func(info fs.FileInfo) {
			if info.Mode().IsRegular() {
				names[info.Name()] = true
			}
		}); err != nil {
			return nil, err
		}
		for name := range names {
			if id, ok := strings.CutSuffix(name, packSuffix); ok && machine.ScratchIDValid(id) && names[name+manifestSuffix] {
				out[id] = m.Name()
			} else if id, ok := strings.CutSuffix(name, casSuffix); ok && machine.ScratchIDValid(id) && names[id+packSuffix+manifestSuffix] {
				out[id] = m.Name()
			}
		}
	}
	return out, nil
}

func checkFound(root, month, id string, desc store.ObjectDescription) error {
	if !machine.ValidMonth(month) || !machine.ScratchIDValid(id) {
		return fmt.Errorf("%w: object %q, month %q", errOutsideRoot, id, month)
	}
	if hasCASCopy(root, month, id) {
		_, _, err := verifyCASCopy(root, month, id, desc.ManifestSHA256)
		return err
	}
	dirPath := filepath.Join(root, "objects", month)
	dir, err := openDirPath(dirPath, false)
	if err != nil {
		return err
	}
	defer dir.Close()
	listSum, _, _, err := hashUncachedFile(dir, id+packSuffix+manifestSuffix, filepath.Join(dirPath, id+packSuffix+manifestSuffix))
	if err != nil {
		return err
	}
	packSum, packBytes, _, err := hashUncachedFile(dir, id+packSuffix, filepath.Join(dirPath, id+packSuffix))
	if err != nil {
		return err
	}
	if packSum != desc.PackSHA256 || packBytes != desc.PackBytes || listSum != desc.ManifestSHA256 {
		return fmt.Errorf("%w: the pack has %d bytes, sha256 %s (list %s); its description says %d bytes, sha256 %s (list %s)",
			errCopyMismatch, packBytes, packSum, listSum, desc.PackBytes, desc.PackSHA256, desc.ManifestSHA256)
	}
	return nil
}

func readDescription(root, month, id string) (store.ObjectDescription, error) {
	var d store.ObjectDescription
	if !machine.ValidMonth(month) || !machine.ScratchIDValid(id) {
		return d, fmt.Errorf("%w: object %q, month %q", errOutsideRoot, id, month)
	}
	r, err := openDirPath(filepath.Join(root, "objects", month), false)
	if err != nil {
		return d, err
	}
	defer r.Close()
	f, err := r.Open(id + packSuffix + descriptionSuffix)
	if errors.Is(err, fs.ErrNotExist) {
		return d, fmt.Errorf("no description beside the copy of %s (made before copies described themselves, or being written)", id)
	}
	if err != nil {
		return d, err
	}
	defer f.Close()
	body, err := io.ReadAll(io.LimitReader(f, 1<<20))
	if err != nil {
		return d, err
	}
	if err = json.Unmarshal(body, &d); err != nil {
		return d, fmt.Errorf("description of %s: %w", id, err)
	}
	if d.ObjectID != id {
		return d, fmt.Errorf("the description beside the copy of %s describes %s", id, d.ObjectID)
	}
	return d, nil
}
