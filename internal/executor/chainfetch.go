package executor

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store"
)

var errChainIncomplete = errors.New("the snapshots brought do not make up the output their last one lists")

func chainPackName(headID, partID string) string {
	return "chain-" + headID + "-" + partID + packSuffix
}

func chainBytesNeeded(dir *os.Root, o store.FetchOrder) int64 {
	var need int64
	for _, p := range o.Chain {
		need += fetchBytesNeeded(dir, chainPackName(o.ObjectID, p.ObjectID), store.FetchOrder{PackBytes: p.PackBytes, ContentBytes: p.ContentBytes})
	}
	return need
}

func (e *storeWorker) fetchChain(ctx context.Context, o store.FetchOrder, served map[string]servedStore, dir *os.Root, dirPath string) ([][2]string, error) {
	var parts [][2]string
	for _, p := range o.Chain {
		if !validScratchID(p.ObjectID) || p.Source.Month != "" && !machine.ValidMonth(p.Source.Month) {
			return nil, fmt.Errorf("%w: snapshot %q, month %q", errOutsideRoot, p.ObjectID, p.Source.Month)
		}
		packName := chainPackName(o.ObjectID, p.ObjectID)
		listName := packName + manifestSuffix
		copyOrder := store.CopyOrder{ObjectID: p.ObjectID, PackBytes: p.PackBytes, PackSHA256: p.PackSHA256, ManifestSHA256: p.ManifestSHA256, Source: p.Source}
		if err := e.fetchAs(ctx, copyOrder, served, dir, p.ObjectID+packSuffix, p.ObjectID+packSuffix+manifestSuffix, packName, listName); err != nil {
			return nil, fmt.Errorf("snapshot %s of the chain: %w", p.ObjectID, err)
		}
		listSHA, _, _, err := hashUncachedFile(dir, listName+partialSuffix, filepath.Join(dirPath, listName+partialSuffix))
		if err != nil {
			return nil, err
		}
		packSHA, packBytes, _, err := hashUncachedFile(dir, packName+partialSuffix, filepath.Join(dirPath, packName+partialSuffix))
		if err != nil {
			return nil, err
		}
		if packSHA != p.PackSHA256 || packBytes != p.PackBytes || listSHA != p.ManifestSHA256 {
			_ = dir.Remove(packName + partialSuffix)
			_ = dir.Remove(listName + partialSuffix)
			return nil, fmt.Errorf("%w: snapshot %s of the chain: %d bytes, sha256 %s (list %s); the pack has %d bytes, sha256 %s (list %s)",
				errCopyMismatch, p.ObjectID, packBytes, packSHA, listSHA, p.PackBytes, p.PackSHA256, p.ManifestSHA256)
		}
		parts = append(parts, [2]string{packName + partialSuffix, listName + partialSuffix})
	}
	return parts, nil
}

func removeChainParts(dir *os.Root, o store.FetchOrder) {
	for _, p := range o.Chain {
		packName := chainPackName(o.ObjectID, p.ObjectID)
		_ = dir.Remove(packName + partialSuffix)
		_ = dir.Remove(packName + manifestSuffix + partialSuffix)
	}
}

type presentEntry struct{ kind string }

func parsePresent(body []byte) (map[string]presentEntry, error) {
	out := map[string]presentEntry{}
	s := bufio.NewScanner(bytes.NewReader(body))
	s.Buffer(make([]byte, 1<<20), 1<<20)
	first := true
	for s.Scan() {
		line := s.Text()
		if first {
			first = false
			if line != presentListHeader {
				return nil, fmt.Errorf("%w: not a present list Kairo wrote", errInputMismatch)
			}
			continue
		}
		kind, escaped, ok := strings.Cut(line, "\t")
		name := unescapeListPath(escaped)
		if !ok || kind != "f" && kind != "d" && kind != "l" || name == "" || path.IsAbs(name) || path.Clean(name) != name || name == ".." || strings.HasPrefix(name, "../") {
			return nil, fmt.Errorf("%w: present list line %q", errInputMismatch, line)
		}
		out[name] = presentEntry{kind}
	}
	if first {
		return nil, fmt.Errorf("%w: an empty present list", errInputMismatch)
	}
	return out, s.Err()
}

func applyPresent(into *os.Root, list []byte, links bool) error {
	present, err := parsePresent(list)
	if err != nil {
		return err
	}
	type entry struct {
		name string
		dir  bool
	}
	var found []entry
	err = fs.WalkDir(into.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == "." {
			return nil
		}
		found = append(found, entry{p, d.IsDir()})
		return nil
	})
	if err != nil {
		return err
	}
	sort.Slice(found, func(i, j int) bool { return len(found[i].name) > len(found[j].name) })
	for _, f := range found {
		want, listed := present[f.name]
		switch {
		case f.dir && listed && want.kind == "d":
		case f.dir:
			if names, err := fs.ReadDir(into.FS(), f.name); err == nil && len(names) == 0 {
				if err := into.Remove(filepath.FromSlash(f.name)); err != nil {
					return err
				}
			}
		case listed && want.kind != "d":
		default:
			if err := into.Remove(filepath.FromSlash(f.name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	}
	var missing []string
	for name, want := range present {
		fi, err := into.Lstat(filepath.FromSlash(name))
		switch want.kind {
		case "f":
			if err != nil || !fi.Mode().IsRegular() {
				missing = append(missing, name)
			}
		case "d":
			if err != nil {
				if err := into.MkdirAll(filepath.FromSlash(name), 0o755); err != nil {
					return err
				}
			} else if !fi.IsDir() {
				missing = append(missing, name)
			}
		case "l":
			if links && (err != nil || !isLink(fi)) {
				missing = append(missing, name)
			}
		}
	}
	if len(missing) != 0 {
		sort.Strings(missing)
		if len(missing) > 5 {
			missing = append(missing[:5], fmt.Sprintf("%d more", len(missing)-5))
		}
		return fmt.Errorf("%w: %s", errChainIncomplete, strings.Join(missing, ", "))
	}
	return nil
}

func (e *storeWorker) unpackChain(ctx context.Context, dir *os.Root, parts [][2]string, headPack, headList string, into *os.Root, skipped *[]string) error {
	var discard []byte
	for _, p := range parts {
		if _, err := unpackWith(ctx, dir, p[0], p[1], into, unpackOpts{overwrite: true, skipped: skipped, present: &discard}); err != nil {
			return err
		}
	}
	var list []byte
	if _, err := unpackWith(ctx, dir, headPack, headList, into, unpackOpts{overwrite: true, skipped: skipped, present: &list}); err != nil {
		return err
	}
	if list == nil {
		return fmt.Errorf("%w: the last snapshot holds no present list", errChainIncomplete)
	}
	return applyPresent(into, list, false)
}
