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
	"slices"
	"sort"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store"
)

var errChainIncomplete = errors.New("the snapshots brought do not make up the output their last one lists")

func chainPackName(headID, partID string) string {
	return "chain-" + headID + "-" + partID + packSuffix
}

func chainBytesNeeded(o store.FetchOrder) int64 {
	var need int64
	for _, p := range o.Chain {
		need += fetchBytesNeeded(store.FetchOrder{PackBytes: p.PackBytes, ContentBytes: p.ContentBytes})
	}
	return need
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

func (e *storeWorker) unpackChain(ctx context.Context, o store.FetchOrder, served map[string]servedStore, dir *os.Root, dirPath string, into *os.Root, headPack string, links bool, skipped *[]string) error {
	var discard []byte
	var passed []string
	for _, p := range o.Chain {
		if !validScratchID(p.ObjectID) || p.Source.Month != "" && !machine.ValidMonth(p.Source.Month) {
			return fmt.Errorf("%w: snapshot %q, month %q", errOutsideRoot, p.ObjectID, p.Source.Month)
		}
		part := store.CopyOrder{ObjectID: p.ObjectID, PackBytes: p.PackBytes, PackSHA256: p.PackSHA256, ManifestSHA256: p.ManifestSHA256, Source: p.Source}
		if _, err := e.unpackFetched(ctx, part, served, dir, dirPath, p.ObjectID+packSuffix, chainPackName(o.ObjectID, p.ObjectID), into,
			unpackOpts{overwrite: true, links: links, skipped: &passed, present: &discard}); err != nil {
			return fmt.Errorf("snapshot %s of the chain: %w", p.ObjectID, err)
		}
	}
	var list []byte
	head := store.CopyOrder{ObjectID: o.ObjectID, PackBytes: o.PackBytes, PackSHA256: o.PackSHA256, ManifestSHA256: o.ManifestSHA256, Source: o.Source}
	if _, err := e.unpackFetched(ctx, head, served, dir, dirPath, o.ObjectID+packSuffix, headPack, into,
		unpackOpts{overwrite: true, links: links, skipped: &passed, present: &list}); err != nil {
		return err
	}
	if list == nil {
		return fmt.Errorf("%w: the last snapshot holds no present list", errChainIncomplete)
	}
	present, err := parsePresent(list)
	if err != nil {
		return err
	}
	for _, name := range passed {
		if _, listed := present[name]; listed && !slices.Contains(*skipped, name) {
			*skipped = append(*skipped, name)
		}
	}
	return applyPresent(into, list, links)
}
