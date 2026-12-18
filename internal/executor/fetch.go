package executor

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"kairo/internal/machine"
	"kairo/internal/store"
)

const (
	inputsDirName     = "inputs"
	fetchInterval     = time.Minute
	fetchRoundTimeout = 12 * time.Hour
)

var errInputMismatch = errors.New("the object does not unpack as its file list says")

type fetchNoRoom struct {
	store             string
	free, need, leave int64
}

func (e *fetchNoRoom) Error() string {
	return fmt.Sprintf("%d bytes free on %s, %d to bring, %d to leave free", e.free, e.store, e.need, e.leave)
}

func (e *storeWorker) makeFetches() {
	e.startRound(&e.fetches, fetchInterval, fetchRoundTimeout, e.fetchDue)
}

func (e *storeWorker) fetchDue(ctx context.Context) {
	orders, err := e.Store.FetchesToMake(ctx, e.ID)
	if err != nil {
		e.roundProblem(&e.fetches, "", "fetches to make not read", err)
		return
	}
	e.roundProblem(&e.fetches, "", "", nil)
	served := map[string]servedStore{}
	for _, s := range e.servedStores() {
		served[s.decl.ID] = s
	}
	for _, o := range orders {
		key, what := o.ObjectID, "input"
		if o.RunID != "" {
			key, what = o.ObjectID+"@"+o.RunID, "run's output directory"
		}
		s, ok := served[o.StoreID]
		if !ok || !s.usable || s.decl.Class != machine.StoreVolatile || s.decl.Root != o.Root || !e.due(&e.fetches, key) {
			continue
		}
		started := time.Now()
		var made store.FetchMade
		var err error
		target := filepath.Join(filepath.Clean(s.decl.Root), inputsDirName, o.ObjectID)
		if o.RunID != "" {
			target = kindPath(s.fs, filepath.Clean(s.decl.Root), kindOutput, o.RunID)
		}
		_, statErr := os.Lstat(target)
		fresh := errors.Is(statErr, fs.ErrNotExist)
		if o.RunID != "" {
			made, err = e.landOne(ctx, s, o, served)
		} else {
			made, err = e.fetchOne(ctx, s, o, served)
		}
		if err == nil {
			err = e.Store.RecordFetch(ctx, made)
			if errors.Is(err, store.ErrNotFound) && fresh {
				e.discardBrought(ctx, s, o, made, err)
			}
		}
		var noRoom *fetchNoRoom
		if errors.As(err, &noRoom) {
			refused := store.FetchRefused{ObjectID: o.ObjectID, StoreID: o.StoreID, ExecutorID: e.ID, FreeBytes: noRoom.free, NeedBytes: noRoom.need, LeaveBytes: noRoom.leave}
			if rerr := e.Store.RefuseFetch(ctx, refused); rerr != nil {
				err = errors.Join(err, fmt.Errorf("refusal not told: %w", rerr))
			}
		}
		if err != nil {
			e.roundProblem(&e.fetches, key, what+" not brought here", err)
			if noRoom != nil {
				e.retryWithin(&e.fetches, key, roomRetryMost)
			}
			continue
		}
		e.roundProblem(&e.fetches, key, "", nil)
		e.Logger.Info(what+" brought here", "object_id", o.ObjectID, "run_id", o.RunID, "store_id", o.StoreID, "path", made.Path, "bytes", made.Bytes,
			"local", o.Source.Local, "seconds", time.Since(started).Seconds())
	}
}

func (e *storeWorker) discardBrought(ctx context.Context, s servedStore, o store.FetchOrder, made store.FetchMade, why error) {
	root := filepath.Clean(s.decl.Root)
	var err error
	switch {
	case o.RunID != "" && e.inUse(kindOutput, o.RunID):
		e.Logger.Warn("brought here with no record to take it, in use here: left", "object_id", o.ObjectID, "run_id", o.RunID, "path", made.Path, "why", why)
		return
	case o.RunID != "":
		err = s.fs.RemoveKind(ctx, root, kindOutput, made.Path, o.RunID, false)
	default:
		err = removeBrought(root, o.ObjectID)
	}
	if err != nil {
		e.Logger.Warn("brought here with no record to take it, not removed", "object_id", o.ObjectID, "run_id", o.RunID, "path", made.Path, "why", why, "error", err)
		return
	}
	e.Logger.Info("brought here with no record to take it, removed", "object_id", o.ObjectID, "run_id", o.RunID, "path", made.Path, "why", why)
}

func (e *storeWorker) fetchOne(ctx context.Context, s servedStore, o store.FetchOrder, served map[string]servedStore) (store.FetchMade, error) {
	made := store.FetchMade{ObjectID: o.ObjectID, StoreID: o.StoreID, ExecutorID: e.ID}
	if !validScratchID(o.ObjectID) || o.Source.Month != "" && !machine.ValidMonth(o.Source.Month) {
		return made, fmt.Errorf("%w: object %q, month %q", errOutsideRoot, o.ObjectID, o.Source.Month)
	}
	root := filepath.Clean(s.decl.Root)
	made.Path = filepath.Join(root, inputsDirName, o.ObjectID)
	r, err := openDirPath(root, false)
	if err != nil {
		return made, err
	}
	defer r.Close()
	dir, err := openMade(r, inputsDirName)
	if err != nil {
		return made, err
	}
	defer dir.Close()
	if fi, err := dir.Lstat(o.ObjectID); err == nil && fi.IsDir() && !isLink(fi) {
		bytes, err := s.fs.Size(ctx, made.Path)
		made.Bytes = bytes
		return made, err
	}
	if o.Empty {
		if err := dir.Mkdir(o.ObjectID, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			return made, err
		}
		return made, nil
	}
	packName := o.ObjectID + packSuffix
	unpacking := o.ObjectID + partialSuffix
	removeChainParts(dir, o)
	if err = dir.RemoveAll(unpacking); err != nil {
		return made, err
	}
	needed := fetchBytesNeeded(o) + chainBytesNeeded(o)
	if free := freeOn(ctx, s); free >= 0 && free-needed < headroom(s, o.LeaveFree) {
		return made, &fetchNoRoom{store: s.decl.ID, free: free, need: needed, leave: headroom(s, o.LeaveFree)}
	}
	release, err := e.claimRoom(ctx, s, needed, o.LeaveFree)
	if err != nil {
		var short *roomShort
		if errors.As(err, &short) {
			return made, &fetchNoRoom{store: short.store, free: short.free - short.held, need: short.need, leave: short.leave}
		}
		return made, err
	}
	defer release()
	listName := packName + manifestSuffix
	dirPath := filepath.Join(root, inputsDirName)
	chained := o.PresentListed || len(o.Chain) != 0
	if err = dir.Mkdir(unpacking, 0o755); err != nil {
		return made, err
	}
	into, err := openPlainDir(dir, unpacking)
	if err != nil {
		return made, err
	}
	var skipped []string
	if chained {
		err = e.unpackChain(ctx, o, served, dir, dirPath, into, packName, false, &skipped)
	} else {
		copyOrder := store.CopyOrder{ObjectID: o.ObjectID, PackBytes: o.PackBytes, PackSHA256: o.PackSHA256, ManifestSHA256: o.ManifestSHA256, Source: o.Source}
		made.Bytes, err = e.unpackFetched(ctx, copyOrder, served, dir, dirPath, packName, packName, into, unpackOpts{skipped: &skipped})
	}
	into.Close()
	if err != nil {
		_ = dir.RemoveAll(unpacking)
		if errors.Is(err, errCopyMismatch) {
			_ = dir.Remove(listName + partialSuffix)
			removeChainParts(dir, o)
		}
		return made, err
	}
	if err = renameSettled(ctx, dir, unpacking, o.ObjectID, nil); err != nil {
		return made, err
	}
	if chained {
		if made.Bytes, err = s.fs.Size(ctx, made.Path); err != nil {
			return made, err
		}
	}
	_ = dir.Remove(packName + partialSuffix)
	_ = dir.Remove(listName + partialSuffix)
	removeChainParts(dir, o)
	if len(skipped) != 0 {
		e.Logger.Warn("input entries not made: symbolic links, reserved Windows names", "object_id", o.ObjectID, "paths", skipped)
	}
	return made, nil
}

func fetchBytesNeeded(o store.FetchOrder) int64 {
	if o.ContentBytes > 0 {
		return o.ContentBytes
	}
	return o.PackBytes
}

func freeOn(ctx context.Context, s servedStore) int64 {
	if _, free, err := s.fs.Usage(ctx, s.decl.Root); err == nil {
		return free
	}
	return -1
}

type unpackOpts struct {
	execBits, links, overwrite bool
	stream                     bool
	skipped                    *[]string
	present                    *[]byte
}

func unpackChecked(ctx context.Context, dir *os.Root, packName, listName string, into *os.Root, execBits, links bool, skipped *[]string) (int64, error) {
	return unpackWith(ctx, dir, packName, listName, into, unpackOpts{execBits: execBits, links: links, skipped: skipped})
}

func clearFor(into *os.Root, local string, dir bool) error {
	fi, err := into.Lstat(local)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.IsDir() && !isLink(fi) {
		if dir {
			return nil
		}
		return into.RemoveAll(local)
	}
	return into.Remove(local)
}

func unpackWith(ctx context.Context, dir *os.Root, packName, listName string, into *os.Root, opts unpackOpts) (int64, error) {
	pack, err := dir.Open(packName)
	if err != nil {
		return 0, err
	}
	defer pack.Close()
	return unpackFrom(ctx, dir, listName, pack, into, opts)
}

type hashedReader struct {
	r io.Reader
	h hash.Hash
	n int64
}

func (h *hashedReader) Read(p []byte) (int, error) {
	n, err := h.r.Read(p)
	h.h.Write(p[:n])
	h.n += int64(n)
	return n, err
}

func (e *storeWorker) unpackFetched(ctx context.Context, o store.CopyOrder, served map[string]servedStore, dir *os.Root, dirPath, srcPack, localPack string, into *os.Root, opts unpackOpts) (int64, error) {
	if total, handled, err := e.unpackFetchedCAS(ctx, o, served, dir, dirPath, srcPack, localPack, into, opts); handled {
		return total, err
	}
	open, err := e.packSource(ctx, o, served)
	if err != nil {
		return 0, err
	}
	localList := localPack + manifestSuffix + partialSuffix
	if err = dir.Remove(localPack + partialSuffix); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, err
	}
	if err = writeFrom(ctx, dir, localList, open, srcPack+manifestSuffix, false, -1); err != nil {
		return 0, err
	}
	listSHA, _, _, err := hashUncachedFile(dir, localList, filepath.Join(dirPath, localList))
	if err != nil {
		return 0, err
	}
	if listSHA != o.ManifestSHA256 {
		_ = dir.Remove(localList)
		return 0, fmt.Errorf("%w: its file list has sha256 %s; the pack's has sha256 %s", errCopyMismatch, listSHA, o.ManifestSHA256)
	}
	src, from, err := open(srcPack, 0)
	if err != nil {
		return 0, err
	}
	defer src.Close()
	if from != 0 {
		return 0, fmt.Errorf("%s was read from byte %d, not from its start", srcPack, from)
	}
	read := &hashedReader{r: io.LimitReader(ctxReader{ctx, src}, o.PackBytes+1), h: sha256.New()}
	opts.stream = true
	total, err := unpackFrom(ctx, dir, localList, read, into, opts)
	if err == nil {
		_, err = io.Copy(io.Discard, read)
	}
	if err != nil {
		if errors.Is(err, errInputMismatch) {
			err = fmt.Errorf("%w: %w", errCopyMismatch, err)
		}
		return total, err
	}
	if sum := hex.EncodeToString(read.h.Sum(nil)); read.n != o.PackBytes || sum != o.PackSHA256 {
		return total, fmt.Errorf("%w: %d bytes, sha256 %s; the pack has %d bytes, sha256 %s", errCopyMismatch, read.n, sum, o.PackBytes, o.PackSHA256)
	}
	return total, nil
}

func unpackFrom(ctx context.Context, dir *os.Root, listName string, pack io.Reader, into *os.Root, opts unpackOpts) (int64, error) {
	total, _, err := unpackFromFiltered(ctx, dir, listName, pack, into, opts, nil)
	return total, err
}

func unpackFromFiltered(ctx context.Context, dir *os.Root, listName string, pack io.Reader, into *os.Root, opts unpackOpts, externalBlobs map[string]bool) (int64, map[string]bool, error) {
	execBits, links, skipped := opts.execBits, opts.links, opts.skipped
	listFile, err := dir.Open(listName)
	if err != nil {
		return 0, nil, err
	}
	type listed struct {
		size, mtime int64
		sha         string
	}
	want := map[string]listed{}
	lines := bufio.NewScanner(listFile)
	lines.Buffer(make([]byte, 1<<20), 1<<20)
	first := true
	for lines.Scan() {
		if first {
			first = false
			if lines.Text() != manifestHeader {
				listFile.Close()
				return 0, nil, fmt.Errorf("%w: not a file list Kairo wrote", errInputMismatch)
			}
			continue
		}
		fields := strings.Split(lines.Text(), "\t")
		if len(fields) != 4 {
			listFile.Close()
			return 0, nil, fmt.Errorf("%w: line %q", errInputMismatch, lines.Text())
		}
		size, err1 := strconv.ParseInt(fields[1], 10, 64)
		mtime, err2 := strconv.ParseInt(fields[3], 10, 64)
		if err1 != nil || err2 != nil {
			listFile.Close()
			return 0, nil, fmt.Errorf("%w: line %q", errInputMismatch, lines.Text())
		}
		want[unescapeListPath(fields[0])] = listed{size, mtime, fields[2]}
	}
	listFile.Close()
	if err := lines.Err(); err != nil {
		return 0, nil, err
	}
	var decoding []zstd.DOption
	if opts.stream {
		decoding = append(decoding, zstd.WithDecoderConcurrency(1))
	}
	zr, err := zstd.NewReader(pack, decoding...)
	if err != nil {
		return 0, nil, err
	}
	defer zr.Close()
	tr := tar.NewReader(zr)
	var total int64
	seen := map[string]bool{}
	var made [][2]string
	for {
		if err := ctx.Err(); err != nil {
			return total, seen, err
		}
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil && !errors.Is(err, tar.ErrInsecurePath) {
			return total, seen, err
		}
		name := strings.TrimSuffix(h.Name, "/")
		skip := reservedWindowsPath(name)
		if err != nil && !skip {
			return total, seen, err
		}
		if name == "" || path.IsAbs(name) || path.Clean(name) != name || name == ".." || strings.HasPrefix(name, "../") || strings.Contains(name, "\\") {
			return total, seen, fmt.Errorf("%w: entry %q", errInputMismatch, h.Name)
		}
		local := filepath.FromSlash(name)
		switch h.Typeflag {
		case tar.TypeDir:
			if skip {
				*skipped = append(*skipped, name)
				continue
			}
			if opts.overwrite {
				if err := clearFor(into, local, true); err != nil {
					return total, seen, err
				}
			}
			if err := into.MkdirAll(local, 0o755); err != nil {
				return total, seen, err
			}
		case tar.TypeReg:
			w, ok := want[name]
			if !ok {
				return total, seen, fmt.Errorf("%w: %s is not in the file list", errInputMismatch, name)
			}
			var dst io.Writer = io.Discard
			var f *os.File
			if skip && seen[name] {
				return total, seen, fmt.Errorf("%w: %s is in the pack twice", errInputMismatch, name)
			}
			var held *bytes.Buffer
			if opts.present != nil && name == presentListName {
				held = &bytes.Buffer{}
				dst = held
			} else if !skip {
				if opts.overwrite {
					if err := clearFor(into, local, false); err != nil {
						return total, seen, err
					}
				}
				if parent := filepath.Dir(local); parent != "." {
					if err := into.MkdirAll(parent, 0o755); err != nil {
						return total, seen, err
					}
				}
				f, err = into.OpenFile(local, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
				if err != nil {
					return total, seen, err
				}
				dst = f
			}
			hash, head := sha256.New(), &headWriter{}
			n, err := io.Copy(io.MultiWriter(dst, hash, head), io.LimitReader(tr, w.size+1))
			if f != nil {
				if err == nil {
					err = f.Sync()
				}
				if closeErr := f.Close(); err == nil {
					err = closeErr
				}
			}
			if err != nil {
				return total, seen, err
			}
			if n != w.size || hex.EncodeToString(hash.Sum(nil)) != w.sha {
				return total, seen, fmt.Errorf("%w: %s unpacked as %d bytes, sha256 %s; listed %d bytes, sha256 %s", errInputMismatch, name, n, hex.EncodeToString(hash.Sum(nil)), w.size, w.sha)
			}
			seen[name] = true
			if held != nil {
				*opts.present = held.Bytes()
				continue
			}
			if skip {
				*skipped = append(*skipped, name)
				continue
			}
			if h.Mode&0o111 != 0 || execBits && bytes.HasPrefix(head.b, []byte("#!")) || h.Mode&0o7777 == windowsPackedMode && executableHead(head.b) {
				if err := into.Chmod(local, 0o755); err != nil {
					return total, seen, err
				}
			}
			mtime := time.Unix(0, w.mtime)
			if err := into.Chtimes(local, mtime, mtime); err != nil {
				return total, seen, err
			}
			total += n
		case tar.TypeSymlink:
			if !links {
				*skipped = append(*skipped, name)
				continue
			}
			target := strings.ReplaceAll(h.Linkname, "\\", "/")
			if skip || !linkWithin(name, target) {
				return total, seen, fmt.Errorf("%w: %s links to %q, outside the directory", errLinkNotMade, name, h.Linkname)
			}
			made = append(made, [2]string{local, filepath.FromSlash(target)})
		default:
			return total, seen, fmt.Errorf("%w: %s is neither a directory nor a regular file", errInputMismatch, name)
		}
	}
	for name := range want {
		if !seen[name] && !externalBlobs[name] {
			return total, seen, fmt.Errorf("%w: %s is listed but not in the pack", errInputMismatch, name)
		}
	}
	for _, link := range made {
		if parent := filepath.Dir(link[0]); parent != "." {
			if err := into.MkdirAll(parent, 0o755); err != nil {
				return total, seen, err
			}
		}
		if opts.overwrite {
			if err := clearFor(into, link[0], false); err != nil {
				return total, seen, err
			}
		}
		if err := into.Symlink(link[1], link[0]); err != nil {
			return total, seen, fmt.Errorf("%w: %s: %v", errLinkNotMade, filepath.ToSlash(link[0]), err)
		}
	}
	return total, seen, nil
}

var errLinkNotMade = errors.New("a symbolic link cannot be made here")

func linkWithin(name, target string) bool {
	if target == "" || path.IsAbs(target) || filepath.VolumeName(target) != "" || strings.Contains(target, ":") {
		return false
	}
	resolved := path.Clean(path.Join(path.Dir(name), target))
	return resolved != ".." && !strings.HasPrefix(resolved, "../") && resolved != "."
}

type headWriter struct{ b []byte }

func (h *headWriter) Write(p []byte) (int, error) {
	if n := 4 - len(h.b); n > 0 {
		h.b = append(h.b, p[:min(n, len(p))]...)
	}
	return len(p), nil
}

func openObjectFile(root, month, name string) (*os.File, error) {
	if !machine.ValidMonth(month) {
		return nil, fmt.Errorf("%w: object %q of %q", errOutsideRoot, name, month)
	}
	if _, ok := parsePackResourceName(name); !ok {
		return nil, fmt.Errorf("%w: object %q of %q", errOutsideRoot, name, month)
	}
	r, err := openDirPath(filepath.Clean(root), false)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	or, err := openPlainDir(r, objectsDirName)
	if err != nil {
		return nil, err
	}
	defer or.Close()
	mr, err := openPlainDir(or, month)
	if err != nil {
		return nil, err
	}
	defer mr.Close()
	fi, err := mr.Lstat(name)
	if err != nil {
		return nil, err
	}
	if isLink(fi) || !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %s is not a regular file", errScratchLink, name)
	}
	f, err := mr.OpenFile(name, os.O_RDONLY|markerOpenFlags, 0)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err != nil || !opened.Mode().IsRegular() || !os.SameFile(fi, opened) {
		f.Close()
		if err == nil {
			err = fmt.Errorf("%w: %s", errRaced, name)
		}
		return nil, err
	}
	return f, nil
}
