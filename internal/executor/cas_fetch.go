package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"kairo/internal/store"
)

func parsePackResourceName(name string) (string, bool) {
	if strings.Contains(name, "/") || strings.Contains(name, "\\") {
		return "", false
	}
	for _, suf := range []string{packSuffix + manifestSuffix, packSuffix, casSuffix, casInlineSuffix} {
		if id, ok := strings.CutSuffix(name, suf); ok && validScratchID(id) {
			return id, true
		}
	}
	return "", false
}

func (p *PackServer) serveBlob(w http.ResponseWriter, r *http.Request, sha string) {
	objectID := r.URL.Query().Get("object")
	if !isHexSHA256(sha) || !validScratchID(objectID) {
		http.NotFound(w, r)
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	read, err := p.Store.AuthorizePackRead(r.Context(), p.NodeID, objectID, token)
	if err != nil {
		p.warn(objectID, "blob read refused", "remote", r.RemoteAddr, "error", err)
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var root string
	for _, e := range p.Executors {
		for _, s := range e.storeWork().servedStores() {
			if _, isLocal := s.fs.(localStoreFS); isLocal && s.usable && s.decl.ID == read.StoreID && s.decl.Root == read.Root {
				root = s.decl.Root
			}
		}
	}
	if root == "" || read.Month == "" {
		http.Error(w, "the blob's store is not served here", http.StatusNotFound)
		return
	}
	dir, err := openDirPath(filepath.Join(filepath.Clean(root), objectsDirName, read.Month), false)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	m, exists, err := readCASManifest(dir, objectID)
	dir.Close()
	if err != nil || !exists {
		http.NotFound(w, r)
		return
	}
	wantEnc := ""
	for _, b := range m.Blobs {
		if b.SHA256 == sha {
			wantEnc = b.Encoding
			break
		}
	}
	if wantEnc == "" {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	f, enc, _, err := openBlobFile(root, sha, wantEnc)
	if err != nil {
		p.warn(objectID, "blob not opened", "sha256", sha, "error", err)
		http.NotFound(w, r)
		return
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		http.Error(w, "blob not read", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Kairo-Blob-Encoding", enc)
	http.ServeContent(w, r, sha+"."+enc, fi.ModTime(), f)
}

func (e *storeWorker) fetchRemoteBlob(ctx context.Context, o store.CopyOrder, sha string) (io.ReadCloser, string, error) {
	rctx, cancel := context.WithCancel(ctx)
	stall := time.AfterFunc(stallTimeout, cancel)
	giveUp := func() {
		stall.Stop()
		cancel()
	}
	u := "https://" + o.Source.Addr + blobRoutePrefix + sha + "?object=" + url.QueryEscape(o.ObjectID)
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, u, nil)
	if err != nil {
		giveUp()
		return nil, "", err
	}
	req.Header.Set("Authorization", "Bearer "+o.Source.Token)
	var conn net.Conn
	req = req.WithContext(httptrace.WithClientTrace(rctx, &httptrace.ClientTrace{GotConn: func(got httptrace.GotConnInfo) { conn = got.Conn }}))
	resp, err := e.PackClient.Do(req)
	if err != nil {
		giveUp()
		return nil, "", err
	}
	body := &watchedBody{ReadCloser: resp.Body, stall: stall, cancel: cancel, addr: o.Source.Addr, conn: conn, start: time.Now()}
	if resp.StatusCode != http.StatusOK {
		text, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		body.Close()
		return nil, "", fmt.Errorf("fetch blob %s from %s: %s: %s", sha, o.Source.Addr, resp.Status, strings.TrimSpace(string(text)))
	}
	enc := resp.Header.Get("X-Kairo-Blob-Encoding")
	if enc == "" {
		enc = casEncodingZstd
	}
	return body, enc, nil
}

func unpackCASBlob(ctx context.Context, r io.Reader, enc string, b CASBlobEntry, w manifestEntry, into *os.Root, opts unpackOpts) (int64, error) {
	name := b.Path
	if name == "" || path.IsAbs(name) || path.Clean(name) != name || name == ".." || strings.HasPrefix(name, "../") || strings.Contains(name, "\\") {
		return 0, fmt.Errorf("%w: blob entry %q", errInputMismatch, name)
	}
	skip := reservedWindowsPath(name)
	local := filepath.FromSlash(name)
	var reader io.Reader = ctxReader{ctx, r}
	var zr *zstd.Decoder
	if enc == casEncodingZstd {
		var err error
		zr, err = zstd.NewReader(reader, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return 0, err
		}
		defer zr.Close()
		reader = zr
	}
	var dst io.Writer = io.Discard
	var f *os.File
	if !skip {
		if opts.overwrite {
			if err := clearFor(into, local, false); err != nil {
				return 0, err
			}
		}
		if parent := filepath.Dir(local); parent != "." {
			if err := into.MkdirAll(parent, 0o755); err != nil {
				return 0, err
			}
		}
		var err error
		f, err = into.OpenFile(local, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return 0, err
		}
		dst = f
	}
	h, head := sha256.New(), &headWriter{}
	n, err := io.Copy(io.MultiWriter(dst, h, head), io.LimitReader(reader, w.size+1))
	if f != nil {
		if err == nil {
			err = f.Sync()
		}
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
	}
	if err != nil {
		return 0, err
	}
	if n != w.size || hex.EncodeToString(h.Sum(nil)) != w.sha {
		return 0, fmt.Errorf("%w: %s unpacked from blob as %d bytes, sha256 %s; listed %d bytes, sha256 %s",
			errInputMismatch, name, n, hex.EncodeToString(h.Sum(nil)), w.size, w.sha)
	}
	if skip {
		if opts.skipped != nil {
			*opts.skipped = append(*opts.skipped, name)
		}
		return 0, nil
	}
	if b.Mode&0o111 != 0 || opts.execBits && bytes.HasPrefix(head.b, []byte("#!")) || b.Mode&0o7777 == windowsPackedMode && executableHead(head.b) {
		if err := into.Chmod(local, 0o755); err != nil {
			return 0, err
		}
	}
	mtime := time.Unix(0, w.mtime)
	if err := into.Chtimes(local, mtime, mtime); err != nil {
		return 0, err
	}
	return n, nil
}

func (e *storeWorker) unpackFetchedCAS(ctx context.Context, o store.CopyOrder, served map[string]servedStore, dir *os.Root, dirPath, srcPack, localPack string, into *os.Root, opts unpackOpts) (int64, bool, error) {
	if o.Source.Month == "" {
		return 0, false, nil
	}
	var m CASManifest
	var open func(string, int64) (io.ReadCloser, int64, error)
	var srcRoot string
	if o.Source.Local {
		src, ok := served[o.Source.StoreID]
		if !ok || !src.usable || src.decl.Root != o.Source.Root {
			return 0, false, nil
		}
		srcRoot = src.decl.Root
		if !hasCASCopy(srcRoot, o.Source.Month, o.ObjectID) {
			return 0, false, nil
		}
		var err error
		open, err = e.packSource(ctx, o, served)
		if err != nil {
			return 0, true, err
		}
		md, err := openDirPath(filepath.Join(filepath.Clean(srcRoot), objectsDirName, o.Source.Month), false)
		if err != nil {
			return 0, true, err
		}
		var exists bool
		m, exists, err = readCASManifest(md, o.ObjectID)
		md.Close()
		if err != nil || !exists {
			return 0, true, err
		}
	} else {
		var err error
		open, err = e.packSource(ctx, o, served)
		if err != nil {
			return 0, false, nil
		}
		rc, _, err := open(o.ObjectID+casSuffix, 0)
		if err != nil {
			return 0, false, nil
		}
		body, rerr := io.ReadAll(io.LimitReader(ctxReader{ctx, rc}, 64<<20))
		rc.Close()
		if rerr != nil {
			return 0, true, rerr
		}
		if err := json.Unmarshal(body, &m); err != nil || m.Format != casFormat || m.ObjectID != o.ObjectID {
			return 0, true, fmt.Errorf("%w: remote cas manifest %s invalid", errCopyMismatch, o.ObjectID)
		}
	}

	localList := localPack + manifestSuffix + partialSuffix
	if err := dir.Remove(localPack + partialSuffix); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, true, err
	}
	if err := writeFrom(ctx, dir, localList, open, srcPack+manifestSuffix, false, -1); err != nil {
		return 0, true, err
	}
	listSHA, _, _, err := hashUncachedFile(dir, localList, filepath.Join(dirPath, localList))
	if err != nil {
		return 0, true, err
	}
	if listSHA != o.ManifestSHA256 || m.ManifestSHA256 != o.ManifestSHA256 {
		_ = dir.Remove(localList)
		return 0, true, fmt.Errorf("%w: cas file list sha256 %s (cas %s); want %s", errCopyMismatch, listSHA, m.ManifestSHA256, o.ManifestSHA256)
	}

	lf, err := dir.Open(localList)
	if err != nil {
		return 0, true, err
	}
	want, err := parseManifestFile(lf)
	lf.Close()
	if err != nil {
		return 0, true, err
	}

	blobPaths := make(map[string]bool, len(m.Blobs))
	for _, b := range m.Blobs {
		blobPaths[b.Path] = true
	}

	inlineSrc, from, err := open(m.InlinePack, 0)
	if err != nil {
		return 0, true, err
	}
	defer inlineSrc.Close()
	if from != 0 {
		return 0, true, fmt.Errorf("%s was read from byte %d, not from its start", m.InlinePack, from)
	}
	read := &hashedReader{r: io.LimitReader(ctxReader{ctx, inlineSrc}, m.InlineBytes+1), h: sha256.New()}
	opts.stream = true
	total, seen, err := unpackFromFiltered(ctx, dir, localList, read, into, opts, blobPaths)
	if err == nil {
		_, err = io.Copy(io.Discard, read)
	}
	if err != nil {
		if errors.Is(err, errInputMismatch) {
			err = fmt.Errorf("%w: %w", errCopyMismatch, err)
		}
		return total, true, err
	}
	if sum := hex.EncodeToString(read.h.Sum(nil)); read.n != m.InlineBytes || sum != m.InlineSHA256 {
		return total, true, fmt.Errorf("%w: inline pack %d bytes sha %s; want %d bytes sha %s", errCopyMismatch, read.n, sum, m.InlineBytes, m.InlineSHA256)
	}

	for _, b := range m.Blobs {
		w, ok := want[b.Path]
		if !ok {
			return total, true, fmt.Errorf("%w: blob %s is not in the file list", errCopyMismatch, b.Path)
		}
		var rc io.ReadCloser
		var enc string
		if o.Source.Local {
			rc, enc, _, err = openBlobFile(srcRoot, b.SHA256, b.Encoding)
		} else {
			rc, enc, err = e.fetchRemoteBlob(ctx, o, b.SHA256)
		}
		if err != nil {
			return total, true, err
		}
		n, uerr := unpackCASBlob(ctx, rc, enc, b, w, into, opts)
		rc.Close()
		if uerr != nil {
			if errors.Is(uerr, errInputMismatch) {
				uerr = fmt.Errorf("%w: %w", errCopyMismatch, uerr)
			}
			return total, true, uerr
		}
		seen[b.Path] = true
		total += n
	}
	for name := range want {
		if !seen[name] {
			return total, true, fmt.Errorf("%w: %s is listed but missing from cas copy", errCopyMismatch, name)
		}
	}
	return total, true, nil
}

func (e *storeWorker) copyCASReplica(ctx context.Context, root string, dir *os.Root, dirPath string, o store.CopyOrder, served map[string]servedStore, made store.CopyMade) (store.CopyMade, bool, error) {
	if o.Source.Month == "" {
		return made, false, nil
	}
	var m CASManifest
	var open func(string, int64) (io.ReadCloser, int64, error)
	var srcRoot string
	if o.Source.Local {
		src, ok := served[o.Source.StoreID]
		if !ok || !src.usable || src.decl.Root != o.Source.Root {
			return made, false, nil
		}
		srcRoot = src.decl.Root
		if !hasCASCopy(srcRoot, o.Source.Month, o.ObjectID) {
			return made, false, nil
		}
		var err error
		open, err = e.packSource(ctx, o, served)
		if err != nil {
			return made, true, err
		}
		md, err := openDirPath(filepath.Join(filepath.Clean(srcRoot), objectsDirName, o.Source.Month), false)
		if err != nil {
			return made, true, err
		}
		var exists bool
		m, exists, err = readCASManifest(md, o.ObjectID)
		md.Close()
		if err != nil || !exists {
			return made, true, err
		}
	} else {
		var err error
		open, err = e.packSource(ctx, o, served)
		if err != nil {
			return made, false, nil
		}
		rc, _, err := open(o.ObjectID+casSuffix, 0)
		if err != nil {
			return made, false, nil
		}
		body, rerr := io.ReadAll(io.LimitReader(ctxReader{ctx, rc}, 64<<20))
		rc.Close()
		if rerr != nil {
			return made, true, rerr
		}
		if err := json.Unmarshal(body, &m); err != nil || m.Format != casFormat || m.ObjectID != o.ObjectID {
			return made, true, fmt.Errorf("%w: remote cas manifest %s invalid", errCopyMismatch, o.ObjectID)
		}
	}

	packName := o.ObjectID + packSuffix
	listName := packName + manifestSuffix
	if err := writeFrom(ctx, dir, listName+partialSuffix, open, listName, false, -1); err != nil {
		return made, true, err
	}
	listSHA, _, _, err := hashUncachedFile(dir, listName+partialSuffix, filepath.Join(dirPath, listName+partialSuffix))
	if err != nil {
		return made, true, err
	}
	if listSHA != o.ManifestSHA256 || m.ManifestSHA256 != o.ManifestSHA256 {
		_ = dir.Remove(listName + partialSuffix)
		return made, true, fmt.Errorf("%w: replica cas file list sha256 %s; want %s", errCopyMismatch, listSHA, o.ManifestSHA256)
	}
	if err := writeFrom(ctx, dir, m.InlinePack+partialSuffix, open, m.InlinePack, true, m.InlineBytes); err != nil {
		return made, true, err
	}
	inSHA, inBytes, _, err := hashUncachedFile(dir, m.InlinePack+partialSuffix, filepath.Join(dirPath, m.InlinePack+partialSuffix))
	if err != nil {
		return made, true, err
	}
	if inSHA != m.InlineSHA256 || inBytes != m.InlineBytes {
		_ = removeNames(dir, listName+partialSuffix, m.InlinePack+partialSuffix)
		return made, true, fmt.Errorf("%w: replica inline pack %d bytes sha %s; want %d bytes sha %s", errCopyMismatch, inBytes, inSHA, m.InlineBytes, m.InlineSHA256)
	}

	rRoot, err := openDirPath(filepath.Clean(root), false)
	if err != nil {
		return made, true, err
	}
	defer rRoot.Close()
	blobsRoot, err := openMade(rRoot, blobsDirName)
	if err != nil {
		return made, true, err
	}
	defer blobsRoot.Close()

	for i := range m.Blobs {
		b := &m.Blobs[i]
		if enc, sz, ok, err := findExistingBlob(blobsRoot, b.SHA256); err != nil {
			return made, true, err
		} else if ok {
			b.Encoding = enc
			b.StoredBytes = sz
			continue
		}
		var rc io.ReadCloser
		var enc string
		if o.Source.Local {
			rc, enc, _, err = openBlobFile(srcRoot, b.SHA256, b.Encoding)
		} else {
			rc, enc, err = e.fetchRemoteBlob(ctx, o, b.SHA256)
		}
		if err != nil {
			return made, true, err
		}
		if err := copyEncodedBlob(blobsRoot, b.SHA256, enc, b.Bytes, rc); err != nil {
			rc.Close()
			return made, true, err
		}
		rc.Close()
		if fenc, sz, ok, err := findExistingBlob(blobsRoot, b.SHA256); err == nil && ok {
			b.Encoding = fenc
			b.StoredBytes = sz
		}
	}

	body, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return made, true, err
	}
	casName := o.ObjectID + casSuffix
	if err := writeRootFile(dir, casName+partialSuffix, append(body, '\n')); err != nil {
		return made, true, err
	}
	for _, pair := range [][2]string{{listName + partialSuffix, listName}, {m.InlinePack + partialSuffix, m.InlinePack}, {casName + partialSuffix, casName}} {
		if err := dir.Rename(pair[0], pair[1]); err != nil {
			return made, true, err
		}
	}
	if err := syncRenamed(dir, listName, m.InlinePack, casName); err != nil {
		return made, true, err
	}
	msha, _, err := verifyCASCopy(root, o.Month, o.ObjectID, o.ManifestSHA256)
	if err != nil {
		return made, true, err
	}
	made.ManifestSHA256 = msha
	made.SHA256 = o.PackSHA256
	made.Bytes = o.PackBytes
	return made, true, nil
}

func copyEncodedBlob(blobsRoot *os.Root, sha, enc string, wantBytes int64, src io.Reader) error {
	if enc != casEncodingZstd && enc != casEncodingRaw {
		return fmt.Errorf("%w: unsupported blob encoding %q", errCopyMismatch, enc)
	}
	bucket, err := openMade(blobsRoot, sha[:2])
	if err != nil {
		return err
	}
	defer bucket.Close()
	finalName := sha + "." + enc
	tmpName := fmt.Sprintf("%s.%d%s", finalName, time.Now().UnixNano(), partialSuffix)
	f, err := bucket.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			f.Close()
			_ = bucket.Remove(tmpName)
		}
	}()
	if _, err := io.Copy(f, src); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	vf, err := bucket.Open(tmpName)
	if err != nil {
		return err
	}
	var vr io.Reader = vf
	var zr *zstd.Decoder
	if enc == casEncodingZstd {
		zr, err = zstd.NewReader(vf, zstd.WithDecoderConcurrency(1))
		if err != nil {
			vf.Close()
			return err
		}
		vr = zr
	}
	h := sha256.New()
	n, rerr := io.Copy(h, io.LimitReader(vr, wantBytes+1))
	if zr != nil {
		zr.Close()
	}
	vf.Close()
	if rerr != nil {
		return rerr
	}
	if n != wantBytes || hex.EncodeToString(h.Sum(nil)) != sha {
		return fmt.Errorf("%w: copied blob %s mismatch (%d bytes, sha %s)", errCopyMismatch, sha, n, hex.EncodeToString(h.Sum(nil)))
	}
	if err := bucket.Rename(tmpName, finalName); err != nil {
		if _, _, ok, ferr := findExistingBlob(blobsRoot, sha); ferr == nil && ok {
			_ = bucket.Remove(tmpName)
			committed = true
			return nil
		}
		return err
	}
	committed = true
	_ = syncRenamed(bucket, finalName)
	return nil
}
