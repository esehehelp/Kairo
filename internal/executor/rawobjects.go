package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"kairo/internal/loader"
	"kairo/internal/orchestration"
	"kairo/internal/store"
)

const objectFilePrefix = "/object/"

type rawOrigin struct{ c *rawCache }

func (o rawOrigin) ReadFrom(ctx context.Context, f loader.File, offset int64) (io.ReadCloser, error) {
	if isObjectURL(f.URL) {
		return o.c.readObjectFile(ctx, f.URL, offset)
	}
	return loader.HTTPOrigin{TokenFile: o.c.w.HFTokenFile}.ReadFrom(ctx, f, offset)
}

func (o rawOrigin) String() string { return "upstream" }

func isObjectURL(u string) bool {
	_, _, ok := orchestration.ParseObjectFileURL(u)
	return ok
}

func (c *rawCache) readObjectFile(ctx context.Context, fileURL string, offset int64) (io.ReadCloser, error) {
	objectID, rel, _ := orchestration.ParseObjectFileURL(fileURL)
	sources, err := c.w.Store.ObjectFileSources(ctx, c.w.ID, fileURL)
	if err != nil {
		return nil, err
	}
	if l := sources.Local; l != nil {
		if !c.w.servesLocally(l.StoreID, l.Root) {
			return nil, fmt.Errorf("object %s is on store %s at %s, which this executor does not serve here", objectID, l.StoreID, l.Root)
		}
		f, err := openPlacedFile(l.Root, objectID, rel)
		if err != nil {
			return nil, err
		}
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			f.Close()
			return nil, err
		}
		return f, nil
	}
	var failures []string
	for _, src := range sources.Peers {
		body, err := c.openObjectAtPeer(ctx, src, objectID, rel, offset)
		if err == nil {
			c.w.Logger.Info("object file read from another node", "url", fileURL, "node_id", src.NodeID, "offset", offset)
			return body, nil
		}
		failures = append(failures, err.Error())
	}
	if sources.Wait != "" {
		c.w.soon(&c.w.fetches)
		return nil, errors.New(sources.Wait)
	}
	return nil, fmt.Errorf("%s: no node gave it: %s", fileURL, strings.Join(failures, "; "))
}

func (c *rawCache) openObjectAtPeer(ctx context.Context, src store.ObjectFileSource, objectID, rel string, offset int64) (io.ReadCloser, error) {
	if c.w.PackClient == nil {
		return nil, errors.New("this agent reads no other node's files (no transfer client)")
	}
	rctx, cancel := context.WithCancel(ctx)
	stall := time.AfterFunc(stallTimeout, cancel)
	giveUp := func() {
		stall.Stop()
		cancel()
	}
	parts := strings.Split(rel, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, "https://"+src.Addr+objectFilePrefix+objectID+"/"+strings.Join(parts, "/"), nil)
	if err != nil {
		giveUp()
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+src.Token)
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}
	resp, err := c.w.PackClient.Do(req)
	if err != nil {
		giveUp()
		return nil, err
	}
	want := http.StatusOK
	if offset > 0 {
		want = http.StatusPartialContent
	}
	if resp.StatusCode != want {
		text, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		giveUp()
		return nil, fmt.Errorf("object file from node %s: %s: %s", src.NodeID, resp.Status, strings.TrimSpace(string(text)))
	}
	return &watchedBody{ReadCloser: resp.Body, stall: stall, cancel: cancel}, nil
}

func (e *storeWorker) servesLocally(storeID, root string) bool {
	for _, s := range e.servedStores() {
		if _, isLocal := s.fs.(localStoreFS); isLocal && s.usable && s.decl.ID == storeID && s.decl.Root == root {
			return true
		}
	}
	return false
}

func (p *PackServer) serveObjectFile(w http.ResponseWriter, r *http.Request, rest string) {
	objectID, rel, ok := strings.Cut(rest, "/")
	if !ok || !validScratchID(objectID) || !isObjectURL(orchestration.ObjectFileURL(objectID, rel)) {
		http.NotFound(w, r)
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	read, err := p.Store.AuthorizeObjectRead(r.Context(), p.NodeID, objectID, rel, token)
	if err != nil {
		p.warn(objectID, "object file read refused", "remote", r.RemoteAddr, "path", rel, "error", err)
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	served := false
	for _, e := range p.Executors {
		served = served || e.storeWork().servesLocally(read.StoreID, read.Root)
	}
	if !served {
		http.Error(w, "the object's store is not served here", http.StatusNotFound)
		return
	}
	f, err := openPlacedFile(read.Root, objectID, rel)
	if err != nil {
		p.warn(objectID, "object file not opened", "path", rel, "error", err)
		http.NotFound(w, r)
		return
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, filepath.Base(rel), fi.ModTime(), f)
}

func openPlacedFile(root, objectID, rel string) (*os.File, error) {
	if !validScratchID(objectID) || !isObjectURL(orchestration.ObjectFileURL(objectID, rel)) {
		return nil, fmt.Errorf("%w: object %q file %q", errOutsideRoot, objectID, rel)
	}
	dir, err := openDirPath(filepath.Join(filepath.Clean(root), "inputs", objectID), false)
	if err != nil {
		return nil, err
	}
	parts := strings.Split(rel, "/")
	for _, part := range parts[:len(parts)-1] {
		next, err := openPlainDir(dir, part)
		dir.Close()
		if err != nil {
			return nil, err
		}
		dir = next
	}
	defer dir.Close()
	name := parts[len(parts)-1]
	fi, err := dir.Lstat(name)
	if err != nil {
		return nil, err
	}
	if isLink(fi) || !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %s is not a regular file", errScratchLink, rel)
	}
	f, err := dir.OpenFile(name, os.O_RDONLY|markerOpenFlags, 0)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err != nil || !opened.Mode().IsRegular() || !os.SameFile(fi, opened) {
		f.Close()
		return nil, fmt.Errorf("%w: %s", errRaced, rel)
	}
	return f, nil
}

func (e *storeWorker) sendList(ctx context.Context, s servedStore, o store.CopyOrder) {
	if _, isLocal := s.fs.(localStoreFS); !isLocal {
		return
	}
	list, err := readCopyList(s.decl.Root, o.Month, o.ObjectID)
	if err == nil {
		err = e.Store.KeepIdentity(ctx, e.ID, o.ObjectID, o.StoreID, list)
	}
	if err != nil {
		e.copyProblem(o.ObjectID, "file list not sent", err)
		return
	}
	e.copyProblem(o.ObjectID, "", nil)
	e.Logger.Info("file list sent", "object_id", o.ObjectID, "store_id", o.StoreID)
}
