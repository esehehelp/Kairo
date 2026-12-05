package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"kairo/internal/loader"
	"kairo/internal/store"
)

const rawPeerPrefix = "/raw/"

func (c *rawCache) rawSources(ctx context.Context, url string) []store.RawSource {
	if c.w.PackClient == nil {
		return nil
	}
	sources, err := c.w.Store.RawSources(ctx, c.w.ID, url)
	if err != nil {
		c.w.Logger.Info("other nodes keeping a raw file not asked", "url", url, "error", err)
		return nil
	}
	return sources
}

func (c *rawCache) openAtPeer(ctx context.Context, src store.RawSource, sha256 string) (io.ReadCloser, error) {
	rctx, cancel := context.WithCancel(ctx)
	stall := time.AfterFunc(stallTimeout, cancel)
	giveUp := func() {
		stall.Stop()
		cancel()
	}
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, "https://"+src.Addr+rawPeerPrefix+sha256, nil)
	if err != nil {
		giveUp()
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+src.Token)
	resp, err := c.w.PackClient.Do(req)
	if err != nil {
		giveUp()
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		text, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		giveUp()
		return nil, fmt.Errorf("raw file from node %s: %s: %s", src.NodeID, resp.Status, strings.TrimSpace(string(text)))
	}
	return &watchedBody{ReadCloser: resp.Body, stall: stall, cancel: cancel}, nil
}

func (c *rawCache) fetchInto(ctx context.Context, declared, canonical loader.File, found bool, reserved int64) (loader.File, string, error) {
	start := time.Now()
	for {
		identity, partial, peers, err := c.fetchOnce(ctx, declared, canonical, found, reserved)
		if err == nil || peers == 0 || errors.Is(err, syscall.ENOSPC) || errors.Is(err, errPastReserved) || errors.Is(err, loader.ErrChanged) || ctx.Err() != nil || time.Since(start) > rawFlightGiveUp {
			return identity, partial, err
		}
		c.w.Logger.Warn("raw file not fetched upstream: asking the other nodes keeping it again", "url", declared.URL, "nodes", peers, "error", err)
	}
}

func (c *rawCache) fetchOnce(ctx context.Context, declared, canonical loader.File, found bool, reserved int64) (loader.File, string, int, error) {
	var sources []store.RawSource
	if found {
		sources = c.rawSources(ctx, declared.URL)
		for _, src := range sources {
			identity, partial, err := c.readInto(ctx, declared, canonical, found, reserved, func(ctx context.Context, _ loader.File) (io.ReadCloser, error) {
				return c.openAtPeer(ctx, src, canonical.SHA256)
			})
			if err == nil {
				c.w.Logger.Info("raw file read from another node", "url", declared.URL, "node_id", src.NodeID, "bytes", identity.Size)
				return identity, partial, len(sources), nil
			}
			if errors.Is(err, syscall.ENOSPC) || ctx.Err() != nil {
				return loader.File{}, "", len(sources), err
			}
			c.w.Logger.Warn("raw file not read from another node", "url", declared.URL, "node_id", src.NodeID, "error", err)
		}
	}
	upstream := c.fetch
	if len(sources) != 0 && c.again > 0 {
		short := *c.fetch
		short.GiveUp = c.again
		upstream = &short
	}
	identity, partial, err := c.readInto(ctx, declared, canonical, found, reserved, func(ctx context.Context, read loader.File) (io.ReadCloser, error) {
		return upstream.Open(ctx, read, 0)
	})
	return identity, partial, len(sources), err
}

func (p *PackServer) serveRaw(w http.ResponseWriter, r *http.Request, sha256 string) {
	if !sha256Name.MatchString(sha256) {
		http.NotFound(w, r)
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	read, err := p.Store.AuthorizeRawRead(r.Context(), p.NodeID, sha256, token)
	if err != nil {
		p.warn(sha256, "raw read refused", "remote", r.RemoteAddr, "error", err)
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
	if root == "" {
		http.Error(w, "the raw file's store is not served here", http.StatusNotFound)
		return
	}
	f, err := openRawFile(root, sha256)
	if err != nil {
		p.warn(sha256, "raw file not opened", "error", err)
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
	http.ServeContent(w, r, sha256, fi.ModTime(), f)
}

func openRawFile(root, sha256 string) (*os.File, error) {
	if !sha256Name.MatchString(sha256) {
		return nil, fmt.Errorf("%w: raw file %q", errOutsideRoot, sha256)
	}
	r, err := openDirPath(filepath.Clean(root), false)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	dir, err := openPlainDir(r, rawDirName)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	fi, err := dir.Lstat(sha256)
	if err != nil {
		return nil, err
	}
	if isLink(fi) || !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %s is not a regular file", errScratchLink, sha256)
	}
	f, err := dir.OpenFile(sha256, os.O_RDONLY|markerOpenFlags, 0)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err != nil || !opened.Mode().IsRegular() || !os.SameFile(fi, opened) {
		f.Close()
		return nil, fmt.Errorf("%w: %s", errRaced, sha256)
	}
	return f, nil
}
