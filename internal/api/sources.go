package api

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"kairo/internal/sourcesnap"
	"kairo/internal/store"
)

const maxSourcePack = 4 << 30

type SourceUpload struct {
	ID           string `json:"id"`
	List         string `json:"list"`
	ListSHA256   string `json:"list_sha256"`
	PackBytes    int64  `json:"pack_bytes"`
	PackSHA256   string `json:"pack_sha256"`
	Files        int64  `json:"files"`
	ContentBytes int64  `json:"content_bytes"`
	Skipped      int64  `json:"skipped"`
	Project      string `json:"project,omitempty"`
	SourceName   string `json:"source_name,omitempty"`
	OriginHost   string `json:"origin_host,omitempty"`
	OriginRoot   string `json:"origin_root,omitempty"`
	GitHead      string `json:"git_head,omitempty"`
	GitDirty     *bool  `json:"git_dirty,omitempty"`
}

func (s *Server) sourceDir() (string, error) {
	if s.SourceDirectory == "" {
		return "", errors.New("this daemon keeps no code snapshots (source_directory is not set)")
	}
	if err := os.MkdirAll(s.SourceDirectory, 0o755); err != nil {
		return "", err
	}
	return s.SourceDirectory, nil
}

func (s *Server) uploadSource(w http.ResponseWriter, r *http.Request) {
	if s.ObserveOnly {
		writeError(w, errObserveOnly)
		return
	}
	dir, err := s.sourceDir()
	if err != nil {
		writeError(w, err)
		return
	}
	reader, err := r.MultipartReader()
	if err != nil {
		writeError(w, fmt.Errorf("a snapshot is sent as multipart/form-data: %w", err))
		return
	}
	part, err := reader.NextPart()
	if err != nil || part.FormName() != "meta" {
		writeError(w, errors.New(`a snapshot's first part is "meta"`))
		return
	}
	var meta SourceUpload
	dec := json.NewDecoder(io.LimitReader(part, 512<<20))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&meta); err != nil {
		writeError(w, fmt.Errorf("meta: %w", err))
		return
	}
	if err := mayChange(r, meta.Project); err != nil {
		writeError(w, err)
		return
	}
	if !sourcesnap.ValidID(meta.ID) {
		writeError(w, fmt.Errorf("%q is not a snapshot id", meta.ID))
		return
	}
	snap := store.SourceSnapshot{ID: meta.ID, PackBytes: meta.PackBytes, PackSHA256: meta.PackSHA256, ListSHA256: meta.ListSHA256, List: meta.List,
		Files: meta.Files, ContentBytes: meta.ContentBytes, Skipped: meta.Skipped, Project: meta.Project, SourceName: meta.SourceName,
		OriginHost: meta.OriginHost, OriginRoot: meta.OriginRoot, GitHead: meta.GitHead, GitDirty: meta.GitDirty, CreatedBy: tokenName(r)}
	if err = store.CheckSourceSnapshot(snap); err != nil {
		writeError(w, err)
		return
	}
	s.sourceMu.Lock()
	known, err := s.Store.SourceSnapshotByID(r.Context(), meta.ID)
	if err == nil && known.PrunedAt == "" {
		err = s.Store.TouchSourceSnapshot(r.Context(), meta.ID)
	}
	s.sourceMu.Unlock()
	if err == nil && known.PrunedAt == "" {
		writeJSON(w, http.StatusOK, map[string]any{"id": meta.ID, "stored": false})
		return
	} else if err != nil && !errors.Is(err, store.ErrNotFound) {
		writeError(w, err)
		return
	}
	if part, err = reader.NextPart(); err != nil || part.FormName() != "pack" {
		writeError(w, errors.New(`a snapshot's second part is "pack"`))
		return
	}
	tmp, err := os.CreateTemp(dir, meta.ID+"-*.partial")
	if err != nil {
		writeError(w, err)
		return
	}
	defer func() {
		tmp.Close()
		_ = os.Remove(tmp.Name())
	}()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), io.LimitReader(part, maxSourcePack+1))
	if err == nil {
		err = tmp.Sync()
	}
	if err != nil {
		writeError(w, err)
		return
	}
	if n != meta.PackBytes || hex.EncodeToString(h.Sum(nil)) != meta.PackSHA256 {
		writeError(w, fmt.Errorf("%w: the pack sent is %d bytes, sha256 %s; said %d bytes, sha256 %s", store.ErrSourceInvalid, n, hex.EncodeToString(h.Sum(nil)), meta.PackBytes, meta.PackSHA256))
		return
	}
	if err = checkSourcePack(tmp.Name(), meta.List); err != nil {
		writeError(w, fmt.Errorf("%w: %v", store.ErrSourceInvalid, err))
		return
	}
	if err = tmp.Close(); err != nil {
		writeError(w, err)
		return
	}
	s.sourceMu.Lock()
	defer s.sourceMu.Unlock()
	if known, err := s.Store.SourceSnapshotByID(r.Context(), meta.ID); err == nil && known.PrunedAt == "" {
		writeJSON(w, http.StatusOK, map[string]any{"id": meta.ID, "stored": false})
		return
	} else if err != nil && !errors.Is(err, store.ErrNotFound) {
		writeError(w, err)
		return
	}
	pack := filepath.Join(dir, meta.ID+".tar.zst")
	if err = writeFileAtomic(pack+".files.tsv", []byte(meta.List)); err != nil {
		writeError(w, err)
		return
	}
	if err = os.Rename(tmp.Name(), pack); err != nil {
		writeError(w, err)
		return
	}
	if err = s.Store.RecordSourceSnapshot(r.Context(), snap); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"id": meta.ID, "stored": true})
}

func (s *Server) PruneSources(ctx context.Context, before time.Time) ([]string, int64, error) {
	if s.ObserveOnly || s.SourceDirectory == "" {
		return nil, 0, nil
	}
	s.pruneMu.Lock()
	defer s.pruneMu.Unlock()
	s.sourceMu.Lock()
	defer s.sourceMu.Unlock()
	pruned, freed, err := s.Store.PruneSourceSnapshots(ctx, before)
	if err != nil {
		return pruned, freed, err
	}
	entries, err := os.ReadDir(s.SourceDirectory)
	if err != nil {
		return pruned, freed, err
	}
	var present []string
	seen := map[string]bool{}
	for _, e := range entries {
		if id, ok := strings.CutSuffix(strings.TrimSuffix(e.Name(), ".files.tsv"), ".tar.zst"); ok && sourcesnap.ValidID(id) && !seen[id] {
			seen[id] = true
			present = append(present, id)
		}
	}
	gone, err := s.Store.PrunedSources(ctx, present)
	if err != nil {
		return pruned, freed, err
	}
	for id := range gone {
		pack := filepath.Join(s.SourceDirectory, id+".tar.zst")
		for _, path := range []string{pack, pack + ".files.tsv"} {
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return pruned, freed, err
			}
		}
	}
	return pruned, freed, nil
}

func writeFileAtomic(path string, body []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+"-*.partial")
	if err != nil {
		return err
	}
	_, err = f.Write(body)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}

func checkSourcePack(path, list string) error {
	files, err := sourcesnap.Parse(list)
	if err != nil {
		return err
	}
	want := make(map[string]sourcesnap.File, len(files))
	for _, f := range files {
		want[sourcesnap.Unescape(f.Path)] = f
	}
	fh, err := os.Open(path)
	if err != nil {
		return err
	}
	defer fh.Close()
	zr, err := zstd.NewReader(fh)
	if err != nil {
		return err
	}
	defer zr.Close()
	tr := tar.NewReader(zr)
	seen := map[string]bool{}
	for {
		hd, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		switch hd.Typeflag {
		case tar.TypeDir:
			continue
		case tar.TypeReg:
		default:
			return fmt.Errorf("%s is neither a directory nor a regular file", hd.Name)
		}
		f, ok := want[hd.Name]
		if !ok || seen[hd.Name] {
			return fmt.Errorf("%s is not in the file list (or twice in the pack)", hd.Name)
		}
		h := sha256.New()
		n, err := io.Copy(h, tr)
		if err != nil {
			return err
		}
		if fmt.Sprint(n) != f.Bytes || hex.EncodeToString(h.Sum(nil)) != f.SHA256 {
			return fmt.Errorf("%s is %d bytes, sha256 %s; listed %s bytes, sha256 %s", hd.Name, n, hex.EncodeToString(h.Sum(nil)), f.Bytes, f.SHA256)
		}
		seen[hd.Name] = true
	}
	if len(seen) != len(want) {
		return fmt.Errorf("%d files listed, %d in the pack", len(want), len(seen))
	}
	return nil
}

func (s *Server) listSources(w http.ResponseWriter, r *http.Request) {
	values, err := s.Store.ListSourceSnapshots(r.Context(), r.URL.Query().Get("project"), queryInt(r, "limit", 100))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sources": values})
}

func (s *Server) getSource(w http.ResponseWriter, r *http.Request) {
	value, err := s.Store.SourceSnapshotByID(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"source": value})
}

func (s *Server) agentSourceFile(w http.ResponseWriter, r *http.Request) {
	id, file := r.PathValue("id"), r.PathValue("file")
	if !sourcesnap.ValidID(id) || file != "pack" && file != "list" {
		writeError(w, store.ErrNotFound)
		return
	}
	node := principalOf(r).NodeID
	if needed, err := s.Store.SourceNeededOnNode(r.Context(), id, node); err != nil || !needed {
		if err == nil {
			err = fmt.Errorf("%w: no reservation or attempt on node %s runs code snapshot %s", ErrForbidden, node, id)
		}
		writeError(w, err)
		return
	}
	if known, err := s.Store.SourceSnapshotByID(r.Context(), id); err != nil || known.PrunedAt != "" {
		if err == nil {
			err = store.ErrNotFound
		}
		writeError(w, err)
		return
	}
	name := id + ".tar.zst"
	if file == "list" {
		name += ".files.tsv"
	}
	f, err := os.Open(filepath.Join(s.SourceDirectory, name))
	if errors.Is(err, os.ErrNotExist) {
		writeError(w, store.ErrNotFound)
		return
	}
	if err != nil {
		writeError(w, err)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = io.Copy(w, f)
}

func tokenName(r *http.Request) string { return principalOf(r).Name }
