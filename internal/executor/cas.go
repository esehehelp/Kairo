package executor

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"kairo/internal/machine"
	"kairo/internal/store"
)

const (
	casFormat         = "kairo cas 1"
	casSuffix         = ".cas.json"
	casInlineSuffix   = ".inline.tar.zst"
	blobsDirName      = "blobs"
	blobRoutePrefix   = "/blobs/"
	casEncodingZstd   = "zst"
	casEncodingRaw    = "raw"
	defaultCASGCGrace = 10 * time.Minute
)

type CASBlobEntry struct {
	Path        string `json:"path"`
	Bytes       int64  `json:"bytes"`
	SHA256      string `json:"sha256"`
	Mode        int64  `json:"mode"`
	MtimeNS     int64  `json:"mtime_ns"`
	Encoding    string `json:"encoding"`
	StoredBytes int64  `json:"stored_bytes"`
}

type CASManifest struct {
	Format         string         `json:"format"`
	ObjectID       string         `json:"object_id"`
	ManifestSHA256 string         `json:"manifest_sha256"`
	InlinePack     string         `json:"inline_pack"`
	InlineSHA256   string         `json:"inline_sha256"`
	InlineBytes    int64          `json:"inline_bytes"`
	Blobs          []CASBlobEntry `json:"blobs"`
}

type CompactObjectResult struct {
	ObjectID        string `json:"object_id"`
	Month           string `json:"month"`
	AlreadyCAS      bool   `json:"already_cas,omitempty"`
	BelowThreshold  bool   `json:"below_threshold,omitempty"`
	Compacted       bool   `json:"compacted,omitempty"`
	BeforeBytes     int64  `json:"before_bytes"`
	InlineBytes     int64  `json:"inline_bytes"`
	NewBlobBytes    int64  `json:"new_blob_bytes"`
	ReusedBlobBytes int64  `json:"reused_blob_bytes"`
	BlobsCreated    int    `json:"blobs_created"`
	BlobsReused     int    `json:"blobs_reused"`
	RawBlobs        int    `json:"raw_blobs"`
	ZstdBlobs       int    `json:"zstd_blobs"`
}

type GCBlobsResult struct {
	LiveBlobs      int   `json:"live_blobs"`
	DeletedBlobs   int   `json:"deleted_blobs"`
	ReclaimedBytes int64 `json:"reclaimed_bytes"`
}

type CompactStoreResult struct {
	Root           string        `json:"root"`
	ThresholdBytes int64         `json:"threshold_bytes"`
	DryRun         bool          `json:"dry_run"`
	ScannedObjects int           `json:"scanned_objects"`
	AlreadyCAS     int           `json:"already_cas"`
	BelowThreshold int           `json:"below_threshold"`
	Compacted      int           `json:"compacted"`
	BeforeBytes    int64         `json:"before_bytes"`
	AfterBytes     int64         `json:"after_bytes"`
	SavedBytes     int64         `json:"saved_bytes"`
	BlobsCreated   int           `json:"blobs_created"`
	BlobsReused    int           `json:"blobs_reused"`
	RawBlobs       int           `json:"raw_blobs"`
	ZstdBlobs      int           `json:"zstd_blobs"`
	GC             GCBlobsResult `json:"gc"`
}

type manifestEntry struct {
	size  int64
	mtime int64
	sha   string
}

func isHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isPrecompressedHeader(head []byte) bool {
	if len(head) >= 4 && head[0] == 0x28 && head[1] == 0xB5 && head[2] == 0x2F && head[3] == 0xFD {
		return true
	}
	if len(head) >= 2 && head[0] == 0x1F && head[1] == 0x8B {
		return true
	}
	if len(head) >= 10 && head[0] == 0x50 && head[1] == 0x4B && head[2] == 0x03 && head[3] == 0x04 {
		return head[8] != 0 || head[9] != 0
	}
	if len(head) >= 6 && head[0] == 0xFD && head[1] == 0x37 && head[2] == 0x7A && head[3] == 0x58 && head[4] == 0x5A && head[5] == 0x00 {
		return true
	}
	if len(head) >= 3 && head[0] == 0x42 && head[1] == 0x5A && head[2] == 0x68 {
		return true
	}
	if len(head) >= 6 && head[0] == 0x37 && head[1] == 0x7A && head[2] == 0xBC && head[3] == 0xAF && head[4] == 0x27 && head[5] == 0x1C {
		return true
	}
	if len(head) >= 4 && head[0] == 'P' && head[1] == 'A' && head[2] == 'R' && head[3] == '1' {
		return true
	}
	if len(head) >= 8 && head[0] == 0x89 && head[1] == 'P' && head[2] == 'N' && head[3] == 'G' && head[4] == 0x0D && head[5] == 0x0A && head[6] == 0x1A && head[7] == 0x0A {
		return true
	}
	if len(head) >= 3 && head[0] == 0xFF && head[1] == 0xD8 && head[2] == 0xFF {
		return true
	}
	if len(head) >= 4 && head[0] == 0x04 && head[1] == 0x22 && head[2] == 0x4D && head[3] == 0x18 {
		return true
	}
	return false
}

func parseManifestFile(r io.Reader) (map[string]manifestEntry, error) {
	want := map[string]manifestEntry{}
	lines := bufio.NewScanner(r)
	lines.Buffer(make([]byte, 1<<20), 1<<20)
	first := true
	for lines.Scan() {
		if first {
			first = false
			if lines.Text() != manifestHeader {
				return nil, fmt.Errorf("%w: not a file list Kairo wrote", errInputMismatch)
			}
			continue
		}
		fields := strings.Split(lines.Text(), "\t")
		if len(fields) != 4 {
			return nil, fmt.Errorf("%w: line %q", errInputMismatch, lines.Text())
		}
		size, err1 := strconv.ParseInt(fields[1], 10, 64)
		mtime, err2 := strconv.ParseInt(fields[3], 10, 64)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("%w: line %q", errInputMismatch, lines.Text())
		}
		want[unescapeListPath(fields[0])] = manifestEntry{size: size, mtime: mtime, sha: fields[2]}
	}
	if err := lines.Err(); err != nil {
		return nil, err
	}
	return want, nil
}

func findExistingBlob(blobsDir *os.Root, sha string) (encoding string, storedBytes int64, ok bool, err error) {
	if !isHexSHA256(sha) {
		return "", 0, false, fmt.Errorf("invalid blob sha256 %q", sha)
	}
	bucket, err := openPlainDir(blobsDir, sha[:2])
	if errors.Is(err, fs.ErrNotExist) {
		return "", 0, false, nil
	}
	if err != nil {
		return "", 0, false, err
	}
	defer bucket.Close()
	for _, enc := range []string{casEncodingZstd, casEncodingRaw} {
		fi, err := bucket.Lstat(sha + "." + enc)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", 0, false, err
		}
		if fi.Mode().IsRegular() {
			return enc, fi.Size(), true, nil
		}
	}
	return "", 0, false, nil
}

func openBlobFile(root, sha, encoding string) (*os.File, string, int64, error) {
	if !isHexSHA256(sha) {
		return nil, "", 0, fmt.Errorf("%w: blob %q", errOutsideRoot, sha)
	}
	r, err := openDirPath(filepath.Clean(root), false)
	if err != nil {
		return nil, "", 0, err
	}
	defer r.Close()
	br, err := openPlainDir(r, blobsDirName)
	if err != nil {
		return nil, "", 0, err
	}
	defer br.Close()
	bucket, err := openPlainDir(br, sha[:2])
	if err != nil {
		return nil, "", 0, err
	}
	defer bucket.Close()
	encs := []string{casEncodingZstd, casEncodingRaw}
	if encoding == casEncodingZstd || encoding == casEncodingRaw {
		encs = []string{encoding}
	}
	for _, enc := range encs {
		name := sha + "." + enc
		fi, err := bucket.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, "", 0, err
		}
		if isLink(fi) || !fi.Mode().IsRegular() {
			return nil, "", 0, fmt.Errorf("%w: %s is not a regular file", errScratchLink, name)
		}
		f, err := bucket.OpenFile(name, os.O_RDONLY|markerOpenFlags, 0)
		if err != nil {
			return nil, "", 0, err
		}
		return f, enc, fi.Size(), nil
	}
	return nil, "", 0, fs.ErrNotExist
}

func readCASManifest(dir *os.Root, objectID string) (CASManifest, bool, error) {
	var m CASManifest
	f, err := dir.Open(objectID + casSuffix)
	if errors.Is(err, fs.ErrNotExist) {
		return m, false, nil
	}
	if err != nil {
		return m, false, err
	}
	defer f.Close()
	body, err := io.ReadAll(io.LimitReader(f, 64<<20))
	if err != nil {
		return m, false, err
	}
	if err := json.Unmarshal(body, &m); err != nil {
		return m, true, fmt.Errorf("%w: cas manifest %s: %v", errCopyMismatch, objectID, err)
	}
	if m.Format != casFormat || m.ObjectID != objectID {
		return m, true, fmt.Errorf("%w: cas manifest %s has format %q object %q", errCopyMismatch, objectID, m.Format, m.ObjectID)
	}
	return m, true, nil
}

func hasCASCopy(root, month, objectID string) bool {
	if !machine.ValidMonth(month) || !validScratchID(objectID) {
		return false
	}
	r, err := openDirPath(filepath.Join(filepath.Clean(root), objectsDirName, month), false)
	if err != nil {
		return false
	}
	defer r.Close()
	fi, err := r.Lstat(objectID + casSuffix)
	return err == nil && fi.Mode().IsRegular()
}

func writeCASBlob(blobsRoot *os.Root, sha string, wantBytes int64, r io.Reader, head []byte) (encoding string, storedBytes int64, reused bool, err error) {
	if !isHexSHA256(sha) {
		return "", 0, false, fmt.Errorf("invalid blob sha256 %q", sha)
	}
	if enc, sz, ok, err := findExistingBlob(blobsRoot, sha); err != nil {
		return "", 0, false, err
	} else if ok {
		h := sha256.New()
		n, err := io.Copy(h, io.MultiReader(bytes.NewReader(head), r))
		if err != nil {
			return "", 0, false, err
		}
		if n != wantBytes || hex.EncodeToString(h.Sum(nil)) != sha {
			return "", 0, false, fmt.Errorf("%w: blob %s content mismatch", errCopyMismatch, sha)
		}
		return enc, sz, true, nil
	}

	encoding = casEncodingZstd
	if isPrecompressedHeader(head) {
		encoding = casEncodingRaw
	}
	bucket, err := openMade(blobsRoot, sha[:2])
	if err != nil {
		return "", 0, false, err
	}
	defer bucket.Close()

	finalName := sha + "." + encoding
	tmpName := fmt.Sprintf("%s.%d%s", finalName, time.Now().UnixNano(), partialSuffix)
	f, err := bucket.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return "", 0, false, err
	}
	committed := false
	defer func() {
		if !committed {
			f.Close()
			_ = bucket.Remove(tmpName)
		}
	}()

	counted := &countWriter{}
	var dst io.Writer = io.MultiWriter(f, counted)
	var zw *zstd.Encoder
	if encoding == casEncodingZstd {
		zw, err = zstd.NewWriter(dst, zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
		if err != nil {
			return "", 0, false, err
		}
		dst = zw
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, h), io.MultiReader(bytes.NewReader(head), r))
	if zw != nil {
		if closeErr := zw.Close(); err == nil {
			err = closeErr
		}
	}
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return "", 0, false, err
	}
	if n != wantBytes || hex.EncodeToString(h.Sum(nil)) != sha {
		return "", 0, false, fmt.Errorf("%w: blob %s mismatch (%d bytes, sha %s)", errCopyMismatch, sha, n, hex.EncodeToString(h.Sum(nil)))
	}
	if err := bucket.Rename(tmpName, finalName); err != nil {
		if enc, sz, ok, ferr := findExistingBlob(blobsRoot, sha); ferr == nil && ok {
			_ = bucket.Remove(tmpName)
			committed = true
			return enc, sz, true, nil
		}
		return "", 0, false, err
	}
	committed = true
	_ = syncRenamed(bucket, finalName)
	return encoding, counted.n, false, nil
}

func CompactObjectCopy(ctx context.Context, root, month, objectID string, threshold int64, dryRun bool) (CompactObjectResult, error) {
	return compactObjectCopy(ctx, root, month, objectID, threshold, dryRun, nil)
}

func compactObjectCopy(ctx context.Context, root, month, objectID string, threshold int64, dryRun bool, seenBlobs map[string]int64) (CompactObjectResult, error) {
	res := CompactObjectResult{ObjectID: objectID, Month: month}
	if threshold <= 0 {
		res.BelowThreshold = true
		return res, nil
	}
	if !machine.ValidMonth(month) || !validScratchID(objectID) {
		return res, fmt.Errorf("%w: object %q, month %q", errOutsideRoot, objectID, month)
	}
	root = filepath.Clean(root)
	r, err := openDirPath(root, false)
	if err != nil {
		return res, err
	}
	defer r.Close()
	dir, err := openPlainDir(r, filepath.Join(objectsDirName, month))
	if err != nil {
		return res, err
	}
	defer dir.Close()

	if m, exists, err := readCASManifest(dir, objectID); err != nil {
		return res, err
	} else if exists {
		res.AlreadyCAS = true
		res.InlineBytes = m.InlineBytes
		res.BeforeBytes = m.InlineBytes
		localSeen := map[string]bool{}
		for _, b := range m.Blobs {
			res.ReusedBlobBytes += b.StoredBytes
			res.BlobsReused++
			if b.Encoding == casEncodingRaw {
				res.RawBlobs++
			} else {
				res.ZstdBlobs++
			}
			if seenBlobs != nil {
				if _, ok := seenBlobs[b.SHA256]; !ok {
					seenBlobs[b.SHA256] = b.StoredBytes
					res.BeforeBytes += b.StoredBytes
				}
			} else if !localSeen[b.SHA256] {
				localSeen[b.SHA256] = true
				res.BeforeBytes += b.StoredBytes
			}
		}
		return res, nil
	}

	packName := objectID + packSuffix
	listName := packName + manifestSuffix
	packInfo, err := dir.Lstat(packName)
	if err != nil {
		return res, err
	}
	res.BeforeBytes = packInfo.Size()

	dirPath := filepath.Join(root, objectsDirName, month)
	manifestSHA, _, _, err := hashUncachedFile(dir, listName, filepath.Join(dirPath, listName))
	if err != nil {
		return res, err
	}
	lf, err := dir.Open(listName)
	if err != nil {
		return res, err
	}
	want, err := parseManifestFile(lf)
	lf.Close()
	if err != nil {
		return res, err
	}

	largeCount := 0
	for name, ent := range want {
		if name != presentListName && ent.size >= threshold && isHexSHA256(ent.sha) {
			largeCount++
		}
	}
	if largeCount == 0 {
		res.BelowThreshold = true
		return res, nil
	}

	if dryRun {
		blobsDir, berr := openPlainDir(r, blobsDirName)
		if berr == nil {
			defer blobsDir.Close()
		}
		res.Compacted = true
		for name, ent := range want {
			if name == presentListName || ent.size < threshold || !isHexSHA256(ent.sha) {
				res.InlineBytes += ent.size
				continue
			}
			if berr == nil {
				if enc, sz, ok, _ := findExistingBlob(blobsDir, ent.sha); ok {
					res.BlobsReused++
					res.ReusedBlobBytes += sz
					if enc == casEncodingRaw {
						res.RawBlobs++
					} else {
						res.ZstdBlobs++
					}
					if seenBlobs != nil {
						seenBlobs[ent.sha] = sz
					}
					continue
				}
			}
			if seenBlobs != nil {
				if sz, ok := seenBlobs[ent.sha]; ok {
					res.BlobsReused++
					res.ReusedBlobBytes += sz
					continue
				}
				seenBlobs[ent.sha] = ent.size
			}
			res.BlobsCreated++
			res.NewBlobBytes += ent.size
		}
		return res, nil
	}

	blobsRoot, err := openMade(r, blobsDirName)
	if err != nil {
		return res, err
	}
	defer blobsRoot.Close()

	pf, err := dir.Open(packName)
	if err != nil {
		return res, err
	}
	defer pf.Close()
	zr, err := zstd.NewReader(pf, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return res, err
	}
	defer zr.Close()
	tr := tar.NewReader(zr)

	inlineName := objectID + casInlineSuffix
	inlineTmp := inlineName + partialSuffix
	_ = dir.Remove(inlineTmp)
	inf, err := dir.OpenFile(inlineTmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return res, err
	}
	inlineCommitted := false
	defer func() {
		if !inlineCommitted {
			inf.Close()
			_ = dir.Remove(inlineTmp)
		}
	}()
	inlineHash, inlineCount := sha256.New(), &countWriter{}
	izw, err := zstd.NewWriter(io.MultiWriter(inf, inlineHash, inlineCount), zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
	if err != nil {
		return res, err
	}
	itw := tar.NewWriter(izw)

	seen := map[string]bool{}
	var blobs []CASBlobEntry
	for {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return res, err
		}
		name := strings.TrimSuffix(h.Name, "/")
		if h.Typeflag == tar.TypeReg {
			ent, ok := want[name]
			if !ok {
				return res, fmt.Errorf("%w: %s is not in file list", errInputMismatch, name)
			}
			if name != presentListName && ent.size >= threshold && isHexSHA256(ent.sha) {
				head := make([]byte, 32)
				hn, rerr := io.ReadFull(tr, head)
				if rerr != nil && !errors.Is(rerr, io.EOF) && !errors.Is(rerr, io.ErrUnexpectedEOF) {
					return res, rerr
				}
				head = head[:hn]
				enc, stored, reused, err := writeCASBlob(blobsRoot, ent.sha, ent.size, tr, head)
				if err != nil {
					return res, err
				}
				blobs = append(blobs, CASBlobEntry{
					Path:        name,
					Bytes:       ent.size,
					SHA256:      ent.sha,
					Mode:        h.Mode,
					MtimeNS:     ent.mtime,
					Encoding:    enc,
					StoredBytes: stored,
				})
				if reused {
					res.BlobsReused++
					res.ReusedBlobBytes += stored
				} else {
					res.BlobsCreated++
					res.NewBlobBytes += stored
				}
				if enc == casEncodingRaw {
					res.RawBlobs++
				} else {
					res.ZstdBlobs++
				}
				seen[name] = true
				continue
			}
			outH := *h
			if err := itw.WriteHeader(&outH); err != nil {
				return res, err
			}
			fh := sha256.New()
			n, err := io.Copy(io.MultiWriter(itw, fh), io.LimitReader(tr, ent.size+1))
			if err != nil {
				return res, err
			}
			if n != ent.size || hex.EncodeToString(fh.Sum(nil)) != ent.sha {
				return res, fmt.Errorf("%w: %s mismatch during compact", errCopyMismatch, name)
			}
			seen[name] = true
			continue
		}
		outH := *h
		if err := itw.WriteHeader(&outH); err != nil {
			return res, err
		}
	}
	for name := range want {
		if !seen[name] {
			return res, fmt.Errorf("%w: %s missing from pack during compact", errInputMismatch, name)
		}
	}
	if err := itw.Close(); err != nil {
		return res, err
	}
	if err := izw.Close(); err != nil {
		return res, err
	}
	if err := inf.Sync(); err != nil {
		return res, err
	}
	if err := inf.Close(); err != nil {
		return res, err
	}
	if err := dir.Rename(inlineTmp, inlineName); err != nil {
		return res, err
	}
	inlineCommitted = true
	if err := syncRenamed(dir, inlineName); err != nil {
		return res, err
	}

	sort.Slice(blobs, func(i, j int) bool { return blobs[i].Path < blobs[j].Path })
	manifest := CASManifest{
		Format:         casFormat,
		ObjectID:       objectID,
		ManifestSHA256: manifestSHA,
		InlinePack:     inlineName,
		InlineSHA256:   hex.EncodeToString(inlineHash.Sum(nil)),
		InlineBytes:    inlineCount.n,
		Blobs:          blobs,
	}
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return res, err
	}
	casName := objectID + casSuffix
	if err := writeRootFile(dir, casName+partialSuffix, append(body, '\n')); err != nil {
		return res, err
	}
	if err := dir.Rename(casName+partialSuffix, casName); err != nil {
		return res, err
	}
	if err := syncRenamed(dir, casName); err != nil {
		return res, err
	}
	pf.Close()
	if err := dir.Remove(packName); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return res, err
	}
	res.Compacted = true
	res.InlineBytes = manifest.InlineBytes
	return res, nil
}

func verifyCASCopy(root, month, objectID, wantManifestSHA string) (manifestSHA string, storedBytes int64, err error) {
	if !machine.ValidMonth(month) || !validScratchID(objectID) {
		return "", 0, fmt.Errorf("%w: object %q, month %q", errOutsideRoot, objectID, month)
	}
	root = filepath.Clean(root)
	dirPath := filepath.Join(root, objectsDirName, month)
	dir, err := openDirPath(dirPath, false)
	if err != nil {
		return "", 0, err
	}
	defer dir.Close()

	listName := objectID + packSuffix + manifestSuffix
	manifestSHA, _, _, err = hashUncachedFile(dir, listName, filepath.Join(dirPath, listName))
	if err != nil {
		return "", 0, err
	}
	if wantManifestSHA != "" && manifestSHA != wantManifestSHA {
		return manifestSHA, 0, fmt.Errorf("%w: file list sha256 %s; want %s", errCopyMismatch, manifestSHA, wantManifestSHA)
	}
	m, exists, err := readCASManifest(dir, objectID)
	if err != nil {
		return manifestSHA, 0, err
	}
	if !exists {
		return manifestSHA, 0, fs.ErrNotExist
	}
	if m.ManifestSHA256 != manifestSHA {
		return manifestSHA, 0, fmt.Errorf("%w: cas manifest lists %s; file list is %s", errCopyMismatch, m.ManifestSHA256, manifestSHA)
	}
	inlineSHA, inlineBytes, _, err := hashUncachedFile(dir, m.InlinePack, filepath.Join(dirPath, m.InlinePack))
	if err != nil {
		return manifestSHA, 0, err
	}
	if inlineSHA != m.InlineSHA256 || inlineBytes != m.InlineBytes {
		return manifestSHA, 0, fmt.Errorf("%w: inline pack %d bytes sha %s; want %d bytes sha %s", errCopyMismatch, inlineBytes, inlineSHA, m.InlineBytes, m.InlineSHA256)
	}
	storedBytes = inlineBytes

	lf, err := dir.Open(listName)
	if err != nil {
		return manifestSHA, 0, err
	}
	want, err := parseManifestFile(lf)
	lf.Close()
	if err != nil {
		return manifestSHA, 0, err
	}

	verifiedBlobs := map[string]int64{}
	for _, b := range m.Blobs {
		ent, ok := want[b.Path]
		if !ok || ent.size != b.Bytes || ent.sha != b.SHA256 {
			return manifestSHA, 0, fmt.Errorf("%w: blob entry %s does not match file list", errCopyMismatch, b.Path)
		}
		if sz, done := verifiedBlobs[b.SHA256]; done {
			storedBytes += sz
			continue
		}
		bf, enc, bsz, err := openBlobFile(root, b.SHA256, b.Encoding)
		if err != nil {
			return manifestSHA, 0, fmt.Errorf("blob %s (%s): %w", b.SHA256, b.Path, err)
		}
		var reader io.Reader = bf
		var zr *zstd.Decoder
		if enc == casEncodingZstd {
			zr, err = zstd.NewReader(bf, zstd.WithDecoderConcurrency(1))
			if err != nil {
				bf.Close()
				return manifestSHA, 0, err
			}
			reader = zr
		}
		h := sha256.New()
		n, rerr := io.Copy(h, io.LimitReader(reader, b.Bytes+1))
		if zr != nil {
			zr.Close()
		}
		bf.Close()
		if rerr != nil {
			return manifestSHA, 0, fmt.Errorf("blob %s (%s): %w", b.SHA256, b.Path, rerr)
		}
		if n != b.Bytes || hex.EncodeToString(h.Sum(nil)) != b.SHA256 {
			return manifestSHA, 0, fmt.Errorf("%w: blob %s (%s) read back %d bytes sha %s; want %d bytes sha %s", errCopyMismatch, b.SHA256, b.Path, n, hex.EncodeToString(h.Sum(nil)), b.Bytes, b.SHA256)
		}
		verifiedBlobs[b.SHA256] = bsz
		storedBytes += bsz
	}
	return manifestSHA, storedBytes, nil
}

func GCBlobs(ctx context.Context, root string, grace time.Duration) (GCBlobsResult, error) {
	var res GCBlobsResult
	root = filepath.Clean(root)
	r, err := openDirPath(root, false)
	if err != nil {
		return res, err
	}
	defer r.Close()

	live := map[string]bool{}
	var months []fs.FileInfo
	if err := eachEntry(ctx, r, objectsDirName, func(info fs.FileInfo) { months = append(months, info) }); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return res, err
	}
	for _, m := range months {
		if !m.IsDir() || !machine.ValidMonth(m.Name()) {
			continue
		}
		dir, err := openPlainDir(r, filepath.Join(objectsDirName, m.Name()))
		if err != nil {
			return res, err
		}
		var entries []fs.FileInfo
		err = eachEntry(ctx, r, filepath.Join(objectsDirName, m.Name()), func(info fs.FileInfo) { entries = append(entries, info) })
		if err != nil {
			dir.Close()
			return res, err
		}
		for _, info := range entries {
			if !info.Mode().IsRegular() {
				continue
			}
			name := info.Name()
			if strings.HasSuffix(name, casSuffix) || strings.HasSuffix(name, casSuffix+partialSuffix) {
				f, err := dir.Open(name)
				if err != nil {
					continue
				}
				body, _ := io.ReadAll(io.LimitReader(f, 64<<20))
				f.Close()
				var cm CASManifest
				if json.Unmarshal(body, &cm) == nil {
					for _, b := range cm.Blobs {
						live[b.SHA256] = true
					}
				}
			}
		}
		dir.Close()
	}
	res.LiveBlobs = len(live)

	br, err := openPlainDir(r, blobsDirName)
	if errors.Is(err, fs.ErrNotExist) {
		return res, nil
	}
	if err != nil {
		return res, err
	}
	defer br.Close()

	cutoff := time.Now().Add(-grace)
	var buckets []fs.FileInfo
	if err := eachEntry(ctx, r, blobsDirName, func(info fs.FileInfo) { buckets = append(buckets, info) }); err != nil {
		return res, err
	}
	for _, bk := range buckets {
		if !bk.IsDir() || len(bk.Name()) != 2 {
			continue
		}
		bdir, err := openPlainDir(br, bk.Name())
		if err != nil {
			continue
		}
		var files []fs.FileInfo
		_ = eachEntry(ctx, r, filepath.Join(blobsDirName, bk.Name()), func(info fs.FileInfo) { files = append(files, info) })
		for _, info := range files {
			if !info.Mode().IsRegular() {
				continue
			}
			name := info.Name()
			if grace > 0 && info.ModTime().After(cutoff) {
				continue
			}
			sha := ""
			if s, ok := strings.CutSuffix(name, "."+casEncodingZstd); ok {
				sha = s
			} else if s, ok := strings.CutSuffix(name, "."+casEncodingRaw); ok {
				sha = s
			} else if strings.HasSuffix(name, partialSuffix) {
				if err := bdir.Remove(name); err == nil {
					res.DeletedBlobs++
					res.ReclaimedBytes += info.Size()
				}
				continue
			}
			if isHexSHA256(sha) && !live[sha] {
				if err := bdir.Remove(name); err == nil {
					res.DeletedBlobs++
					res.ReclaimedBytes += info.Size()
				}
			}
		}
		bdir.Close()
	}
	return res, nil
}

func CompactDurableStore(ctx context.Context, root string, threshold int64, dryRun, runGC bool, gcGrace time.Duration) (CompactStoreResult, error) {
	if threshold <= 0 {
		threshold = store.DefaultCASThresholdBytes
	}
	res := CompactStoreResult{Root: filepath.Clean(root), ThresholdBytes: threshold, DryRun: dryRun}
	r, err := openDirPath(res.Root, false)
	if err != nil {
		return res, err
	}
	var months []fs.FileInfo
	err = eachEntry(ctx, r, objectsDirName, func(info fs.FileInfo) { months = append(months, info) })
	r.Close()
	if errors.Is(err, fs.ErrNotExist) {
		return res, nil
	}
	if err != nil {
		return res, err
	}
	sort.Slice(months, func(i, j int) bool { return months[i].Name() < months[j].Name() })

	type target struct{ month, id string }
	var targets []target
	for _, m := range months {
		if !m.IsDir() || !machine.ValidMonth(m.Name()) {
			continue
		}
		dir, err := openDirPath(filepath.Join(res.Root, objectsDirName, m.Name()), false)
		if err != nil {
			return res, err
		}
		names := map[string]bool{}
		f, err := dir.Open(".")
		if err != nil {
			dir.Close()
			return res, err
		}
		entries, err := f.ReadDir(-1)
		f.Close()
		dir.Close()
		if err != nil {
			return res, err
		}
		for _, ent := range entries {
			if ent.Type().IsRegular() {
				names[ent.Name()] = true
			}
		}
		seenID := map[string]bool{}
		for name := range names {
			if strings.HasSuffix(name, casInlineSuffix) {
				continue
			}
			if id, ok := strings.CutSuffix(name, packSuffix); ok && validScratchID(id) && names[name+manifestSuffix] && !seenID[id] {
				seenID[id] = true
				targets = append(targets, target{month: m.Name(), id: id})
			} else if id, ok := strings.CutSuffix(name, casSuffix); ok && validScratchID(id) && names[id+packSuffix+manifestSuffix] && !seenID[id] {
				seenID[id] = true
				targets = append(targets, target{month: m.Name(), id: id})
			}
		}
	}
	sort.Slice(targets, func(i, j int) bool {
		if targets[i].month != targets[j].month {
			return targets[i].month < targets[j].month
		}
		return targets[i].id < targets[j].id
	})

	seenBlobs := map[string]int64{}
	for _, t := range targets {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		one, err := compactObjectCopy(ctx, res.Root, t.month, t.id, threshold, dryRun, seenBlobs)
		if err != nil {
			return res, fmt.Errorf("%s/%s: %w", t.month, t.id, err)
		}
		res.ScannedObjects++
		res.BeforeBytes += one.BeforeBytes
		switch {
		case one.AlreadyCAS:
			res.AlreadyCAS++
			res.AfterBytes += one.BeforeBytes
		case one.BelowThreshold:
			res.BelowThreshold++
			res.AfterBytes += one.BeforeBytes
		case one.Compacted:
			res.Compacted++
			res.AfterBytes += one.InlineBytes + one.NewBlobBytes
		}
		res.BlobsCreated += one.BlobsCreated
		res.BlobsReused += one.BlobsReused
		res.RawBlobs += one.RawBlobs
		res.ZstdBlobs += one.ZstdBlobs
	}
	if !dryRun && runGC {
		gcRes, err := GCBlobs(ctx, res.Root, gcGrace)
		if err != nil {
			return res, err
		}
		res.GC = gcRes
	}
	if res.BeforeBytes > res.AfterBytes {
		res.SavedBytes = res.BeforeBytes - res.AfterBytes
	}
	return res, nil
}
