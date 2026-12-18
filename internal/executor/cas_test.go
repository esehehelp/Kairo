package executor

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestIsPrecompressedHeaderDistinguishesCompressedZipFromUncompressedPyTorchPT(t *testing.T) {
	var zstBuf bytes.Buffer
	zw, _ := zstd.NewWriter(&zstBuf)
	zw.Write([]byte("hello zstd"))
	zw.Close()
	if !isPrecompressedHeader(zstBuf.Bytes()) {
		t.Fatal("expected zstd stream to be detected as precompressed")
	}

	var deflatedZip bytes.Buffer
	dzw := zip.NewWriter(&deflatedZip)
	w, _ := dzw.CreateHeader(&zip.FileHeader{Name: "a.bin", Method: zip.Deflate})
	w.Write([]byte("hello deflated zip"))
	dzw.Close()
	if !isPrecompressedHeader(deflatedZip.Bytes()) {
		t.Fatal("expected deflated zip to be detected as precompressed")
	}

	var storedPT bytes.Buffer
	szw := zip.NewWriter(&storedPT)
	sw, _ := szw.CreateHeader(&zip.FileHeader{Name: "archive/data/0", Method: zip.Store})
	sw.Write([]byte("uncompressed pytorch tensor payload"))
	szw.Close()
	if isPrecompressedHeader(storedPT.Bytes()) {
		t.Fatal("expected store-only PyTorch .pt zip NOT to be detected as precompressed")
	}

	if isPrecompressedHeader([]byte("plain text jsonl payload")) {
		t.Fatal("expected plain text not to be precompressed")
	}
	if !isPrecompressedHeader([]byte("PAR1xxxx")) {
		t.Fatal("expected parquet PAR1 header to be precompressed")
	}
}

type casTestCoord struct {
	Coordinator
	auth map[string]store.PackRead
}

func (c *casTestCoord) AuthorizePackRead(_ context.Context, _, objectID, token string) (store.PackRead, error) {
	if r, ok := c.auth[objectID+":"+token]; ok {
		return r, nil
	}
	return store.PackRead{}, store.ErrNotFound
}

func makeDurableObjectFixture(t *testing.T, durableRoot, month, objectID string, files map[string][]byte) (packSHA, manifestSHA string, packBytes int64) {
	t.Helper()
	srcRoot := t.TempDir()
	srcDir := filepath.Join(srcRoot, "src")
	for rel, data := range files {
		full := filepath.Join(srcDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	res, err := (localStoreFS{}).PackDir(context.Background(), srcRoot, srcDir, objectID)
	if err != nil {
		t.Fatalf("PackDir %s: %v", objectID, err)
	}
	dstDir := filepath.Join(durableRoot, objectsDirName, month)
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{
		{res.packPath, filepath.Join(dstDir, objectID+packSuffix)},
		{res.manifestPath, filepath.Join(dstDir, objectID+packSuffix+manifestSuffix)},
	} {
		raw, err := os.ReadFile(pair[0])
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pair[1], raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return res.packSHA256, res.manifestHash, res.packBytes
}

func TestCASCompactFetchRemoteScrubReplicaAndGC(t *testing.T) {
	ctx := context.Background()
	durableRoot := t.TempDir()
	volatileRoot := t.TempDir()
	replicaRoot := t.TempDir()
	month := "202612"

	sharedPT := bytes.Repeat([]byte("WEIGHT_BLOCK_0123456789_ABCDEF__"), 8*1024)
	var precompZst bytes.Buffer
	zw, _ := zstd.NewWriter(&precompZst)
	randBytes := make([]byte, 200*1024)
	if _, err := io.ReadFull(rand.Reader, randBytes); err != nil {
		t.Fatal(err)
	}
	zw.Write(randBytes)
	zw.Close()
	sharedZst := precompZst.Bytes()

	uniqueB := bytes.Repeat([]byte("UNIQUE_MODEL_B_TENSOR_DATA_98765"), 8*1024)
	smallA := []byte("small metadata A\n")
	smallB := []byte("small metadata B\n")

	packA, listA, bytesA := makeDurableObjectFixture(t, durableRoot, month, "obj_cas_a", map[string][]byte{
		"step_1000.pt":   sharedPT,
		"shard.zst":      sharedZst,
		"meta/notes.txt": smallA,
	})
	packB, listB, bytesB := makeDurableObjectFixture(t, durableRoot, month, "obj_cas_b", map[string][]byte{
		"step_1000.pt":   sharedPT,
		"shard.zst":      sharedZst,
		"step_2000.pt":   uniqueB,
		"meta/notes.txt": smallB,
	})
	_, _, _ = makeDurableObjectFixture(t, durableRoot, month, "obj_cas_small", map[string][]byte{
		"tiny.txt": []byte("tiny"),
	})

	threshold := int64(64 << 10)
	dryRes, err := CompactDurableStore(ctx, durableRoot, threshold, true, false, 0)
	if err != nil {
		t.Fatalf("CompactDurableStore dry-run: %v", err)
	}
	if dryRes.Compacted != 2 || dryRes.BelowThreshold != 1 || dryRes.BlobsCreated != 3 || dryRes.BlobsReused != 2 {
		t.Fatalf("expected dry-run to simulate cross-object dedup (3 created, 2 reused), got %+v", dryRes)
	}

	compRes, err := CompactDurableStore(ctx, durableRoot, threshold, false, true, 0)
	if err != nil {
		t.Fatalf("CompactDurableStore: %v", err)
	}
	if compRes.Compacted != 2 || compRes.BelowThreshold != 1 {
		t.Fatalf("expected 2 compacted and 1 below threshold, got %+v", compRes)
	}
	if compRes.BlobsCreated != 3 || compRes.BlobsReused != 2 {
		t.Fatalf("expected 3 created blobs and 2 reused blobs, got %+v", compRes)
	}
	if compRes.RawBlobs < 2 || compRes.ZstdBlobs < 3 {
		t.Fatalf("expected precompressed .zst routed to raw and .pt routed to zstd, got %+v", compRes)
	}
	if compRes.SavedBytes <= 0 {
		t.Fatalf("expected positive saved bytes from dedup, got %+v", compRes)
	}

	repeatRes, err := CompactDurableStore(ctx, durableRoot, threshold, true, false, 0)
	if err != nil {
		t.Fatalf("CompactDurableStore repeat dry-run: %v", err)
	}
	if repeatRes.AlreadyCAS != 2 || repeatRes.BelowThreshold != 1 || repeatRes.SavedBytes != 0 || repeatRes.BeforeBytes != repeatRes.AfterBytes || repeatRes.BeforeBytes <= 0 {
		t.Fatalf("expected repeat dry-run to report already-CAS physical bytes with 0 savings, got %+v", repeatRes)
	}

	if _, err := os.Stat(filepath.Join(durableRoot, objectsDirName, month, "obj_cas_a"+packSuffix)); !os.IsNotExist(err) {
		t.Fatalf("expected original .tar.zst removed after CAS compaction, err=%v", err)
	}
	if !hasCASCopy(durableRoot, month, "obj_cas_a") || !hasCASCopy(durableRoot, month, "obj_cas_b") {
		t.Fatal("expected CAS manifests to exist")
	}

	scrubOK, reachable := readBack(durableRoot, store.ScrubOrder{
		ObjectID:       "obj_cas_a",
		StoreID:        "dur1",
		Root:           durableRoot,
		Month:          month,
		PackBytes:      bytesA,
		PackSHA256:     packA,
		ManifestSHA256: listA,
	})
	if !reachable || !scrubOK.CASVerified || scrubOK.Problem != "" || scrubOK.ManifestSHA256 != listA {
		t.Fatalf("expected clean CAS scrub, got reachable=%v res=%+v", reachable, scrubOK)
	}

	coord := &casTestCoord{
		auth: map[string]store.PackRead{
			"obj_cas_a:tok-a": {StoreID: "dur1", Root: durableRoot, Month: month},
			"obj_cas_b:tok-b": {StoreID: "dur1", Root: durableRoot, Month: month},
		},
	}
	srvLocal := NewLocal("exec-srv", coord, t.TempDir(), nil)
	srvLocal.NodeID = "node-dur"
	srvLocal.storeWork().stores = []servedStore{{
		decl:   machine.Store{ID: "dur1", Class: machine.StoreDurable, Node: "node-dur", Root: durableRoot},
		fs:     localStoreFS{},
		usable: true,
	}}
	packSrv := &PackServer{Store: coord, NodeID: "node-dur", Executors: []*Local{srvLocal}}
	ts := httptest.NewTLSServer(packSrv)
	defer ts.Close()
	addr := strings.TrimPrefix(ts.URL, "https://")

	uniqueBSHA := sha256.Sum256(uniqueB)
	uniqueBHex := hex.EncodeToString(uniqueBSHA[:])
	req, _ := http.NewRequest(http.MethodGet, ts.URL+blobRoutePrefix+uniqueBHex+"?object=obj_cas_a", nil)
	req.Header.Set("Authorization", "Bearer tok-a")
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 when object A requests object B's exclusive blob, got %d", resp.StatusCode)
	}

	cliLocal := NewLocal("exec-cli", coord, t.TempDir(), nil)
	cliLocal.NodeID = "node-vol"
	cliLocal.PackClient = ts.Client()
	servedLocal := map[string]servedStore{
		"dur1": {decl: machine.Store{ID: "dur1", Class: machine.StoreDurable, Node: "node-dur", Root: durableRoot}, fs: localStoreFS{}, usable: true},
		"vol1": {decl: machine.Store{ID: "vol1", Class: machine.StoreVolatile, Node: "node-vol", Root: volatileRoot}, fs: localStoreFS{}, usable: true},
	}

	verifyUnpacked := func(dir string, want map[string][]byte) {
		t.Helper()
		for rel, exp := range want {
			got, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(rel)))
			if err != nil {
				t.Fatalf("missing unpacked %s: %v", rel, err)
			}
			if !bytes.Equal(got, exp) {
				t.Fatalf("unpacked %s content mismatch (%d vs %d bytes)", rel, len(got), len(exp))
			}
		}
	}

	for _, localMode := range []bool{true, false} {
		subDir := filepath.Join(volatileRoot, "inputs")
		if err := os.MkdirAll(subDir, 0o755); err != nil {
			t.Fatal(err)
		}
		outName := "out_remote"
		if localMode {
			outName = "out_local"
		}
		outDir := filepath.Join(subDir, outName)
		if err := os.MkdirAll(outDir, 0o755); err != nil {
			t.Fatal(err)
		}
		rSub, err := openDirPath(subDir, false)
		if err != nil {
			t.Fatal(err)
		}
		rOut, err := openDirPath(outDir, false)
		if err != nil {
			t.Fatal(err)
		}
		src := store.CopySource{StoreID: "dur1", Root: durableRoot, Month: month, Local: localMode}
		if !localMode {
			src.Addr = addr
			src.Token = "tok-b"
		}
		order := store.CopyOrder{ObjectID: "obj_cas_b", PackBytes: bytesB, PackSHA256: packB, ManifestSHA256: listB, Source: src}
		var skipped []string
		_, err = cliLocal.storeWork().unpackFetched(ctx, order, servedLocal, rSub, subDir, "obj_cas_b"+packSuffix, "obj_cas_b"+packSuffix, rOut, unpackOpts{skipped: &skipped})
		rOut.Close()
		rSub.Close()
		if err != nil {
			t.Fatalf("unpackFetched (local=%v): %v", localMode, err)
		}
		verifyUnpacked(outDir, map[string][]byte{
			"step_1000.pt":   sharedPT,
			"shard.zst":      sharedZst,
			"step_2000.pt":   uniqueB,
			"meta/notes.txt": smallB,
		})
	}

	repDir := filepath.Join(replicaRoot, objectsDirName, month)
	if err := os.MkdirAll(repDir, 0o755); err != nil {
		t.Fatal(err)
	}
	rRep, err := openDirPath(repDir, false)
	if err != nil {
		t.Fatal(err)
	}
	repOrder := store.CopyOrder{
		ObjectID:       "obj_cas_b",
		StoreID:        "dur2",
		Root:           replicaRoot,
		Month:          month,
		PackBytes:      bytesB,
		PackSHA256:     packB,
		ManifestSHA256: listB,
		Source:         store.CopySource{StoreID: "dur1", Root: durableRoot, Month: month, Addr: addr, Token: "tok-b"},
	}
	repMade, handled, err := cliLocal.storeWork().copyCASReplica(ctx, replicaRoot, rRep, repDir, repOrder, servedLocal, store.CopyMade{ObjectID: "obj_cas_b", StoreID: "dur2"})
	rRep.Close()
	if err != nil || !handled || repMade.ManifestSHA256 != listB {
		t.Fatalf("copyCASReplica failed: handled=%v made=%+v err=%v", handled, repMade, err)
	}
	if _, _, err := verifyCASCopy(replicaRoot, month, "obj_cas_b", listB); err != nil {
		t.Fatalf("replica CAS verification failed: %v", err)
	}

	if err := removeObjectCopy(durableRoot, month, "obj_cas_a"); err != nil {
		t.Fatal(err)
	}
	gc1, err := GCBlobs(ctx, durableRoot, 0)
	if err != nil {
		t.Fatal(err)
	}
	if gc1.LiveBlobs != 3 || gc1.DeletedBlobs != 0 {
		t.Fatalf("expected all 3 blobs still live while obj_cas_b exists, got %+v", gc1)
	}

	sharedSHA := sha256.Sum256(sharedPT)
	sharedHex := hex.EncodeToString(sharedSHA[:])
	blobPath := filepath.Join(durableRoot, blobsDirName, sharedHex[:2], sharedHex+"."+casEncodingZstd)
	origBlob, err := os.ReadFile(blobPath)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), origBlob...)
	corrupt[len(corrupt)-1] ^= 0xff
	if err := os.WriteFile(blobPath, corrupt, 0o644); err != nil {
		t.Fatal(err)
	}
	scrubBad, _ := readBack(durableRoot, store.ScrubOrder{ObjectID: "obj_cas_b", StoreID: "dur1", Root: durableRoot, Month: month, PackBytes: bytesB, PackSHA256: packB, ManifestSHA256: listB})
	if scrubBad.Problem == "" {
		t.Fatal("expected scrub to detect corrupted CAS blob")
	}
	if err := os.WriteFile(blobPath, origBlob, 0o644); err != nil {
		t.Fatal(err)
	}

	if err := removeObjectCopy(durableRoot, month, "obj_cas_b"); err != nil {
		t.Fatal(err)
	}
	gc2, err := GCBlobs(ctx, durableRoot, 0)
	if err != nil {
		t.Fatal(err)
	}
	if gc2.LiveBlobs != 0 || gc2.DeletedBlobs != 3 || gc2.ReclaimedBytes <= 0 {
		t.Fatalf("expected all 3 blobs deleted by GC after both objects dropped, got %+v", gc2)
	}
	_ = time.Second
}
