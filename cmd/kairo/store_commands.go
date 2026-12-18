package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"kairo/internal/executor"
	"kairo/internal/store"
)

func storeStatus(args []string) error {
	fs := newFlags("store status")
	api := apiFlag(fs)
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 0 {
		return usageError("store status accepts no arguments")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodGet, "/api/stores", nil)
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not know stores: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var body struct {
		Stores []store.StoreStatus `json:"stores"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		return fmt.Errorf("decode stores: %w", err)
	}
	fmt.Print(formatStores(body.Stores))
	return nil
}

func formatStores(stores []store.StoreStatus) string {
	if len(stores) == 0 {
		return "no stores declared ([[stores]] in kairo machine apply)\n"
	}
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "STORE\tCLASS\tNODE\tSTATE\tROOT\tFILESYSTEM\tTEMP\tTOTAL\tFREE\tACTIVE\tKEPT\tOUTPUTS\tPACKS\tCOPIES\tPINNED\tINPUTS\tRAW\tCONTAINERS\tEXTERNAL")
	counted := func(bytes int64, n int) string {
		if n > 0 {
			return fmt.Sprintf("%s (%d)", formatSize(bytes), n)
		}
		return formatSize(bytes)
	}
	for _, s := range stores {
		containers := "-"
		if s.Containers || s.EngineBytes > 0 {
			containers = formatSize(s.EngineBytes)
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", s.ID, dash(s.Class), dash(storeNodeLabel(s)), s.State, dash(s.Root), dash(s.Filesystem),
			temperatureText(s.TemperatureC, s.HotSince), optionalSize(s.TotalBytes), optionalSize(s.FreeBytes), formatSize(s.ScratchActiveBytes), formatSize(s.ScratchKeptBytes), counted(s.OutputBytes, s.Outputs),
			counted(s.PackBytes, s.Packs), counted(s.CopyBytes, s.Copies), formatSize(s.PinnedBytes), formatSize(s.CacheBytes), counted(s.RawBytes, s.Raws), containers, optionalSize(s.ExternalBytes))
	}
	w.Flush()
	for _, s := range stores {
		if s.Problem != nil {
			fmt.Fprintf(&b, "%s: %s\n", s.ID, *s.Problem)
		}
	}
	for _, s := range stores {
		if s.UnrecordedPacks > 0 {
			fmt.Fprintf(&b, "%s: %d pack(s) in packs/ that no record needs (%s): those whose objects' records say they are done are removed; the rest are left for an operator\n",
				s.ID, s.UnrecordedPacks, formatSize(s.UnrecordedPackBytes))
		}
	}
	for _, s := range stores {
		if len(s.Kept) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\nkept scratch on %s:\n", s.ID)
		w = tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "  ATTEMPT\tTASK\tBYTES\tKEPT\tREASON\tPATH")
		for _, k := range s.Kept {
			kept, reason := "-", "-"
			if k.KeptAt != nil {
				kept = *k.KeptAt
			}
			if k.Reason != nil {
				reason = *k.Reason
			}
			fmt.Fprintf(w, "  %s\t%s\t%s\t%s\t%s\t%s\n", k.AttemptID, dash(k.Task), optionalSize(k.Bytes), kept, reason, k.Path)
		}
		w.Flush()
	}
	for _, s := range stores {
		if len(s.Missing) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\nmissing scratch on %s (no longer found under the root; Kairo did not delete it):\n", s.ID)
		w = tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "  ATTEMPT\tTASK\tSINCE\tPATH")
		for _, k := range s.Missing {
			since := "-"
			if k.MissingAt != nil {
				since = *k.MissingAt
			}
			fmt.Fprintf(w, "  %s\t%s\t%s\t%s\n", k.AttemptID, dash(k.Task), since, k.Path)
		}
		w.Flush()
	}
	for _, s := range stores {
		if len(s.Damaged) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\ndamaged copies on %s (read back unlike their pack; nothing was deleted):\n", s.ID)
		w = tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "  OBJECT\tCHECKED\tPATH\tPROBLEM")
		for _, d := range s.Damaged {
			fmt.Fprintf(w, "  %s\t%s\t%s\t%s\n", d.ObjectID, d.CheckedAt, d.Path, d.Problem)
		}
		w.Flush()
	}
	return b.String()
}

func storeNodeLabel(s store.StoreStatus) string {
	if s.Executor != "" {
		return s.Node + "/" + s.Executor
	}
	return s.Node
}

func optionalSize(bytes *int64) string {
	if bytes == nil {
		return "-"
	}
	return formatSize(*bytes)
}

func storeCatalogue(args []string) error {
	fs := newFlags("store catalogue")
	asJSON := fs.Bool("json", false, "print the descriptions as a JSON array")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("store catalogue takes the durable store's root directory")
	}
	root := positional[0]
	months, err := os.ReadDir(filepath.Join(root, "objects"))
	if err != nil {
		return err
	}
	var out []store.ObjectDescription
	undescribed := 0
	for _, month := range months {
		if !month.IsDir() {
			continue
		}
		dir := filepath.Join(root, "objects", month.Name())
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		have := map[string]bool{}
		for _, e := range entries {
			have[e.Name()] = true
		}
		seen := map[string]bool{}
		for _, e := range entries {
			name := e.Name()
			var descName string
			switch {
			case strings.HasSuffix(name, ".inline.tar.zst"):
				continue
			case strings.HasSuffix(name, ".tar.zst"):
				descName = name + ".object.json"
			case strings.HasSuffix(name, ".cas.json"):
				descName = strings.TrimSuffix(name, ".cas.json") + ".tar.zst.object.json"
			default:
				continue
			}
			if seen[descName] {
				continue
			}
			seen[descName] = true
			if !have[descName] {
				undescribed++
				continue
			}
			body, err := os.ReadFile(filepath.Join(dir, descName))
			if err != nil {
				return err
			}
			var d store.ObjectDescription
			if err = json.Unmarshal(body, &d); err != nil {
				return fmt.Errorf("%s: %w", filepath.Join(dir, descName), err)
			}
			out = append(out, d)
		}
	}
	if *asJSON {
		if out == nil {
			out = []store.ObjectDescription{}
		}
		body, err := json.MarshalIndent(out, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Println(string(body))
		return err
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "OBJECT\tKIND\tPROJECT\tNAME\tTASK\tSOURCE\tPACK\tCREATED")
	str := func(s *string) string {
		if s == nil {
			return "-"
		}
		return *s
	}
	for _, d := range out {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", d.ObjectID, d.Kind, str(d.Project), str(d.Name), str(d.Task), d.SourcePath, byteSize(d.PackBytes), d.CreatedAt)
	}
	if err = w.Flush(); err != nil {
		return err
	}
	fmt.Printf("%d described, %d without a description (made before descriptions, or not described yet)\n", len(out), undescribed)
	return nil
}

func storeCompact(args []string) error {
	fs := newFlags("store compact")
	thresholdStr := fs.String("threshold", "64MiB", "minimum file size routed into CAS blobs (e.g. 64MiB, 16MiB, 1MiB)")
	dryRun := fs.Bool("dry-run", false, "report what would be routed into CAS without modifying files")
	gc := fs.Bool("gc", true, "remove unreferenced CAS blobs older than --gc-grace after compaction")
	gcGrace := fs.Duration("gc-grace", 10*time.Minute, "minimum age before an unreferenced CAS blob is deleted")
	asJSON := fs.Bool("json", false, "print the compaction summary as JSON")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("store compact takes the durable store's root directory")
	}
	threshold, err := parseByteSize(*thresholdStr)
	if err != nil {
		return usageError("--threshold %q: %v", *thresholdStr, err)
	}
	res, err := executor.CompactDurableStore(context.Background(), positional[0], threshold, *dryRun, *gc, *gcGrace)
	if err != nil {
		return err
	}
	if *asJSON {
		body, err := json.MarshalIndent(res, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Println(string(body))
		return err
	}
	fmt.Print(formatStoreCompact(res))
	return nil
}

func formatStoreCompact(res executor.CompactStoreResult) string {
	var b strings.Builder
	mode := "compacted"
	if res.DryRun {
		mode = "dry-run"
	}
	fmt.Fprintf(&b, "store compact (%s): %s (threshold %s)\n", mode, res.Root, formatSize(res.ThresholdBytes))
	fmt.Fprintf(&b, "  objects: scanned=%d compacted=%d already_cas=%d below_threshold=%d\n", res.ScannedObjects, res.Compacted, res.AlreadyCAS, res.BelowThreshold)
	fmt.Fprintf(&b, "  blobs:   created=%d reused=%d (zstd=%d, raw_precompressed=%d)\n", res.BlobsCreated, res.BlobsReused, res.ZstdBlobs, res.RawBlobs)
	fmt.Fprintf(&b, "  bytes:   before=%s after=%s saved=%s\n", formatSize(res.BeforeBytes), formatSize(res.AfterBytes), formatSize(res.SavedBytes))
	if res.GC.LiveBlobs > 0 || res.GC.DeletedBlobs > 0 {
		fmt.Fprintf(&b, "  gc:      live=%d deleted=%d reclaimed=%s\n", res.GC.LiveBlobs, res.GC.DeletedBlobs, formatSize(res.GC.ReclaimedBytes))
	}
	return b.String()
}
