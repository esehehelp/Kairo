package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"kairo/internal/store"
)

func dataImport(args []string) error {
	fs := newFlags("data import")
	api := apiFlag(fs)
	project := fs.String("project", "", "the project the data belongs to (required)")
	node := fs.String("node", "", "the node the directories are on (required)")
	name := fs.String("name", "", "the object's name (with several directories, NAME/<directory>; default the directory's name)")
	deleteSource := fs.Bool("delete-source", false, "delete each directory once its copy on a durable store is verified and it is checked against its pack")
	regenerableBy := fs.String("regenerable-by", "", "the directories are made by this task of the project (declared regenerable): temporal data, not copied to a durable store")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	paths, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if *project == "" || *node == "" || len(paths) == 0 {
		return usageError("data import needs --project, --node and at least one PATH (an absolute path on the node)")
	}
	for _, p := range paths {
		if msysRewritten(p) {
			return usageError("%s looks like a POSIX path Git Bash rewrote into its own directory: run with MSYS_NO_PATHCONV=1 (or write //srv/...)", p)
		}
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodPost, "/api/data/imports", store.ImportRequest{Project: *project, Node: *node, Paths: paths, Name: *name, DeleteSource: *deleteSource, RegenerableBy: *regenerableBy})
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not import data: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var body struct {
		Objects []store.ImportedObject `json:"objects"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		return fmt.Errorf("decode imports: %w", err)
	}
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "OBJECT\tNAME\tPATH\tPACKED ON\tBY")
	for _, o := range body.Objects {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", o.ObjectID, o.Name, o.Path, o.StoreID, o.ExecutorID)
	}
	w.Flush()
	fmt.Print(b.String())
	switch {
	case *regenerableBy != "":
		fmt.Println("temporal data: only each directory's identity (its file list) is kept; it stays where it is, made again by task " + *regenerableBy + " when needed (kairo data list)")
	case *deleteSource:
		fmt.Println("each directory is deleted once its copy on a durable store is verified, if it still holds only what was packed (kairo data list)")
	default:
		fmt.Println("the directories stay where they are; only the packs go once copied (kairo data list)")
	}
	return nil
}

func dataCancel(args []string) error {
	fs := newFlags("data cancel")
	api := apiFlag(fs)
	objects, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(objects) == 0 {
		return usageError("data cancel takes the objects to cancel")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	for _, objectID := range objects {
		if _, err = client.call(http.MethodPost, "/api/data/objects/"+url.PathEscape(objectID)+"/cancel", map[string]string{}); err != nil {
			return fmt.Errorf("%s: %w", objectID, err)
		}
		fmt.Println(objectID, "abandoned")
	}
	return nil
}

func dataRelease(args []string) error {
	fs := newFlags("data release")
	api := apiFlag(fs)
	all := fs.Bool("all", false, "every kept run output, scratch and directory imported with --delete-source")
	confirm := fs.Bool("confirm", false, "release them: without it, nothing changes")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	objects, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(objects) == 0 && !*all {
		return usageError("data release needs the objects, or --all")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodPost, "/api/data/releases", store.ReleaseRequest{Objects: objects, All: *all, Confirm: *confirm})
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not release sources: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var body struct {
		Sources []store.ReleasedSource `json:"sources"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		return fmt.Errorf("decode releases: %w", err)
	}
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "OBJECT\tKIND\tSTORE\tSIZE\tPATH\tKEPT BECAUSE\tSTATE")
	var bytes int64
	released, refused := 0, 0
	for _, s := range body.Sources {
		state := "to release"
		switch {
		case s.Refused != "":
			state, refused = "not released: "+s.Refused, refused+1
		case s.Gone && *confirm:
			state = "settled deleted (its node is retired)"
		case s.Gone:
			state = "to settle deleted (its node is retired)"
		case *confirm:
			state = "released: its executor deletes it"
		}
		if s.Refused == "" {
			released++
			bytes += s.Bytes
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", s.ObjectID, s.Kind, s.StoreID, formatSize(s.Bytes), s.Path, strings.TrimPrefix(s.Kept, "not deleted: "), state)
	}
	w.Flush()
	fmt.Print(b.String())
	if *confirm {
		fmt.Printf("%d released (%s), %d not\n", released, formatSize(bytes), refused)
	} else {
		fmt.Printf("%d to release (%s), %d not; nothing changed: run again with --confirm to release them (what their packs do not hold is lost)\n", released, formatSize(bytes), refused)
	}
	return nil
}

func dataDrop(args []string) error {
	fs := newFlags("data drop")
	api := apiFlag(fs)
	project := fs.String("project", "", "the project the data belongs to (required)")
	match := fs.String("match", "", "the objects whose name starts with this")
	taskMatch := fs.String("task-match", "", "the outputs of the tasks whose name starts with this")
	reason := fs.String("reason", "", "why (recorded)")
	confirm := fs.Bool("confirm", false, "drop them: without it, nothing changes")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	objects, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if *project == "" || len(objects) == 0 && *match == "" && *taskMatch == "" {
		return usageError("data drop needs --project and the objects (ids or names), --match or --task-match")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodPost, "/api/data/drops", store.DropRequest{Project: *project, Objects: objects, NamePrefix: *match, TaskPrefix: *taskMatch, Reason: *reason, Confirm: *confirm})
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not drop data: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var body struct {
		Objects []store.DroppedObject `json:"objects"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		return fmt.Errorf("decode drops: %w", err)
	}
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "OBJECT\tKIND\tNAME OR TASK\tPACK\tCOPIES\tBROUGHT TO\tSTATE")
	var bytes int64
	dropping, refused := 0, 0
	for _, o := range body.Objects {
		what := o.Name
		if what == "" {
			what = o.Task
		}
		state := "to drop"
		switch {
		case o.Refused != "":
			state, refused = "kept: "+o.Refused, refused+1
		case o.Dropped && *confirm:
			state = "dropped"
		case o.Dropped:
			state = "dropped already"
		}
		if o.Refused == "" {
			dropping++
			bytes += o.PackBytes
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%d\t%s\n", o.ObjectID, o.Kind, what, formatSize(o.PackBytes), o.Copies, o.Placements, state)
	}
	w.Flush()
	fmt.Print(b.String())
	if *confirm {
		fmt.Printf("%d dropped (%s packed), %d kept: only their file lists stay; their copies and the places they were brought to are deleted as their agents get to them\n", dropping, formatSize(bytes), refused)
	} else {
		fmt.Printf("%d to drop (%s packed), %d kept; nothing changed: run again with --confirm to drop them\n", dropping, formatSize(bytes), refused)
	}
	return nil
}

func dataForget(args []string) error {
	fs := newFlags("data forget")
	api := apiFlag(fs)
	storeID := fs.String("store", "", "the store no longer declared, on a node with no enabled executor (required)")
	confirm := fs.Bool("confirm", false, "forget it: without it, nothing changes")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if *storeID == "" || len(positional) != 0 {
		return usageError("data forget needs --store and no arguments")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodPost, "/api/data/forgets", store.ForgetRequest{Store: *storeID, Confirm: *confirm})
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not forget stores: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var result store.ForgetResult
	if err := json.Unmarshal(payload, &result); err != nil {
		return fmt.Errorf("decode forget: %w", err)
	}
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "OBJECT\tKIND\tLIFECYCLE\tSIZE\tSTATE\tSOURCE\tNOTE")
	var bytes int64
	lost := 0
	for _, o := range result.Objects {
		state, source := o.State, o.Source
		if o.NewState != o.State {
			state += " -> " + o.NewState
		}
		if o.NewSource != o.Source {
			source += " -> " + o.NewSource
		}
		note := o.Note
		if o.Transfer != "" {
			note = strings.TrimPrefix(note+"; transfer pack "+o.Transfer+" dropped", "; ")
		}
		if o.Lost {
			lost++
		}
		bytes += o.Bytes
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", o.ObjectID, o.Kind, o.Lifecycle, formatSize(o.Bytes), state, source, note)
	}
	w.Flush()
	if len(result.Objects) > 0 {
		fmt.Print(b.String())
	}
	for _, r := range result.Records {
		fmt.Printf("%d %s: %s\n", r.Count, r.Record, r.Change)
	}
	nodes := strings.Join(result.Nodes, ", ")
	if nodes == "" {
		nodes = "no known node"
	}
	switch {
	case len(result.Objects) == 0 && len(result.Records) == 0:
		fmt.Printf("nothing on store %s is left to settle (%s)\n", result.Store, nodes)
	case result.Forgotten:
		fmt.Printf("store %s forgotten (%s): %d objects settled (%s), %d with no copy left\n", result.Store, nodes, len(result.Objects), formatSize(bytes), lost)
	default:
		fmt.Printf("store %s (%s): %d objects to settle (%s), %d with no copy left; nothing changed: run again with --confirm to forget it (no file is deleted)\n", result.Store, nodes, len(result.Objects), formatSize(bytes), lost)
	}
	return nil
}

func dataList(args []string) error {
	fs := newFlags("data list")
	api := apiFlag(fs)
	project := fs.String("project", "", "only this project's objects")
	kind := fs.String("kind", "", "only objects of this kind: output, scratch or import")
	task := fs.String("task", "", "only outputs and run snapshots of tasks with this name")
	execution := fs.String("execution", "", "only outputs and run snapshots of the run this execution belongs to")
	limit := fs.Int("limit", 200, "at most this many objects, newest first")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 0 {
		return usageError("data list accepts no arguments")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	query := url.Values{"limit": {strconv.Itoa(*limit)}}
	if *project != "" {
		query.Set("project", *project)
	}
	if *kind != "" {
		query.Set("kind", *kind)
	}
	if *task != "" {
		query.Set("task", *task)
	}
	if *execution != "" {
		query.Set("execution", *execution)
	}
	payload, err := client.call(http.MethodGet, withQuery("/api/data/objects", query), nil)
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not list data objects: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var body struct {
		Objects []store.DataObject `json:"objects"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		return fmt.Errorf("decode data objects: %w", err)
	}
	fmt.Print(formatDataObjects(body.Objects))
	return nil
}

func formatDataObjects(objects []store.DataObject) string {
	if len(objects) == 0 {
		return "no data objects\n"
	}
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "OBJECT\tKIND\tLIFECYCLE\tPROJECT\tTASK\tNAME\tNODE\tSTATE\tFILES\tCONTENT\tPACK\tCOPIES\tSOURCE\tPATH")
	for _, o := range objects {
		files := "-"
		if o.Files != nil {
			files = strconv.FormatInt(*o.Files, 10)
		}
		source := o.SourceState
		if o.Kind == store.ObjectImport && o.DeleteSource && source == "present" {
			source = "present (delete once copied)"
		}
		if o.RegeneratedAs != nil {
			source += " (made again as " + *o.RegeneratedAs + ")"
		}
		if o.RegeneratedFrom != nil {
			source += " (made again from " + *o.RegeneratedFrom + ", the same files)"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\n", o.ID, o.Kind, dash(o.Lifecycle), dash(valueOr(o.Project)), dash(valueOr(o.Task)), dash(valueOr(o.Name)), o.Node, o.State, files,
			optionalSize(o.ContentBytes), optionalSize(o.PackBytes), o.Copies, source, o.SourcePath)
	}
	w.Flush()
	for _, o := range objects {
		if o.SourceReason != nil && *o.SourceReason != "" {
			fmt.Fprintf(&b, "%s: %s\n", o.ID, *o.SourceReason)
		}
		if o.RegenerationProblem != nil {
			fmt.Fprintf(&b, "%s: %s\n", o.ID, *o.RegenerationProblem)
		}
		if o.PackProblem != nil {
			fmt.Fprintf(&b, "%s: not packed yet: %s\n", o.ID, *o.PackProblem)
		}
	}
	return b.String()
}

func valueOr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func dataValues(args []string) error {
	fs := newFlags("data values")
	api := apiFlag(fs)
	storeID := fs.String("store", "", "only this volatile store")
	project := fs.String("project", "", "only this project's objects")
	simFree := fs.String("simulate-free", "", "dry-run sequential eviction to free at least this much (e.g. 20GiB, 500MiB, bytes)")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 0 {
		return usageError("data values accepts no arguments")
	}
	var freeBytes int64
	if *simFree != "" {
		freeBytes, err = parseByteSize(*simFree)
		if err != nil {
			return usageError("--simulate-free %q: %v", *simFree, err)
		}
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	query := url.Values{}
	if *storeID != "" {
		query.Set("store", *storeID)
	}
	if *project != "" {
		query.Set("project", *project)
	}
	if freeBytes > 0 {
		query.Set("simulate_free", strconv.FormatInt(freeBytes, 10))
	}
	payload, err := client.call(http.MethodGet, withQuery("/api/data/values", query), nil)
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not compute data values: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var res store.DataValuesResult
	if err := json.Unmarshal(payload, &res); err != nil {
		return fmt.Errorf("decode data values: %w", err)
	}
	fmt.Print(formatDataValues(res))
	return nil
}

func dataRoutes(args []string) error {
	fs := newFlags("data routes")
	api := apiFlag(fs)
	storeID := fs.String("store", "", "only objects on this store")
	project := fs.String("project", "", "only this project's objects")
	lane := fs.String("lane", "", "only this Layer 1 lane: compute-backed, checkpoint-chain or durable-retained")
	limit := fs.Int("limit", 200, "at most this many objects in the detail table (0: all)")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 0 {
		return usageError("data routes accepts no arguments")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	query := url.Values{}
	if *storeID != "" {
		query.Set("store", *storeID)
	}
	if *project != "" {
		query.Set("project", *project)
	}
	if *lane != "" {
		query.Set("lane", *lane)
	}
	if *limit >= 0 {
		query.Set("limit", strconv.Itoa(*limit))
	}
	payload, err := client.call(http.MethodGet, withQuery("/api/data/routes", query), nil)
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not report storage routes: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var res store.DataRoutesResult
	if err := json.Unmarshal(payload, &res); err != nil {
		return fmt.Errorf("decode data routes: %w", err)
	}
	fmt.Print(formatDataRoutes(res))
	return nil
}

func formatDataRoutes(res store.DataRoutesResult) string {
	var b strings.Builder
	fmt.Fprintf(&b, "cas_threshold: %s  release_checkpoint_walls_on_output: %v\n", formatSize(res.CASThresholdBytes), res.ReleaseCheckpointWallsOnOutput)
	if len(res.Summary) == 0 {
		b.WriteString("no routed data objects\n")
		return b.String()
	}
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "LANE\tOBJECTS\tBYTES\tRECLAIMABLE\tCAS_OBJECTS\tCAS_BYTES")
	for _, s := range res.Summary {
		fmt.Fprintf(w, "%s\t%d\t%s\t%s\t%d\t%s\n", s.Lane, s.Objects, formatSize(s.Bytes), formatSize(s.ReclaimableBytes), s.CASObjects, formatSize(s.CASBytes))
	}
	w.Flush()
	if len(res.Objects) > 0 {
		b.WriteString("\n")
		w = tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "OBJECT\tKIND\tSTORE\tPROJECT\tNAME/TASK\tSIZE\tLANE\tFORMAT\tACTION\tREASON")
		for _, o := range res.Objects {
			label := o.Name
			if label == "" {
				label = o.Task
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				o.ObjectID, o.Kind, dash(o.StoreID), dash(o.Project), dash(label), formatSize(o.Bytes), o.Lane, o.StorageFormat, o.Action, o.Reason)
		}
		w.Flush()
	}
	return b.String()
}

func formatDataValues(res store.DataValuesResult) string {
	if len(res.Objects) == 0 {
		return "no volatile data objects\n"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "policy: %s\n", res.Policy)
	writeTable := func(rows []store.ValueScore) {
		w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "OBJECT\tKIND\tSTORE\tNODE\tPROJECT\tNAME/TASK\tSIZE\tREGEN/FETCH\tDOWNSTREAM\tDELTA_T\tVALUE(s/GiB)\tSTATE")
		for _, o := range rows {
			label := o.Name
			if label == "" {
				label = o.Task
			}
			val := "inf"
			if o.ValuePerGiB != nil {
				val = fmt.Sprintf("%.2f", *o.ValuePerGiB)
			}
			state := "evictable"
			if !o.Evictable {
				state = "protected: " + o.ProtectedReason
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\n",
				o.ObjectID, o.Kind, o.StoreID, o.NodeID, dash(o.Project), dash(label), formatSize(o.Bytes),
				formatSecondsShort(o.RegenSeconds), o.DownstreamCount, formatSecondsShort(o.DeltaSeconds), val, state)
		}
		w.Flush()
	}
	writeTable(res.Objects)
	if len(res.Simulated) > 0 {
		var total int64
		for _, s := range res.Simulated {
			total += s.Bytes
		}
		fmt.Fprintf(&b, "\nsimulated sequential eviction (%d objects, %s):\n", len(res.Simulated), formatSize(total))
		writeTable(res.Simulated)
	}
	return b.String()
}

func formatSecondsShort(sec float64) string {
	if sec <= 0 {
		return "0s"
	}
	if sec < 1 {
		return fmt.Sprintf("%.2fs", sec)
	}
	d := time.Duration(sec * float64(time.Second)).Round(time.Second)
	return d.String()
}

func parseByteSize(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty size")
	}
	units := []struct {
		suffix string
		mult   int64
	}{
		{"TiB", 1 << 40}, {"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10},
		{"TB", 1000 * 1000 * 1000 * 1000}, {"GB", 1000 * 1000 * 1000}, {"MB", 1000 * 1000}, {"KB", 1000},
		{"T", 1 << 40}, {"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10}, {"B", 1},
	}
	upper := strings.ToUpper(s)
	mult := int64(1)
	num := s
	for _, u := range units {
		if strings.HasSuffix(upper, strings.ToUpper(u.suffix)) {
			mult = u.mult
			num = strings.TrimSpace(s[:len(s)-len(u.suffix)])
			break
		}
	}
	v, err := strconv.ParseFloat(num, 64)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("must be a positive size")
	}
	return int64(v * float64(mult)), nil
}

func dataFetch(args []string) error {
	fs := newFlags("data fetch")
	api := apiFlag(fs)
	project := fs.String("project", "", "the project the data belongs to (required)")
	node := fs.String("node", "", "the node to bring it to (required)")
	wait := fs.Bool("wait", false, "wait until the objects are unpacked and print their paths")
	timeout := fs.Duration("timeout", 0, "give up waiting after this long, exit 2 (0: never)")
	var names stringList
	fs.Var(&names, "data", "a data object by name (the newest packed); repeatable")
	objects, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if *project == "" || *node == "" || len(names)+len(objects) == 0 {
		return usageError("data fetch needs --project, --node and --data NAME or an OBJECT id")
	}
	if *timeout < 0 || (*timeout != 0 && !*wait) {
		return usageError("data fetch --timeout must be non-negative and used with --wait")
	}
	var client *apiClient
	if *wait {
		var stop context.CancelFunc
		_, client, stop, err = newInterruptibleClient(*api)
		if err == nil {
			defer stop()
		}
	} else {
		client, err = newAPIClient(*api)
	}
	if err != nil {
		return err
	}
	var body struct {
		Objects []store.FetchedObject `json:"objects"`
	}
	err = client.callJSON(http.MethodPost, "/api/data/fetches", store.FetchRequest{Project: *project, Node: *node, Data: names, Objects: objects}, &body)
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not bring data to nodes: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *wait {
		return waitForFetches(client, *node, *timeout, body.Objects)
	}
	for _, o := range body.Objects {
		state := "ordered"
		if !o.Ordered {
			state = "there or on its way already"
		}
		fmt.Println(o.ObjectID + ": " + state)
	}
	return nil
}

func waitForFetches(client *apiClient, node string, timeout time.Duration, pending []store.FetchedObject) error {
	return waitForFetchesTo(client, os.Stdout, os.Stderr, node, timeout, pending)
}

func waitForFetchesTo(client *apiClient, out, notes io.Writer, node string, timeout time.Duration, pending []store.FetchedObject) error {
	ctx := client.ctx
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
		client.ctx = ctx
	}
	stopped := func() error {
		if ctx.Err() == context.DeadlineExceeded {
			return withCode(fmt.Errorf("timed out waiting for data on node %s", node), waitTimeout)
		}
		return exitWith(130)
	}
	query := url.Values{"node": {node}}
	told := map[string]string{}
	for len(pending) != 0 {
		still := pending[:0]
		for _, o := range pending {
			var status store.PlacementStatus
			path := withQuery("/api/data/objects/"+url.PathEscape(o.ObjectID)+"/placement", query)
			err := client.callJSON(http.MethodGet, path, nil, &status)
			switch {
			case ctx.Err() != nil:
				return stopped()
			case routeMissing(err):
				return fmt.Errorf("the daemon does not report fetch status: %s", olderDaemonHint())
			case err != nil:
				return err
			}
			switch status.State {
			case "ready":
				fmt.Fprintln(out, o.ObjectID+": "+status.Path)
			case "fetching":
				if status.Detail != "" && told[o.ObjectID] != status.Detail {
					told[o.ObjectID] = status.Detail
					fmt.Fprintln(notes, o.ObjectID+": "+status.Detail)
				}
				still = append(still, o)
			default:
				problem := status.Problem
				if problem == "" {
					problem = status.State
				}
				return fmt.Errorf("fetch %s on node %s: %s", o.ObjectID, node, problem)
			}
		}
		pending = still
		if len(pending) > 0 && !sleepFunc(ctx, 2*time.Second) {
			return stopped()
		}
	}
	return nil
}

func msysRewritten(p string) bool {
	if os.Getenv("MSYSTEM") == "" {
		return false
	}
	q := strings.ToLower(strings.ReplaceAll(p, `\`, "/"))
	i := strings.Index(q, "/git/")
	if len(q) < 3 || q[1] != ':' || i < 0 {
		return false
	}
	rest := q[i+len("/git/"):]
	for _, top := range []string{"srv/", "root/", "home/", "var/", "mnt/", "opt/", "tmp/", "data/", "media/"} {
		if strings.HasPrefix(rest, top) {
			return true
		}
	}
	return false
}
