package main

import (
	"fmt"
	"net/http"
	"net/url"

	"kairo/internal/store"
)

func projectRemove(args []string) error {
	fs := newFlags("project remove")
	api := apiFlag(fs)
	actor := fs.String("actor", defaultActor(), "who acts")
	dryRun := fs.Bool("dry-run", false, "tell what would be removed, removing nothing")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("project remove takes PROJECT")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	var result store.RemoveProjectResult
	body := map[string]any{"dry_run": *dryRun, "actor": *actor}
	if err = client.callJSON(http.MethodPost, "/api/projects/"+url.PathEscape(positional[0])+"/remove", body, &result); err != nil {
		return err
	}
	switch {
	case result.Removed && result.DryRun:
		fmt.Printf("would remove project %s: %d tasks, %d executions, %d data objects\n", result.Project, result.Tasks, result.Executions, result.Objects)
	case result.Removed:
		fmt.Printf("removed project %s: %d tasks, %d executions, %d data objects\n", result.Project, result.Tasks, result.Executions, result.Objects)
	case result.DryRun:
		fmt.Printf("would remove project %s (%d tasks, %d executions, %d data objects) once the %d copies and placements of its data are deleted, %d data objects dropped for it\n",
			result.Project, result.Tasks, result.Executions, result.Objects, result.Waiting, result.Dropped)
	default:
		fmt.Printf("removing project %s (%d tasks, %d executions, %d data objects): %d data objects dropped; it goes once the %d copies and placements of its data are deleted (kairo data list --project %s shows them), and no apply or rerun is taken for it until then\n",
			result.Project, result.Tasks, result.Executions, result.Objects, result.Dropped, result.Waiting, result.Project)
	}
	return nil
}
