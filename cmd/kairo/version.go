package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"

	"kairo/internal/buildinfo"
	"kairo/internal/store"
)

func versionCommand(args []string) error {
	fs := newFlags("version")
	api := apiFlag(fs)
	positional, err := parseFlags(fs, leafArgs(args))
	if err != nil {
		return err
	}
	if len(positional) != 0 {
		return usageError("version accepts no arguments")
	}
	var health struct {
		Version string `json:"version"`
	}
	client, err := newAPIClient(*api)
	if err == nil {
		err = client.callJSON(http.MethodGet, "/health", nil, &health)
	}
	printVersions(health.Version, err)
	if err == nil {
		printAgentBuilds(client, health.Version)
	}
	return nil
}

func printVersions(daemon string, daemonErr error) {
	cli := buildinfo.Version()
	fmt.Printf("kairo cli %s\n", cli)
	switch {
	case daemonErr != nil:
		fmt.Printf("daemon unreachable: %v\n", daemonErr)
	case daemon == "":
		fmt.Println("daemon version unknown (it predates version reporting)")
		fmt.Fprintf(os.Stderr, "warning: %s\n", olderDaemonHint())
	default:
		fmt.Printf("daemon %s\n", daemon)
		if daemon != cli {
			fmt.Fprintf(os.Stderr, "warning: the CLI (%s) and the daemon (%s) come from different builds; restart the daemon from the same build if commands fail\n", cli, daemon)
		}
	}
}

func printAgentBuilds(client *apiClient, daemon string) {
	payload, err := client.call(http.MethodGet, "/api/resources", nil)
	if err != nil {
		return
	}
	sayAgentBuilds(payload, daemon)
}

func sayAgentBuilds(resources []byte, daemon string) {
	var body struct {
		Nodes []store.NodeBuild `json:"nodes"`
	}
	if json.Unmarshal(resources, &body) != nil {
		return
	}
	for _, n := range body.Nodes {
		build := n.Build
		if build == "" {
			build = "unknown (it predates build reporting)"
		}
		if daemon == "" || daemon == "unknown" || n.Build == daemon {
			fmt.Printf("agent %s %s\n", n.NodeID, build)
			continue
		}
		fmt.Printf("agent %s %s, not the daemon's build\n", n.NodeID, build)
		fmt.Fprintf(os.Stderr, "warning: node %s's agent and the daemon (%s) come from different builds; replace the agent from the daemon's build (ops/replace-linux-agents.sh, ops/windows/replace-agent.ps1)\n", n.NodeID, daemon)
	}
}
