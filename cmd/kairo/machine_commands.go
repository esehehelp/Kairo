package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func machineApply(args []string) error {
	fs := newFlags("machine apply")
	api := apiFlag(fs)
	dryRun := fs.Bool("dry-run", false, "print the changes without applying them")
	force := fs.Bool("force", false, "let go of a volatile store that holds kept scratch, or that is its node's last volatile store")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("machine apply requires a machines TOML file")
	}
	body, err := os.ReadFile(positional[0])
	if err != nil {
		return err
	}
	spec, err := machine.Parse(string(body))
	if err != nil {
		return fmt.Errorf("%s: %w", positional[0], err)
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodPost, "/api/machines", struct {
		machine.Spec
		DryRun bool `json:"dry_run"`
		Force  bool `json:"force,omitempty"`
	}{spec, *dryRun, *force})
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var result store.MachineApplyResult
	if err := json.Unmarshal(payload, &result); err != nil {
		return fmt.Errorf("decode apply response: %w", err)
	}
	verb := "applied"
	if result.DryRun {
		verb = "would apply"
	}
	fmt.Print(formatApply(verb, result))
	return nil
}

func formatApply(verb string, result store.MachineApplyResult) string {
	var b strings.Builder
	changes := len(result.Changes) + len(result.HostChanges) + len(result.StoreChanges)
	if changes == 0 {
		declared := []string{fmt.Sprintf("%d GPUs", result.Unchanged)}
		if result.UnchangedHosts != 0 {
			declared = append(declared, fmt.Sprintf("%d hosts", result.UnchangedHosts))
		}
		if result.UnchangedStores != 0 {
			declared = append(declared, fmt.Sprintf("%d stores", result.UnchangedStores))
		}
		fmt.Fprintf(&b, "%s: no changes (%s declared)\n", verb, strings.Join(declared, ", "))
	} else {
		fmt.Fprintf(&b, "%s: %d change(s), %d unchanged\n", verb, changes, result.Unchanged+result.UnchangedHosts+result.UnchangedStores)
	}
	for _, c := range result.Changes {
		switch {
		case c.From == "":
			fmt.Fprintf(&b, "  + %s  %s\n", c.UUID, c.To)
		case c.To == "":
			fmt.Fprintf(&b, "  - %s  %s\n", c.UUID, c.From)
		default:
			fmt.Fprintf(&b, "  ~ %s  %s -> %s\n", c.UUID, c.From, c.To)
		}
	}
	for _, c := range result.HostChanges {
		switch {
		case c.From == nil:
			fmt.Fprintf(&b, "  + host %s  %s\n", c.Host, strings.Join(hostFields(*c.To), "; "))
		case c.To == nil:
			fmt.Fprintf(&b, "  - host %s\n", c.Host)
		default:
			from, to := hostFields(*c.From), hostFields(*c.To)
			var diff []string
			for i := range from {
				if from[i] != to[i] {
					name, before, _ := strings.Cut(from[i], " ")
					_, after, _ := strings.Cut(to[i], " ")
					diff = append(diff, name+" "+before+" -> "+after)
				}
			}
			fmt.Fprintf(&b, "  ~ host %s  %s\n", c.Host, strings.Join(diff, "; "))
		}
	}
	for _, c := range result.StoreChanges {
		switch {
		case c.From == nil:
			fields := storeFields(*c.To)
			if !c.To.Drain {
				fields = fields[:len(fields)-1]
			}
			fmt.Fprintf(&b, "  + store %s  %s\n", c.Store, strings.Join(fields, "; "))
		case c.To == nil:
			fmt.Fprintf(&b, "  - store %s\n", c.Store)
		default:
			from, to := storeFields(*c.From), storeFields(*c.To)
			var diff []string
			for i := range from {
				if from[i] != to[i] {
					name, before, _ := strings.Cut(from[i], " ")
					_, after, _ := strings.Cut(to[i], " ")
					diff = append(diff, name+" "+before+" -> "+after)
				}
			}
			fmt.Fprintf(&b, "  ~ store %s  %s\n", c.Store, strings.Join(diff, "; "))
		}
	}
	for _, s := range result.ClearedSettings {
		fmt.Fprintf(&b, "  - setting %s/%s  %s: %s (no longer controllable)\n", s.HostID, s.DeviceID, s.Owner.String(), s.Settings.String())
	}
	if len(result.SelfPending) != 0 {
		fmt.Fprintf(&b, "note: %s sent declarations of their own (%s) not applied yet: once one is, it replaces this file's part for its node\n", strings.Join(result.SelfPending, ", "), machine.DeclarationFile)
	}
	if len(result.SelfDeclared) != 0 {
		fmt.Fprintf(&b, "not %s for %s: they declare themselves (%s beside their agent's configuration), so this file's part for them is left as they declared it\n",
			strings.TrimPrefix(verb, "would "), strings.Join(result.SelfDeclared, ", "), machine.DeclarationFile)
	}
	return b.String()
}

func storeFields(s machine.Store) []string {
	s = s.Normalized()
	return []string{
		"class " + s.Class,
		"node " + s.Node,
		"executor " + dash(s.Executor),
		"root " + s.Root,
		"filesystem " + s.Filesystem,
		"backend " + s.Backend,
		"reserve_free_bytes " + fmt.Sprint(s.ReserveFreeBytes),
		"drain " + fmt.Sprint(s.Drain),
	}
}

func hostFields(h machine.Host) []string {
	devices := []string{}
	for _, d := range h.Devices {
		var overrides []string
		if d.MaxSlowdown != nil {
			overrides = append(overrides, "max_slowdown="+number(*d.MaxSlowdown))
		}
		if d.Control != nil {
			overrides = append(overrides, fmt.Sprintf("control=%t", *d.Control))
		}
		devices = append(devices, d.ID+"("+strings.Join(overrides, ",")+")")
	}
	return []string{
		"nodes " + strings.Join(h.Nodes, ","),
		"controller " + dash(h.Controller),
		"max_slowdown " + number(h.MaxSlowdown),
		"devices " + dash(strings.Join(devices, ",")),
	}
}

func machineShow(args []string) error {
	fs := newFlags("machine show")
	api := apiFlag(fs)
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 0 {
		return usageError("machine show accepts no arguments")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodGet, "/api/machines", nil)
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var machines store.Machines
	if err := json.Unmarshal(payload, &machines); err != nil {
		return fmt.Errorf("decode machines: %w", err)
	}
	fmt.Print(formatMachines(machines))
	return nil
}

func formatMachines(m store.Machines) string {
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NODE\tGPU\tSTATE")
	for _, gpu := range m.GPUs {
		state := gpu.State
		if gpu.LeavingAt != "" {
			state += ", leaving (nothing new is placed on it)"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\n", gpu.NodeID, gpu.UUID, state)
	}
	w.Flush()
	if len(m.Undeclared) != 0 {
		fmt.Fprintln(&b, "\nreported but not declared for the node (not scheduled):")
		for _, gpu := range m.Undeclared {
			declared := "declared for no node"
			if gpu.DeclaredNodeID != nil {
				declared = "declared for " + *gpu.DeclaredNodeID
			}
			fmt.Fprintf(&b, "  %s  on %s (%s), %s\n", gpu.UUID, gpu.NodeID, gpu.ProviderID, declared)
		}
	}
	if len(m.Hosts) != 0 {
		fmt.Fprintln(&b)
		w = tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "HOST\tNODES\tCONTROLLER")
		for _, host := range m.Hosts {
			fmt.Fprintf(w, "%s\t%s\t%s\n", host.ID, strings.Join(host.Nodes, ","), dash(host.Controller))
		}
		w.Flush()
		fmt.Fprintln(&b)
		w = tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "HOST\tDEVICE\tMAX_SLOWDOWN\tCONTROL")
		for _, device := range m.Devices {
			control := "no"
			switch {
			case device.Controllable():
				control = "yes"
			case device.Control:
				control = "no (no controller)"
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", device.HostID, device.DeviceID, number(device.MaxSlowdown), control)
		}
		w.Flush()
	}
	if len(m.Stores) != 0 {
		fmt.Fprintln(&b)
		w = tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "STORE\tCLASS\tNODE\tEXECUTOR\tROOT\tFILESYSTEM")
		for _, s := range m.Stores {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", s.ID, s.Class, s.Node, dash(s.Executor), s.Root, s.Filesystem)
		}
		w.Flush()
	}
	b.WriteString(formatDeclarations(m.Declarations))
	return b.String()
}
