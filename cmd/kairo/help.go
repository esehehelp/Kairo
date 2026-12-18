package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

type cliError struct {
	code int
	msg  string
	raw  bool
}

func (e *cliError) Error() string { return e.msg }

var errHelpShown = errors.New("help shown")

const exitUsage = 2

func usageError(format string, args ...any) error {
	return &cliError{code: exitUsage, msg: fmt.Sprintf(format, args...)}
}

func exitCode(err error) int {
	var ce *cliError
	if errors.As(err, &ce) {
		return ce.code
	}
	return 1
}

func reportError(w io.Writer, err error) {
	var ce *cliError
	if errors.As(err, &ce) {
		if ce.msg == "" {
			return
		}
		if ce.raw {
			fmt.Fprintln(w, strings.TrimRight(ce.msg, "\n"))
			return
		}
	}
	fmt.Fprintln(w, "kairo:", err)
}

func isHelpArg(arg string) bool {
	switch arg {
	case "help", "-h", "--help", "-help", "-?", "/?":
		return true
	}
	return false
}

type command struct {
	name    string
	args    string
	summary string
	run     func([]string) error
}

type commandGroup struct {
	name    string
	note    string
	subs    []command
	aliases map[string]string
}

type topCommand struct {
	name    string
	summary string
	args    string
	help    string
	run     func([]string) error
	group   *commandGroup
}

var topAliases = map[string]string{
	"tasks": "task", "projects": "project", "executions": "execution", "exec": "execution",
	"queues": "queue", "resources": "resource", "machines": "machine", "nodes": "node", "tokens": "token",
	"stores": "store", "scratch": "store status", "storage": "store",
	"log": "logs (or kairo task logs)", "status": "project status", "ls": "task list",
	"list": "task list", "wait": "task wait", "watch": "project watch", "apply": "project apply",
	"show": "task show", "cancel": "task cancel", "rerun": "task rerun", "-v": "version",
	"--version": "version", "health": "doctor", "daemon": "serve", "server": "serve",
	"hosts": "hardware", "host": "hardware", "devices": "hardware", "device": "hardware",
	"benchmark": "bench", "perf": "bench",
}

const remoteNote = "API commands take --api URL (default $KAIRO_API, else " + defaultAPIURL + "); the token comes from\n" +
	"$KAIRO_TOKEN, $KAIRO_TOKEN_FILE or <user config dir>/kairo/token, the CA from $KAIRO_CA_FILE or <user config dir>/kairo/ca.pem."

var topCommands []*topCommand

func bind(f func(string, []string) error, action string) func([]string) error {
	return func(args []string) error { return f(action, args) }
}

func scope(kind, action string) func([]string) error {
	return func(args []string) error { return scopeAction(kind, action, args) }
}

func init() {
	topCommands = []*topCommand{
		{name: "project", summary: "declare (apply), inspect (status) and watch projects", group: &commandGroup{
			subs: []command{
				{"validate", "[DIR|FILE] [--json]", "check a project's declaration locally (DIR: its kairo_project.toml and kairo_task.toml)", projectValidate},
				{"apply", "[DIR|FILE] [--json]", "declare a project's tasks from the files it is declared from (default: this directory's kairo_project.toml and kairo_task.toml; additive; declared tasks are immutable)", projectApply},
				{"status", "PROJECT [--task T]... [--match PREFIX] [--state S,..] [--live] [--since D]", "project status as JSON", projectStatusCommand},
				{"watch", "PROJECT [--match PREFIX] [--interval D] [--exit-when-idle]", "stream state and progress changes, one line each", projectWatch},
				{"prune", "[DIR|FILE] [--write]", "keep only the tasks of the kairo_task.toml (or spec FILE) that can still run", projectPrune},
				{"files", "PROJECT [--add FILE]... [--drop FILE]... [--move OLD=NEW]...", "the files the project is declared from (an apply from any other is refused)", projectFiles},
				{"split", "FILE [--write]", "split a spec file into kairo_project.toml and kairo_task.toml, and declare the project from them", projectSplit},
				{"pause", "PROJECT [--force [--grace D] [--reason R]] [--no-wait]", "pause every task of the project", scope("project", "pause")},
				{"resume", "PROJECT", "resume the project", scope("project", "resume")},
				{"merge", "FROM INTO [--rename OLD=NEW]... [--dry-run]", "move everything of project FROM into project INTO, ids unchanged (nothing of FROM may run or wait)", projectMerge},
				{"remove", "PROJECT [--dry-run]", "remove a project nothing of which ran (its tasks ended): its data is dropped, and once the copies are deleted everything Kairo keeps of it goes", projectRemove},
			},
			aliases: map[string]string{
				"get": "status", "show": "status", "describe": "status", "info": "status",
				"ls": "status (or kairo task list)", "list": "status (or kairo task list)",
				"check": "validate", "lint": "validate", "submit": "apply", "declare": "apply", "create": "apply", "up": "apply",
				"monitor": "watch", "follow": "watch", "wait": "watch (or kairo task wait)",
			},
		}},
		{name: "task", summary: "list, show, wait for, read logs of, pause, checkpoint, cancel or rerun tasks", group: &commandGroup{
			note: "QUEUE may be left out for tasks declared by a ProjectSpec: it is looked up.",
			subs: []command{
				{"list", "PROJECT [--state S,..] [--match PREFIX] [--live] [--since D] [--all] [--json]", "tasks as a table (default: live and updated in the last 24h)", taskList},
				{"show", "PROJECT [QUEUE] TASK [--json]", "one task: spec, dependencies, executions, attempts, log paths and output objects", taskShow},
				{"logs", "PROJECT [QUEUE] TASK [--tail N] [-f] [--stream S] [--attempt A] [--rank R]", "print or follow attempt logs", taskLogs},
				{"wait", "PROJECT [QUEUE] TASK [TASK...] | PROJECT --match PREFIX [--until terminal|started] [--timeout D]", "wait for tasks, one line per state change (exit 0 ok, 1 failed, 2 timeout, 3 error)", taskWait},
				{"pause", "PROJECT [QUEUE] TASK [--force [--grace D] [--reason R]] [--no-wait]", "checkpoint and pause a task, or end it with --force", scope("task", "pause")},
				{"resume", "PROJECT [QUEUE] TASK", "resume a paused task", scope("task", "resume")},
				{"cancel", "PROJECT [QUEUE] TASK [--dry-run]", "cancel a task that is not running (pause --force a running one)", taskCancel},
				{"rerun", "PROJECT [QUEUE] TASK [--from-checkpoint latest|COMMAND_ID] [--source current|SNAPSHOT]", "run a failed, blocked, stopped or cancelled task again, or continue a succeeded one from a checkpoint (in newer code too)", taskRerun},
				{"checkpoint", "PROJECT [QUEUE] TASK [--wait] [--timeout D]", "have a running task publish a checkpoint and carry on; its output is then packed as a run snapshot (task show and data list --task name it); another task of the project reads that output as it was then with an input of task = \"TASK\" and checkpoint = \"latest\" (fixed when its run is made) or the checkpoint's command id", taskCheckpoint},
			},
			aliases: map[string]string{
				"get": "show", "describe": "show", "info": "show", "inspect": "show", "status": "show", "detail": "show",
				"ls": "list", "ps": "list", "all": "list",
				"log": "logs", "tail": "logs", "output": "logs", "follow": "logs",
				"stop": "cancel (or pause --force for a running task)", "kill": "pause --force", "abort": "cancel",
				"delete": "cancel", "rm": "cancel", "remove": "cancel",
				"retry": "rerun", "restart": "rerun", "run": "rerun",
				"watch": "wait (or kairo project watch)", "await": "wait", "monitor": "wait",
				"suspend": "pause", "continue": "resume", "unpause": "resume",
				"save": "checkpoint", "snapshot": "checkpoint",
			},
		}},
		{name: "execution", summary: "submit, list, show, withdraw executions; their logs", group: &commandGroup{
			subs: []command{
				{"submit", "FILE", "submit an execution TOML file", executionSubmit},
				{"list", "[--project P] [--queue Q] [--task T] [--state S] [--limit N]", "list executions (JSON)", executionList},
				{"show", "EXECUTION_ID", "one execution (JSON)", bind(executionByID, "show")},
				{"withdraw", "EXECUTION_ID", "withdraw an execution that has not started", bind(executionByID, "withdraw")},
				{"logs", "EXECUTION_ID [--tail N] [-f] [--stream S] [--attempt A]", "print or follow the logs of an execution's attempts", executionLogs},
			},
			aliases: map[string]string{
				"ls": "list", "get": "show", "describe": "show", "status": "show",
				"cancel": "withdraw", "stop": "withdraw", "rm": "withdraw", "delete": "withdraw",
				"log": "logs", "tail": "logs",
			},
		}},
		{name: "logs", summary: "print or follow one attempt's log by ATTEMPT_ID (task logs finds the attempt)", run: logsCommand,
			args: "ATTEMPT_ID [--stream stdout|stderr] [--tail BYTES] [-f]",
			help: "print an attempt's log (default stderr, whole), or follow it; kairo task logs finds the attempt of a task"},
		{name: "queue", summary: "pause or resume a queue", group: &commandGroup{
			subs: []command{
				{"pause", "PROJECT QUEUE [--force [--grace D] [--reason R]] [--no-wait]", "pause every task of the queue", scope("queue", "pause")},
				{"resume", "PROJECT QUEUE", "resume the queue", scope("queue", "resume")},
			},
			aliases: map[string]string{"suspend": "pause", "continue": "resume", "unpause": "resume"},
		}},
		{name: "resource", summary: "resource status, quarantine, enable, reconcile", group: &commandGroup{
			subs: []command{
				{"status", "[--all] [--json]", "per node: GPUs, cpu, ram, disk, holders and external claims (--all: also disabled nodes')", bind(resourceAction, "status")},
				{"waits", "[--since D] [--json]", "how long executions waited for admission over the last D (default 24h), by reason, node, project and queue", bind(resourceAction, "waits")},
				{"quarantine", "RESOURCE_ID [--reason R]", "stop placing work on a resource", bind(resourceAction, "quarantine")},
				{"enable", "RESOURCE_ID", "release a quarantined resource", bind(resourceAction, "enable")},
				{"reconcile", "RESOURCE_ID [--confirm-process-absent]", "clear a resource held by stale attempts", bind(resourceAction, "reconcile")},
			},
			aliases: map[string]string{"ls": "status", "list": "status", "show": "status", "release": "enable"},
		}},
		{name: "service", summary: "reach a port a running task publishes, through the daemon", group: &commandGroup{
			subs: []command{
				{"list", "[--json]", "the attempts on the service segment: their address and the ports they serve", serviceList},
				{"url", "PROJECT NAME PORT", "the URL of a port at the daemon, NAME a task or the dns its tasks declare (each request goes to one of their running attempts; Kairo's token as Bearer in Authorization, or in Kairo-Authorization with the service's own in Authorization; the Kairo CA)", serviceURL},
				{"forward", "PROJECT NAME PORT [--listen ADDR]", "serve the port of a task or a dns on this machine (default 127.0.0.1:PORT), through the daemon", serviceForward},
			},
		}},
		{name: "machine", summary: "declare which node holds which GPU and which host holds which node (apply), and show it", group: &commandGroup{
			subs: []command{
				{"apply", "FILE [--dry-run] [--force] [--json]", "replace the machine declaration with FILE's, except for the nodes that declare themselves (host.toml beside their agent's configuration)", machineApply},
				{"show", "[--json]", "declared GPUs and their state, GPUs reported but not declared, hosts and their devices' policies, and the nodes that declare themselves", machineShow},
				{"check", "--agent-config AGENT.toml [--json]", "on a host: read host.toml beside AGENT.toml and ask the daemon what declaring it would change (nothing is applied; the agent applies it once the file is saved)", machineCheck},
				{"export", "NODE", "a node's declaration as the daemon holds it, written as host.toml (to start that node declaring itself)", machineExport},
				{"forget", "NODE [--gpu UUID]... [--store ID]... [--all] [--confirm] [--json]", "take GPUs, stores or all a dead node declares off it (the node retired or fenced, with no lease on them), so they can be declared on another; the node no longer declares itself (without --confirm, nothing changes)", machineForget},
			},
			aliases: map[string]string{
				"status": "show", "get": "show", "ls": "show", "list": "show",
				"declare": "apply", "submit": "apply", "set": "apply",
			},
		}},
		{name: "store", summary: "the places Kairo keeps data in: what they hold, and kept scratch", group: &commandGroup{
			subs: []command{
				{"status", "[--json]", "per store: class, node, state, filesystem total and free, Kairo's bytes by class, external; kept scratch", storeStatus},
				{"catalogue", "ROOT [--json]", "what a durable store's directory holds, read from the descriptions beside its copies (no daemon needed)", storeCatalogue},
				{"compact", "ROOT [--threshold 64MiB] [--dry-run] [--gc] [--json]", "route large files (>= threshold) on a durable store into deduplicated CAS blobs, skipping recompression for precompressed files, and optionally GC unreferenced blobs", storeCompact},
			},
			aliases: map[string]string{"show": "status", "ls": "status", "list": "status", "get": "status"},
		}},
		{name: "secret", summary: "secrets the daemon holds sealed and hands to an attempt's container at /kairo/secrets/NAME, in memory (issue #135)", group: &commandGroup{
			subs: []command{
				{"put", "--projects P,.. (--file F... | --tar FILE|-) [--json] NAME", "seal files as secret NAME for those projects (replacing it if held); waiting executions that name it take it from the daemon", secretPut},
				{"list", "[--json]", "the secrets held: projects, files, bytes, last change and by whom (never their content)", secretList},
				{"remove", "NAME...", "remove secrets: waiting executions that name one need it on a node again", secretRemove},
			},
			aliases: map[string]string{"ls": "list", "show": "list", "rm": "remove", "delete": "remove", "set": "put"},
		}},
		{name: "fabric", summary: "the network every node is on (issue #47): its prefix, and each node's address, key and endpoints", group: &commandGroup{
			subs: []command{
				{"list", "[--json]", "the fabric's prefix and its nodes: address, public key, port, endpoints; its links and segments", fabricList},
				{"segment-add", "[--mtu N] [--json] NODE...", "a segment (an L2 network over VXLAN, EVPN) made by hand on those nodes; gangs get their own", fabricSegmentAdd},
				{"segment-remove", "VNI...", "remove segments: their nodes take down the bridge and VXLAN device", fabricSegmentRemove},
				{"flows", "[--since D|TIME] [--json]", "the flows on the service segment that its policy (fabric.service_policy) would drop: same project, or a port's allow; counted, not dropped, while the policy is count", fabricFlows},
			},
			aliases: map[string]string{"ls": "list", "show": "list", "status": "list"},
		}},
		{name: "data", summary: "what Kairo keeps: packed outputs, kept scratch and imported directories, and their durable copies", group: &commandGroup{
			note: "An import packs directories of a node (outside every store) onto its volatile store and copies them to a durable store; with --delete-source each is deleted once its copy is verified.",
			subs: []command{
				{"import", "--project P --node N [--name NAME] [--delete-source | --regenerable-by TASK] [--json] PATH...", "import directories of a node: packed, copied to a durable store, read back", dataImport},
				{"list", "[--project P] [--kind K] [--task NAME] [--execution ID] [--limit N] [--json]", "data objects, newest first; --task and --execution select run outputs", dataList},
				{"values", "[--store S] [--project P] [--simulate-free SIZE] [--json]", "volatile data ranked by state-dependent retention value V(o|S) = delta_T / size; --simulate-free previews sequential eviction order", dataValues},
				{"routes", "[--store S] [--project P] [--lane L] [--limit N] [--json]", "two-stage storage router view (Layer 1 compute/checkpoint/durable lanes and Layer 2 CAS routing)", dataRoutes},
				{"fetch", "--project P --node N [--data NAME]... [OBJECT...] [--wait [--timeout D]]", "bring data objects to a node; --wait prints their paths once unpacked (exit 2 on timeout)", dataFetch},
				{"cancel", "OBJECT...", "abandon imports not packed yet (their paths are left as they are)", dataCancel},
				{"drop", "--project P [--match NAME_PREFIX] [--task-match TASK_PREFIX] [--reason TEXT] [--confirm] [--json] [OBJECT|NAME...]", "data made again or fetched again (a corpus, a mix, raw data): keep only its file list, delete every copy; without --confirm, say what would go", dataDrop},
				{"release", "[--all] [--confirm] [--json] [OBJECT...]", "sources Kairo kept once copied (an output or scratch holding what its pack does not): delete them, losing that; without --confirm, say what would go", dataRelease},
				{"forget", "--store STORE [--confirm] [--json]", "a store no longer declared, whose node has no enabled executor: settle what Kairo still counts on there (temporal data made again when read, packing abandoned, kept sources deleted, its copies and placements dropped); no file is deleted; without --confirm, say what would change", dataForget},
			},
			aliases: map[string]string{"ls": "list", "show": "list", "add": "import"},
		}},
		{name: "source", summary: "code snapshots: the files tasks run in, made at project apply", group: &commandGroup{
			note: "A task with [tasks.execution] source = NAME runs in the snapshot of [sources.NAME] made when it was declared (kairo project apply), its cwd relative to it.",
			subs: []command{
				{"list", "[--project P] [--limit N] [--json]", "snapshots, newest first: project, source, files, size, git state at apply", sourceList},
				{"show", "ID [--files] [--json]", "a snapshot: where and when it was made, the tasks bound to it, its files", sourceShow},
				{"diff", "A B", "the files added (+), removed (-) and changed (M) from snapshot A to B", sourceDiff},
			},
			aliases: map[string]string{"ls": "list"},
		}},
		{name: "hardware", summary: "device settings of hosts: show, set, reset and bench them", group: &commandGroup{
			note: "DEVICE is a GPU UUID or cpu (a bench also takes disk:FILESYSTEM and net:NODE); a host's controller (kairo controller) carries the settings out.",
			subs: []command{
				{"show", "[HOST] [--json]", "per host: devices, policy, desired and applied settings, errors, controller", hardwareShow},
				{"set", "HOST DEVICE [--graphics-clock-max MHz] [--memory-clock MHz] [--power-limit W] [--cpu-max-freq MHz | --cpu-max-perf PCT]", "set a device's manual setting (it overrides bench and policy settings)", hardwareSet},
				{"reset", "HOST DEVICE", "clear a device's manual setting", hardwareReset},
				{"bench", "HOST DEVICE [--kinds K,...] [--node NODE] [--dry-run] [--json]", "measure a device's performance and energy at each setting, after all other finite work", hardwareBench},
				{"profile", "HOST [DEVICE] [--json]", "per device and kind the measured curve, the point for its max_slowdown, and drift from its previous bench", hardwareProfile},
				{"bench-run", "--run RUN_ID", "the bench driver (the argv of a bench execution; runs inside its attempt)", hardwareBenchRun},
			},
			aliases: map[string]string{
				"status": "show", "get": "show", "ls": "show", "list": "show",
				"clear": "reset", "unset": "reset", "default": "reset", "limit": "set", "apply": "set",
				"benchmark": "bench", "measure": "bench", "curve": "profile", "profiles": "profile",
			},
		}},
		{name: "control", summary: "the control plane's own snapshot (Kairo keeps itself)", group: &commandGroup{
			note: "The daemon declares a control-snapshot task (project kairo) every control_snapshot_minutes; its output is copied to every durable store.",
			subs: []command{
				{"snapshot", "[--out DIR]", "write the daemon's database dump, code snapshots, configuration and TLS as one tar (in a control-snapshot attempt: its output directory, what its task keeps)", controlSnapshot},
				{"rebuild-dump", "--base FILE --delta DIR [--out FILE]", "make a database dump again from its base (a snapshot's kairo.dump) and a later snapshot's difference from it (kairo.dump.recipe, kairo.dump.new in DIR)", controlRebuildDump},
			},
		}},
		{name: "node", summary: "quarantine, release or fence nodes; tell Kairo its owner uses one", group: &commandGroup{
			subs: []command{
				{"owner-use", "NODE_ID [--gpu UUID]... [--cpu] [--ram] [--for D]", "its owner uses the node (every resource, or those named): nothing is placed there, and the work there that can checkpoint is suspended", nodeOwnerUse},
				{"owner-done", "NODE_ID", "its owner is done: the node's resources are Kairo's again once nothing else is seen using them", nodeOwnerDone},
				{"quarantine", "NODE_ID|--all [--reason R]", "suspend or end the work on a node", bind(nodeAction, "quarantine")},
				{"release", "NODE_ID|--all", "end a node quarantine", bind(nodeAction, "release")},
				{"quarantine-status", "", "current node quarantines (JSON)", bind(nodeAction, "quarantine-status")},
				{"fence", "NODE_ID --confirm-agent-gone [--reason R]", "make the leases of a node whose agent is gone stale", bind(nodeAction, "fence")},
				{"retire", "NODE_ID --confirm-node-gone [--reason R]", "a node gone for good: fence it, release its stale leases, disable it", bind(nodeAction, "retire")},
			},
			aliases: map[string]string{"status": "quarantine-status", "ls": "quarantine-status", "list": "quarantine-status", "enable": "release"},
		}},
		{name: "doctor", summary: "check the API URL, token and versions", run: doctorCommand,
			args: "[--api URL]", help: "check the API URL and token, show both versions and the resources"},
		{name: "version", summary: "print the CLI version and the daemon's", run: versionCommand,
			args: "[--api URL]", help: "print the CLI version and, when reachable, the daemon's"},
		{name: "serve", summary: "run the daemon (--config DAEMON.toml)", run: serve,
			args: "--config DAEMON.toml", help: "run the daemon"},
		{name: "agent", summary: "run this host as a remote node (--config AGENT.toml)", run: agentCommand,
			args: "--config AGENT.toml | setup --config AGENT.toml [--user NAME]", help: "run this host as a remote node: its providers and executors report to the daemon; setup, run once as root on a Linux host, makes what the agent needs of the host: the pool of its containers' store, the timer that gives back its space, the tmpfs of its delivered secrets"},
		{name: "host-health", summary: "write what root reads of this host for an agent that is not root (Linux; kairo-host-health.service runs it)", run: hostHealthCommand,
			args: "[--out FILE]", help: "write, as root, what an agent that is not root cannot read of this host itself (lvs's report every 15 s) to FILE, which the agent reads; kairo agent setup --user NAME puts it in a service"},
		{name: "input-report", summary: "write when the owner last used the keyboard or mouse, for this host's agent (Windows; in the owner's session)", run: inputReport,
			args: "[--out FILE] [--every D]", help: "write, every few seconds, the owner's last keyboard or mouse input to the file this host's agent reads ([owner_use] input_file): the agent runs in session 0 and cannot see it"},
		{name: "loader", summary: "streams: raw records in a fixed, resumable order, handed to ranks over a socket (issue #43)", group: &commandGroup{
			subs: []command{
				{"serve", "--spec SPEC.json --listen unix:PATH|tcp:HOST:PORT [--world N] [--positions POSITIONS.json] [--origin http|dir:DIR]", "make a stream for the ranks of an attempt", loaderServe},
				{"identify", "[--chunk-bytes N] [--name NAME] PATH|URL...", "print the identity of files (size, sha256, chunk hashes), as a stream's spec lists them", loaderIdentify},
			},
		}},
		{name: "controller", summary: "run this host's device controller (--config CONTROLLER.toml)", run: controllerCommand,
			args: "[reset] --config CONTROLLER.toml", help: "keep this host's controlled devices at their desired settings (elevated / root); reset returns the devices it last controlled to their defaults (run after it stops, as by systemd's ExecStopPost)"},
		{name: "audit", summary: "who changed what: the changes made through the API, by token, with an agent's reason", run: auditCommand,
			args: "[--since D|TIME] [--principal NAME] [--limit N] [--json]", help: "list the changes (every call but a read) made with admin or read tokens, newest first: when, by which token (an AI agent's with the person it acts for and its reason), what and with what outcome"},
		{name: "token", summary: "create, list or revoke API tokens (direct database access)", group: &commandGroup{
			subs: []command{
				{"create", "(--config DAEMON.toml | --database-url URL) --name NAME --role admin|read|node [--node NODE_ID] [--for PERSON] [--scope SCOPE]... [--save | --out FILE] [--force]", "create a token (--for: an AI agent's, acting for PERSON; each change it makes needs a reason. --scope: what it may do)", bind(tokenAction, "create")},
				{"scope", "(--config DAEMON.toml | --database-url URL) ID_OR_NAME (--scope SCOPE... | --default)", "set what an admin or read token may do: cluster, projects:<project>, services:<project> (or *)", bind(tokenAction, "scope")},
				{"list", "(--config DAEMON.toml | --database-url URL)", "list active tokens", bind(tokenAction, "list")},
				{"revoke", "(--config DAEMON.toml | --database-url URL) ID_OR_NAME", "revoke a token", bind(tokenAction, "revoke")},
			},
			aliases: map[string]string{"new": "create", "add": "create", "ls": "list", "rm": "revoke", "delete": "revoke"},
		}},
		{name: "tls", summary: "create the CA and the server certificate", group: &commandGroup{
			subs: []command{
				{"init", "--dir DIR --host HOST [--host HOST ...]", "create a CA and a server certificate", bind(tlsAction, "init")},
				{"issue", "--dir DIR --host HOST [--host HOST ...]", "re-issue the server certificate from the existing CA", bind(tlsAction, "issue")},
			},
		}},
		{name: "db", summary: "database maintenance (compact)", group: &commandGroup{
			subs: []command{
				{"compact", "(--config DAEMON.toml | --database-url URL)", "prune resource observations and device samples and vacuum their tables", dbCompact},
			},
			aliases: map[string]string{"vacuum": "compact"},
		}},
		{name: "bench", summary: "measure hardware: run a fixed workload as JSON lines, or serve the network peer", group: &commandGroup{
			subs: []command{
				{"run", "WORKLOAD [--seconds S] [--interval S] [workload flags]", "run a workload, streaming start, interval and end records", benchRun},
				{"serve", "--listen HOST:PORT [--idle-timeout D] [--max-conn-duration D]", "the peer of the network workloads", benchServe},
			},
			aliases: map[string]string{"start": "run", "exec": "run", "server": "serve", "listen": "serve", "peer": "serve"},
		}},
		{name: "help", summary: "help for a command: kairo help task logs", run: helpCommand},
	}
	for _, c := range topCommands {
		if g := c.group; g != nil {
			g.name = c.name
			c.run = func(args []string) error { return dispatch(g, args) }
		}
	}
}

func findCommand(name string) *topCommand {
	for _, c := range topCommands {
		if c.name == name {
			return c
		}
	}
	return nil
}

func findLeaf(name string) *topCommand {
	if c := findCommand(name); c != nil && c.group == nil && c.help != "" {
		return c
	}
	return nil
}

func findGroup(name string) *commandGroup {
	if c := findCommand(name); c != nil {
		return c.group
	}
	return nil
}

func (g *commandGroup) find(name string) *command {
	for i := range g.subs {
		if g.subs[i].name == name {
			return &g.subs[i]
		}
	}
	return nil
}

func topUsage() string {
	var b strings.Builder
	b.WriteString("usage: kairo <command> [args]    (kairo help <command>, kairo <command> <sub> --help)\n\ncommands:\n")
	for _, c := range topCommands {
		fmt.Fprintf(&b, "  %-10s %s\n", c.name, c.summary)
	}
	b.WriteString("\n" + remoteNote + "\n")
	return b.String()
}

func (g *commandGroup) usage() string {
	var b strings.Builder
	names := make([]string, len(g.subs))
	for i, s := range g.subs {
		names[i] = s.name
	}
	fmt.Fprintf(&b, "usage: kairo %s <%s> ...    (kairo %s <command> --help for flags)\n", g.name, strings.Join(names, "|"), g.name)
	if g.note != "" {
		b.WriteString(g.note + "\n")
	}
	b.WriteString("\n")
	for _, s := range g.subs {
		fmt.Fprintf(&b, "  %s\n      %s\n", strings.TrimSpace(s.name+" "+s.args), s.summary)
	}
	return b.String()
}

func unknownCommand(g *commandGroup, name string) error {
	var known []string
	var aliases map[string]string
	text := topUsage()
	where := "command"
	if g != nil {
		for _, s := range g.subs {
			known = append(known, s.name)
		}
		aliases, text, where = g.aliases, g.usage(), g.name+" command"
	} else {
		for _, c := range topCommands {
			known = append(known, c.name)
		}
		aliases = topAliases
	}
	msg := fmt.Sprintf("kairo: unknown %s %q", where, name)
	if suggestion := suggest(name, known, aliases); suggestion != "" {
		prefix := "kairo "
		if g != nil {
			prefix += g.name + " "
		}
		msg += fmt.Sprintf("; did you mean `%s%s`?", prefix, suggestion)
	}
	return &cliError{code: exitUsage, msg: msg + "\n" + text, raw: true}
}

func missingCommand(g *commandGroup) error {
	return &cliError{code: exitUsage, msg: g.usage(), raw: true}
}

func suggest(name string, known []string, aliases map[string]string) string {
	lower := strings.ToLower(name)
	if s, ok := aliases[lower]; ok {
		return s
	}
	best, bestDistance := "", 3
	for _, k := range known {
		if strings.HasPrefix(k, lower) && len(lower) >= 2 {
			return k
		}
		if d := editDistance(lower, k); d < bestDistance && d < len(k) {
			best, bestDistance = k, d
		}
	}
	return best
}

func editDistance(a, b string) int {
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(b)]
}

func dispatch(g *commandGroup, args []string) error {
	if len(args) == 0 {
		return missingCommand(g)
	}
	if isHelpArg(args[0]) {
		if len(args) > 1 {
			if c := g.find(args[1]); c != nil {
				return c.run([]string{"--help"})
			}
		}
		fmt.Fprint(os.Stdout, g.usage())
		return errHelpShown
	}
	c := g.find(args[0])
	if c == nil {
		return unknownCommand(g, args[0])
	}
	return c.run(args[1:])
}

func helpCommand(args []string) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stdout, topUsage())
		return errHelpShown
	}
	if findLeaf(args[0]) != nil {
		return run([]string{args[0], "--help"})
	}
	if findGroup(args[0]) == nil {
		return unknownCommand(nil, args[0])
	}
	return run(append([]string{args[0], "help"}, args[1:]...))
}

func newFlags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}
	return fs
}

func commandSynopsis(name string) (string, string) {
	if leaf := findLeaf(name); leaf != nil {
		return "kairo " + name + " " + leaf.args, leaf.help
	}
	group, sub, _ := strings.Cut(name, " ")
	if g := findGroup(group); g != nil {
		if c := g.find(sub); c != nil {
			return strings.TrimSpace("kairo " + name + " " + c.args), c.summary
		}
	}
	return "kairo " + name, ""
}

func printFlagHelp(fs *flag.FlagSet) {
	synopsis, summary := commandSynopsis(fs.Name())
	w := os.Stdout
	fmt.Fprintf(w, "usage: %s\n", synopsis)
	if summary != "" {
		fmt.Fprintf(w, "%s\n", summary)
	}
	if note := commandNotes[fs.Name()]; note != "" {
		fmt.Fprintf(w, "\n%s\n", note)
	}
	hasFlags := false
	fs.VisitAll(func(*flag.Flag) { hasFlags = true })
	if hasFlags {
		fmt.Fprintln(w, "\nflags:")
		fs.SetOutput(w)
		fs.PrintDefaults()
		fs.SetOutput(io.Discard)
	}
}

var commandNotes = map[string]string{
	"task wait": "Prints \"HH:MM:SS TASK STATE\" on first sight and \"HH:MM:SS TASK OLD -> NEW [note]\" on every change.\n" +
		"Exit codes: 0 all reached the target (and, for terminal, succeeded); 1 all ended but some did not\n" +
		"succeed; 2 timeout; 3 usage error or task/project not found. API outages print DOWN/UP and are retried.",
	"project watch": "Prints state changes, progress (at most once a minute per task) and a summary every 10 minutes.\n" +
		"With --exit-when-idle: exit 0 once nothing is pending or running, 1 if a task seen ending did not succeed.",
	"task logs": "Default: the last 50 lines of stdout and stderr of the latest execution's attempt.\n" +
		"--attempt all prints every attempt; for a gang, --rank selects the rank (default 0).",
	"task list":     "Columns: NAME QUEUE STATE EXEC (latest execution) STARTED ELAPSED NOTE.",
	"project apply": "A declared task is immutable: to change one give it a new name; `kairo task rerun` runs it again.",
	"machine apply": "FILE is the whole declaration: [[nodes]] with id and gpus (UUIDs as nvidia-smi -L prints them),\n" +
		"and optionally [[hosts]] with id, nodes, controller, max_slowdown and [[hosts.devices]] overrides.\n" +
		"A GPU left out is no longer scheduled. A moved GPU is taken over when its new node reports it;\n" +
		"a GPU held by a live lease cannot be moved or dropped. Settings of devices no longer controllable are cleared.",
	"hardware set": "Settable: a GPU's --graphics-clock-max, --memory-clock and --power-limit; a CPU's --cpu-max-freq\n" +
		"(Windows, Linux cpufreq) or --cpu-max-perf (Linux intel_pstate). A setting left out stays at the default.\n" +
		"Values are checked against what the host's controller reported the device supports.",
	"hardware reset": "Clears the manual setting: the device follows a bench or policy setting if one exists, else its defaults.",
	"hardware bench": "Kinds: GPU gemm, copy, gemv-b1, gemv-b8 (swept), pcie-h2d, pcie-d2h, pcie-h2d-latency, pcie-d2h-latency;\n" +
		"CPU cpu-compute, cpu-single, cpu-stream (swept); disk:FS disk-seq-read, disk-seq-write, disk-rand-read,\n" +
		"disk-rand-read-qd1, disk-rand-write, disk-fsync, disk-sustained; net:NODE net-latency, net-bandwidth-send,\n" +
		"net-bandwidth-recv. A prefix names a group (--kinds pcie,gemv). The bench waits for all other finite work\n" +
		"for the device alone (GPU: the GPU; CPU: the node's whole CPU; disk: the filesystem; net: no task, measured between the nodes' agents).",
	"hardware profile": "A point marked * is the one chosen for the device's max_slowdown: the valid point within it using the\n" +
		"least energy per unit of work. Drift compares a kind with the device's previous bench, never with a specification.",
}

func parseFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	positional, err := parseInterleaved(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printFlagHelp(fs)
		return nil, errHelpShown
	}
	if err != nil {
		synopsis, _ := commandSynopsis(fs.Name())
		return nil, usageError("%v\nusage: %s    (kairo %s --help)", err, synopsis, fs.Name())
	}
	return positional, nil
}
