import json
import math
import re
import statistics
from collections import defaultdict

from kdata import ts

GIB = 1 << 30
MIB = 1 << 20
SECONDS_UNKNOWN = 3600.0
OVERRUN_FLOOR = 60.0
HISTORY_DEPTH = 5
CPU_HISTORY_MIN = 3
CPU_HEADROOM = 250
SERVICE_QUEUES = {"serve", "router"}

RUNNERS = {"uv", "uv.exe", "run", "--no-sync", "python", "python.exe", "python3", "-m", "pwsh.exe", "pwsh",
           "-noprofile", "-command", "-c", "cmd", "/c", "bash", "sh", "wsl.exe", "--exec", "env"}
HEX = re.compile(r"\b[0-9a-f]{7,40}\b")
DIGITS = re.compile(r"\d+")
MASKED_SUFFIX = re.compile(r"-#$")
KNOWN_EXT = re.compile(r"\.(exe|py|toml|json|ps1|sh)$")
SPLIT = re.compile(r"[\s;&|]+")


def command_base(word):
    word = word.replace("\\", "/").rstrip("/")
    if "/" in word:
        word = word[word.rfind("/") + 1:]
    word = KNOWN_EXT.sub("", word.lower())
    word = HEX.sub("#", word)
    return MASKED_SUFFIX.sub("", word)


def mask_numbers(text):
    return DIGITS.sub("#", HEX.sub("#", (text or "").lower()))


def estimate_keys(project, queue, task, argv):
    for a in argv:
        if a.lower() == "-command" and argv:
            argv = [w.strip("'\"") for w in SPLIT.split(argv[-1]) if w and not w.startswith("$")]
            break
    words = [a for a in argv if not (a.lower() in RUNNERS or a.lower().endswith("uv") or a.lower().endswith("uv.exe")
                                     or a.lower().endswith("pwsh.exe"))]
    program, sub, config = "", "", ""
    if words:
        program = command_base(words[0])
    i = 1
    while i < len(words):
        w = words[i]
        if w.startswith("-"):
            if w in ("--config", "-c") and i + 1 < len(words):
                config = mask_numbers(command_base(words[i + 1]))
            i += 1
            continue
        if not sub:
            sub = command_base(w)
        if not config and (w.endswith(".toml") or w.endswith(".json") or w.endswith(".yaml")):
            config = mask_numbers(command_base(w))
        i += 1
    j = "\x00".join
    return [j(["4", project, queue, program, sub, config]), j(["3", project, queue, program, sub]),
            j(["2", project, queue, mask_numbers(task)]), j(["1", project, queue]), j(["0", project])]


def remaining(total, done):
    left = total - done
    return left if left > 0 else max(done, OVERRUN_FLOOR)


class Host:
    def __init__(self, name, cpu, ram, gpus, gpu_mem, gpu_model, start):
        self.name, self.cpu, self.ram, self.gpus = name, cpu, ram, gpus
        self.gpu_mem, self.gpu_model, self.start = gpu_mem, gpu_model, start


class Part:
    __slots__ = ("gpu", "gpu_mem", "cpu", "ram", "hosts", "hosts_relaxed", "actual")

    def __init__(self, gpu, gpu_mem, cpu, ram, hosts, hosts_relaxed, actual=None):
        self.gpu, self.gpu_mem, self.cpu, self.ram = gpu, gpu_mem, cpu, ram
        self.hosts, self.hosts_relaxed, self.actual = hosts, hosts_relaxed, actual


class Job:
    def __init__(self):
        self.preds, self.succs, self.parts, self.blocked = [], [], [], []
        self.est_total = None
        self.done_before = 0.0


def gpu_membership(leases, host_of, trace_start):
    by_device = defaultdict(list)
    for r in leases:
        by_device[r["device"]].append((ts(r["first"]), ts(r["last"]), host_of(r["node"])))
    out = []
    for device, rows in by_device.items():
        per_host = {}
        for first, last, host in rows:
            a = per_host.get(host)
            per_host[host] = (min(first, a[0]), max(last, a[1])) if a else (first, last)
        segs = sorted((v[0], v[1], h) for h, v in per_host.items())
        starts = []
        for k, (first, last, host) in enumerate(segs):
            if k == 0:
                starts.append(trace_start if first - trace_start < 2 * 86400 else first)
            else:
                starts.append((segs[k - 1][1] + first) / 2)
        for k, (first, last, host) in enumerate(segs):
            out.append({"device": device, "host": host, "start": starts[k],
                        "end": starts[k + 1] if k + 1 < len(segs) else math.inf})
    return out


def gpu_label(power_default):
    if power_default is None:
        return "GPU"
    return "RTX 3080" if power_default >= 250 else "RTX 3060"


def host_of_node(nodes):
    def f(node):
        if node == "windows-host-1":
            return "windows-pc"
        attrs = nodes.get(node) or {}
        return attrs.get("site") or node
    return f


def merge(intervals):
    out = []
    for s, e in sorted(intervals):
        if out and s <= out[-1][1]:
            out[-1][1] = max(out[-1][1], e)
        else:
            out.append([s, e])
    return out


def overlap(intervals, a, b):
    total = 0.0
    for s, e in intervals:
        lo, hi = max(s, a), min(e, b)
        if hi > lo:
            total += hi - lo
    return total


def selector_matches(sel, executor, relaxed):
    node = sel.get("node")
    labels = dict(sel.get("labels") or {})
    container = bool(sel.get("container"))
    kind = executor["kind"]
    attrs = executor["attrs"]
    is_container = kind in ("incus", "wslc", "pct")
    if container != is_container:
        return False
    if relaxed and container:
        node = None
        labels.pop("site", None)
    if node and executor["node"] != node:
        return False
    for k, v in labels.items():
        if str(attrs.get(k)) != str(v):
            return False
    return True


def build(raw, gpu_speed=None):
    now = ts(raw["now"])
    nodes = {n["id"]: json.loads(n["attrs"] or "null") or {} for n in raw["nodes"]}
    host_of = host_of_node(nodes)
    executors = []
    for x in raw["executors"]:
        executors.append({"id": x["id"], "node": x["node"], "kind": x["kind"], "attrs": json.loads(x["attrs"] or "{}"),
                          "host": host_of(x["node"]), "created": ts(x["created_at"])})
    host_start = {}
    for x in executors:
        host_start[x["host"]] = min(host_start.get(x["host"], math.inf), x["created"])

    live_nodes = {n["id"] for n in raw["nodes"] if n["enabled"] and any(x["node"] == n["id"] for x in executors)}
    node_win = {}
    for x in raw["executors"]:
        a, b = ts(x["created_at"]), (math.inf if x["enabled"] else ts(x["last_seen_at"]) or ts(x["created_at"]))
        w = node_win.get(x["node"])
        node_win[x["node"]] = (min(a, w[0]), max(b, w[1])) if w else (a, b)
    node_cap = defaultdict(lambda: {"cpu": 0, "ram": 0})
    cap = defaultdict(lambda: {"gpus": []})
    for c in raw["capacity"]:
        if c["total"] is None or c["node"] not in node_win:
            continue
        if c["kind"] == "gpu":
            if c["node"] in live_nodes:
                cap[host_of(c["node"])]["gpus"].append((c["identity"], c["total"]))
        else:
            node_cap[c["node"]][c["kind"]] = max(node_cap[c["node"]][c["kind"]], c["total"])
    host_nodes = defaultdict(list)
    for n in node_win:
        host_nodes[host_of(n)].append(n)
    gpu_props = {p["device"]: p["power"] for p in raw.get("device_props", [])}
    gpu_mem = {}
    for c in raw["capacity"]:
        if c["kind"] == "gpu" and c["total"]:
            gpu_mem[c["identity"]] = max(gpu_mem.get(c["identity"], 0), c["total"])
    device_model = {d: gpu_label(gpu_props.get(d)) for d in gpu_mem}
    trace_start = min(host_start.values()) if host_start else 0.0
    membership = gpu_membership(raw.get("gpu_leases", []), host_of, trace_start)
    hosts = {}
    for name, ns in host_nodes.items():
        cuts = sorted({t for n in ns for t in node_win[n] if math.isfinite(t)})
        steps = []
        for i, t0 in enumerate(cuts):
            t1 = cuts[i + 1] if i + 1 < len(cuts) else math.inf
            mid = t0 + 1.0
            cpu = sum(node_cap[n]["cpu"] for n in ns if node_win[n][0] <= mid < node_win[n][1])
            ram = sum(node_cap[n]["ram"] for n in ns if node_win[n][0] <= mid < node_win[n][1])
            steps.append((t0, t1, cpu, ram))
        cpu_max = max((s[2] for s in steps), default=0)
        ram_max = max((s[3] for s in steps), default=0)
        segs = [(m["start"], m["end"], m["device"]) for m in membership if m["host"] == name]
        gcuts = sorted({t for (x, y, _) in segs for t in (x, y) if math.isfinite(t)})
        gsteps = []
        for i, t0 in enumerate(gcuts):
            t1 = gcuts[i + 1] if i + 1 < len(gcuts) else math.inf
            mid = t0 + 1.0
            devs = sorted(d for (x, y, d) in segs if x <= mid < y)
            models = sorted({device_model.get(d, "GPU") for d in devs})
            gsteps.append((t0, t1, len(devs), "+".join(models) if models else None, min((gpu_mem.get(d, 0) for d in devs), default=0)))
        gmax = max((g[2] for g in gsteps), default=0)
        mem_max = max((g[4] for g in gsteps), default=0)
        cur = [g for g in gsteps if math.isinf(g[1])]
        model = cur[0][3] if cur else None
        h = Host(name, cpu_max, ram_max, gmax, mem_max, model, host_start.get(name, 0.0))
        h.steps = steps
        h.gsteps = gsteps
        cur = [st for st in steps if math.isinf(st[1])]
        h.cpu_now, h.ram_now = (cur[0][2], cur[0][3]) if cur else (0, 0)
        hosts[name] = h
    gpu_devices = {}
    for mm in membership:
        if math.isinf(mm["end"]):
            gpu_devices[mm["device"]] = mm["host"]
    for c in raw["capacity"]:
        if c["kind"] == "gpu" and c["identity"] not in gpu_devices:
            gpu_devices[c["identity"]] = host_of(c["node"])

    gates = defaultdict(list)
    open_at = {}
    for g in raw["gates"]:
        t = ts(g["at"])
        if g["kind"] == "admission_gate_closed":
            open_at.setdefault(g["scope"], t)
        elif g["scope"] in open_at:
            gates[g["scope"]].append((open_at.pop(g["scope"]), t))
    for scope, t in open_at.items():
        gates[scope].append((t, math.inf))

    tasks = {t["id"]: t for t in raw["tasks"]}
    execs = raw["executions"]
    by_task = defaultdict(list)
    for e in execs:
        if e["tscope"]:
            by_task[e["tscope"]].append(e)
    for v in by_task.values():
        v.sort(key=lambda e: (e["ordinal"] or 0, e["submitted_at"]))

    def attempts(e):
        return [a for a in (e["att"] or []) if a["s"]]

    def work_of(e):
        total = 0.0
        for a in attempts(e):
            end = ts(a["x"]) if a["x"] else now
            total += max(0.0, end - ts(a["s"]))
        return total

    def actual_host(e):
        best, longest = None, -1.0
        for a in attempts(e):
            end = ts(a["x"]) if a["x"] else now
            d = end - ts(a["s"])
            if d > longest:
                best, longest = host_of(a["node"]), d
        return best

    gangs = defaultdict(list)
    for e in execs:
        if e["gang_id"]:
            gangs[e["gang_id"]].append(e)

    def demand(e):
        gpu, gpu_mem, cpu, ram = 0, 0, 0, 0
        for r in e["req"] or []:
            if r["kind"] == "gpu":
                gpu += int(r["q"])
                c = json.loads(r["c"] or "{}") if isinstance(r["c"], str) else (r["c"] or {})
                gpu_mem = max(gpu_mem, int(c.get("min_total_memory_bytes") or 0))
            elif r["kind"] == "cpu":
                cpu += int(r["q"])
            elif r["kind"] == "ram":
                ram += int(r["q"])
        att = attempts(e)
        cpu_used = max((max(a["cpu"] or 0, a.get("cpupk") or 0) for a in att), default=0)
        ram_used = max((max(a["ram"] or 0, a.get("rampk") or 0) for a in att), default=0)
        cpu_eff = min(cpu, int(cpu_used * 1.25 + 250)) if cpu_used else cpu
        ram_eff = ram if gpu or not ram_used else min(ram, int(ram_used * 1.5 + 512 * MIB))
        return gpu, gpu_mem, cpu, ram, cpu_eff, ram_eff, cpu_used, ram_used

    def eligible(e, host, relaxed):
        sel = json.loads(e["selector"] or "{}") if isinstance(e["selector"], str) else (e["selector"] or {})
        hs = {x["host"] for x in executors if selector_matches(sel, x, relaxed)}
        if host:
            hs.add(host)
        return sorted(h for h in hs if h in hosts)

    jobs, by_id = [], {}
    for e in execs:
        att = attempts(e)
        if not att:
            continue
        if e["gang_id"] and (e["rank"] or 0) > 0:
            continue
        j = Job()
        j.id, j.project, j.queue, j.task = e["id"], e["project"], e["queue"] or "", e["task"] or ""
        j.tscope = e["tscope"]
        j.declared_persistent, j.bench = bool(e["persistent"]), bool(e["bench"])
        j.service = (e["queue"] or "") in SERVICE_QUEUES
        j.persistent = j.declared_persistent or j.service
        j.checkpointable = bool(e["checkpointable"] and e["preemptible"])
        j.submitted = ts(e["submitted_at"])
        j.not_before = ts(e["not_before"]) if e["not_before"] else None
        j.start = ts(att[0]["s"])
        ends = [ts(a["x"]) for a in att if a["x"]]
        j.finished = all(a["x"] for a in att) and e["state"] == "terminal"
        j.end = max(ends) if j.finished else None
        j.work = work_of(e)
        j.host = actual_host(e)
        j.cause = e["terminal_cause"] or ""
        last = att[-1]
        j.exit_code = last["code"]
        j.exit_signal = last["sig"]
        j.success = j.finished and j.cause == "process_exit" and last["code"] == 0 and not last["sig"]
        j.reason = e["reason"] or ("direct" if not e["tscope"] else "initial")
        j.ordinal = e["ordinal"] or 1
        j.argv = json.loads(e["argv"] or "[]") if isinstance(e["argv"], str) else (e["argv"] or [])
        j.keys = estimate_keys(e["pscope"], e["qscope"] or "", e["task"] or "", j.argv)
        j.gpus = e["gpus"] or []
        j.gpu_model = device_model.get(j.gpus[0]) if j.gpus else None
        j.gpu_host = j.host if j.gpus else None
        j.joules = sum(a["j"] or 0 for a in att)
        j.covered = sum(a["cov"] or 0 for a in att)
        j.partial = any(a["partial"] for a in att if a["j"] is not None)
        j.policy_saved = sum(a["psaved"] or 0 for a in att)
        j.attempts = len(att)
        members = sorted(gangs[e["gang_id"]], key=lambda m: m["rank"] or 0) if e["gang_id"] else [e]
        for m in members:
            gpu, gpu_mem, cpu, ram, cpu_eff, ram_eff, cpu_used, ram_used = demand(m)
            mh = actual_host(m) or j.host
            j.parts.append(Part(gpu, gpu_mem, cpu_eff, ram_eff, eligible(m, mh, False), eligible(m, mh, True), mh))
            if m is e:
                j.cpu_res, j.ram_res, j.cpu_used, j.ram_used = cpu, ram, cpu_used, ram_used
                taken = sum(a.get("cput") or 0 for a in attempts(m))
                covered = sum(a.get("cpuc") or 0 for a in attempts(m))
                j.cpu_mean = taken * 1000 / covered if covered else None
                j.ram_peak_known = any(a.get("rampk") is not None for a in attempts(m))
        j.gpu = sum(p.gpu for p in j.parts)
        scopes = [e["pscope"], e["qscope"], e["tscope"]]
        j.blocked = merge([(max(a, j.submitted), min(b, j.start)) for s in scopes if s for (a, b) in gates.get(s, [])
                           if a < j.start and b > j.submitted])
        jobs.append(j)
        by_id[j.id] = j

    exec_job = {}
    for e in execs:
        if e["id"] in by_id:
            exec_job[e["id"]] = by_id[e["id"]]
    for tid, seq in by_task.items():
        done = 0.0
        prev = None
        for e in seq:
            j = exec_job.get(e["id"])
            if j is None:
                continue
            j.done_before = done
            done += j.work
            if j.reason in ("continuation", "quarantine_restart", "persistent_restart") and prev is not None:
                j.preds = [prev]
            elif j.reason == "initial":
                t = tasks.get(tid)
                for dep in (t or {}).get("deps", []):
                    cands = [exec_job[x["id"]] for x in by_task.get(dep, []) if x["id"] in exec_job]
                    cands = [c for c in cands if c.end is not None and c.end <= j.submitted + 120]
                    if cands:
                        j.preds.append(max(cands, key=lambda c: c.end))
            prev = j
    for j in jobs:
        floor = j.submitted
        if j.preds:
            pe = max(p.end for p in j.preds)
            j.gap = max(0.0, j.submitted - pe)
            t = tasks.get(j.tscope) if j.tscope else None
            floor = ts(t["created_at"]) if (t and j.reason == "initial") else 0.0
        else:
            j.gap = 0.0
        if j.not_before:
            floor = max(floor, j.not_before)
        j.floor = floor
        for p in j.preds:
            p.succs.append(j)

    history = defaultdict(list)
    runs = defaultdict(lambda: {"seconds": 0.0, "end": 0.0, "last": None, "cpu": 0})
    for j in jobs:
        unit = j.tscope or j.id
        r = runs[unit]
        r["seconds"] += j.work
        r["cpu"] = max(r["cpu"], j.cpu_used or 0)
        if j.end and j.end >= r["end"]:
            r["end"], r["last"] = j.end, j
    ordered = sorted((r for r in runs.values() if r["last"] is not None and r["last"].success and r["seconds"] > 0),
                     key=lambda r: r["end"])
    events = []
    for r in ordered:
        events.append((r["end"], 1, r))
    for j in jobs:
        events.append((j.submitted, 0, j))
    events.sort(key=lambda x: (x[0], x[1]))
    est_hits = defaultdict(int)
    cpu_history = defaultdict(list)
    for t, kind, item in events:
        if kind == 1:
            for k in item["last"].keys:
                h = history[k]
                h.append(item["seconds"])
                if len(h) > HISTORY_DEPTH:
                    del h[0]
                if item["cpu"] > 0:
                    c = cpu_history[k]
                    c.append(item["cpu"])
                    if len(c) > HISTORY_DEPTH:
                        del c[0]
        else:
            item.cpu_hist = None
            for k in item.keys[:3]:
                if len(cpu_history.get(k, [])) >= CPU_HISTORY_MIN:
                    most = max(cpu_history[k])
                    item.cpu_hist = most + most // 4 + CPU_HEADROOM
                    break
            item.est_total, item.est_level = None, None
            for k in item.keys:
                if history.get(k):
                    item.est_total = statistics.median(history[k])
                    item.est_level = int(k[0])
                    break
            est_hits[item.est_level] += 1
    for j in jobs:
        unit_seconds = runs[j.tscope or j.id]["seconds"]
        j.run_total = unit_seconds
        j.est_rem = remaining(j.est_total, j.done_before) if j.est_total is not None else None

    if gpu_speed is None:
        gpu_speed = infer_gpu_speed(jobs, device_model)
    span = {"start": min(j.submitted for j in jobs), "end": now}
    return {"jobs": jobs, "hosts": hosts, "gpu_speed": gpu_speed, "span": span, "now": now,
            "est_hits": dict(est_hits), "host_of": host_of, "gpu_devices": gpu_devices,
            "device_model": device_model, "membership": membership}


def infer_gpu_speed(jobs, device_model):
    by = defaultdict(lambda: defaultdict(list))
    for j in jobs:
        if j.persistent or j.gpu != 1 or not j.success or j.attempts != 1 or j.work < 120 or not j.gpu_model:
            continue
        by[(j.project, j.queue, mask_numbers(j.task))][j.gpu_model].append(j.work)
    names = sorted(set(device_model.values()))
    speed = {n: 1.0 for n in names}
    if len(names) < 2:
        return speed
    counts = defaultdict(int)
    for j in jobs:
        if j.gpu_model:
            counts[j.gpu_model] += 1
    ref = max(names, key=lambda n: counts[n])
    for n in names:
        if n == ref:
            continue
        pairs = []
        for v in by.values():
            if v.get(ref) and v.get(n):
                r = statistics.median(v[ref]) / statistics.median(v[n])
                if 0.33 <= r <= 3.0:
                    pairs.append((r, min(len(v[ref]), len(v[n]))))
        if pairs:
            wsum = sum(w for _, w in pairs)
            speed[n] = math.exp(sum(math.log(r) * w for r, w in pairs) / wsum)
    return speed


ACCOUNTING = ("reserved", "current", "history", "used", "ram-free", "cpu-free", "gpu-only")


def apply_accounting(m, mode):
    if mode == "current":
        return m
    for j in m["jobs"]:
        if j.persistent:
            continue
        for i, p in enumerate(j.parts):
            cres = j.cpu_res if i == 0 else p.cpu
            rres = j.ram_res if i == 0 else p.ram
            if mode == "reserved":
                p.cpu, p.ram = cres, rres
            elif mode == "history":
                if i == 0 and not j.cpu_used and j.cpu_hist:
                    p.cpu = min(cres, j.cpu_hist)
            elif mode == "used":
                p.cpu = min(cres, j.cpu_used) if j.cpu_used else cres
                p.ram = min(rres, j.ram_used) if j.ram_used else rres
            elif mode == "cpu-free":
                p.cpu = 0
            elif mode == "ram-free":
                p.ram = 0
            elif mode == "gpu-only":
                p.cpu, p.ram = 0, 0
    return m
