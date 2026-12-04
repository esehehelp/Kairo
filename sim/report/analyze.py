import math
import statistics
from collections import defaultdict
from datetime import datetime, timezone, timedelta

import engine
from model import overlap

JST = timezone(timedelta(hours=9))
DAY = 86400.0
WEEK = 7 * DAY


def pct(values, q):
    if not values:
        return None
    v = sorted(values)
    i = min(len(v) - 1, max(0, int(round(q * (len(v) - 1)))))
    return v[i]


def day_key(t):
    return datetime.fromtimestamp(t, JST).strftime("%Y-%m-%d")


def week_start(t, origin):
    return origin + math.floor((t - origin) / WEEK) * WEEK


def power_model(m, raw):
    act = defaultdict(lambda: [0.0, 0.0])
    for j in m["jobs"]:
        if j.gpu_model and j.covered > 60:
            a = act[j.gpu_model]
            a[0] += j.joules
            a[1] += j.covered
    active = {k: v[0] / v[1] for k, v in act.items() if v[1] > 0}
    idle_dev = defaultdict(list)
    for p in raw["device_power"]:
        model = m["device_model"].get(p["device"])
        if p["pstate"] == "P8" and model:
            idle_dev[model].append(p["median_w"])
    idle = {k: statistics.mean(v) for k, v in idle_dev.items()}
    limit = {}
    for p in raw.get("device_props", []):
        model = m["device_model"].get(p["device"])
        if model:
            limit[model] = p["power"]
    return {"active": active, "idle": idle, "limit": limit}


def gpu_avail(hosts, span):
    out = {}
    for h, host in hosts.items():
        total = watts = 0.0
        for (a, b, n, model, _) in getattr(host, "gsteps", []):
            lo, hi = max(a, span["start"]), min(b, span["end"])
            if hi > lo and n:
                total += n * (hi - lo)
        if total:
            out[h] = total
    return out


def idle_watts(hosts, span, power):
    out = {}
    for h, host in hosts.items():
        total = watts = 0.0
        for (a, b, n, model, _) in getattr(host, "gsteps", []):
            lo, hi = max(a, span["start"]), min(b, span["end"])
            if hi > lo and n:
                total += n * (hi - lo)
                watts += n * (hi - lo) * power["idle"].get(model, 0.0)
        if total:
            out[h] = watts / total
    return out


def lower_bound(sim):
    out = {}
    for s in sim.topo():
        j = s.j
        ends = [p.lb_end for p in s.preds] + s.outside
        if ends:
            rel = max(j.floor, max(ends) + j.gap)
        elif j.preds:
            rel = max(j.floor, j.submitted)
        else:
            rel = j.floor
        start = rel
        for a, b in j.blocked:
            if a <= start < b:
                start = b
        dmin = min(sim.dur_at(s, h, start) for h in s.options)
        s.lb_end = start + dmin
        out[j.id] = (rel, dmin)
    return out


def scenario_metrics(sim, anchors, finished_ids, hosts, power, span):
    delays, waits, slow, works = [], [], [], []
    busy = defaultdict(float)
    energy_active = 0.0
    week = defaultdict(lambda: [0.0, 0, 0.0])
    origin = span["start"]
    completions = []
    for s in sim.jobs:
        j = s.j
        if j.id not in finished_ids or s.end is None:
            continue
        a, dmin = anchors[j.id]
        gate_a = overlap(j.blocked, a, s.start)
        gate_r = overlap(j.blocked, s.release, s.start)
        d = s.end - a - gate_a
        w = max(0.0, s.start - s.release - gate_r)
        delays.append(d)
        waits.append(w)
        slow.append(d / max(dmin, 60.0))
        works.append(dmin)
        k = week_start(a, origin)
        week[k][0] += w
        week[k][1] += 1
        week[k][2] += d - dmin
        completions.append(s.end)
        for (h, g, c, r) in s.alloc:
            busy[h] += g * (s.end - s.start)
        energy_active += s.energy_used
    return summarize(delays, waits, slow, works, busy, energy_active, week, completions, hosts, power, span)


def actual_metrics(m, sim, anchors, finished_ids, hosts, power, span):
    delays, waits, slow, works = [], [], [], []
    busy = defaultdict(float)
    energy_active = 0.0
    week = defaultdict(lambda: [0.0, 0, 0.0])
    origin = span["start"]
    completions = []
    for s in sim.jobs:
        j = s.j
        if j.id not in finished_ids:
            continue
        a, dmin = anchors[j.id]
        gate_a = overlap(j.blocked, a, j.start)
        rel = max(j.submitted, j.not_before or 0.0)
        gate_r = overlap(j.blocked, rel, j.start)
        d = j.end - a - gate_a
        w = max(0.0, j.start - rel - gate_r)
        delays.append(d)
        waits.append(w)
        slow.append(d / max(dmin, 60.0))
        works.append(dmin)
        k = week_start(a, origin)
        week[k][0] += w
        week[k][1] += 1
        week[k][2] += d - dmin
        completions.append(j.end)
        if j.gpu and j.host:
            for part in j.parts:
                if part.gpu:
                    busy[part.actual or j.host] += part.gpu * j.work
            energy_active += sim.watts(s, j.gpu_model) * j.gpu * j.work
    return summarize(delays, waits, slow, works, busy, energy_active, week, completions, hosts, power, span)


def summarize(delays, waits, slow, works, busy, energy_active, week, completions, hosts, power, span):
    avail = gpu_avail(hosts, span)
    iw = idle_watts(hosts, span, power)
    idle_j = sum(iw.get(h, 0.0) * max(0.0, avail[h] - busy.get(h, 0.0)) for h in avail)
    n = len(delays)
    return {
        "n": n,
        "delay_sum_h": sum(delays) / 3600,
        "work_sum_h": sum(works) / 3600,
        "excess_sum_h": (sum(delays) - sum(works)) / 3600,
        "delay_mean_h": sum(delays) / n / 3600 if n else None,
        "wait_mean_min": sum(waits) / n / 60 if n else None,
        "wait_p50_min": pct(waits, 0.5) / 60 if n else None,
        "wait_p90_min": pct(waits, 0.9) / 60 if n else None,
        "wait_p99_min": pct(waits, 0.99) / 60 if n else None,
        "waited_share": sum(1 for w in waits if w > 60) / n if n else None,
        "slowdown_mean": statistics.mean(slow) if n else None,
        "gpu_busy_h": {h: busy.get(h, 0.0) / 3600 for h in avail},
        "gpu_util": {h: busy.get(h, 0.0) / avail[h] if avail[h] else None for h in avail},
        "energy_active_kwh": energy_active / 3.6e6,
        "energy_idle_kwh": idle_j / 3.6e6,
        "energy_kwh": (energy_active + idle_j) / 3.6e6,
        "weekly": {str(int(k)): {"wait_min": v[0] / v[1] / 60 if v[1] else None, "n": v[1], "excess_h": v[2] / 3600}
                   for k, v in sorted(week.items())},
        "wait_cdf": cdf(waits),
        "completions": sorted(completions),
    }


def cdf(values, points=60):
    if not values:
        return []
    v = sorted(values)
    out = []
    for i in range(points + 1):
        q = i / points
        out.append([q, v[min(len(v) - 1, int(q * (len(v) - 1)))] / 60])
    return out


def gpu_idle_while_waiting(intervals, waiting, hosts, span):
    out = {}
    for h, host in hosts.items():
        gs = getattr(host, "gsteps", [])
        if not gs:
            continue
        ev = []
        for (a, b, n, _, _) in gs:
            ev.append((a, 0, 0, n))
            if math.isfinite(b):
                ev.append((b, 0, 0, -n))
        for (a, b, g, hh) in intervals:
            if hh == h:
                ev.append((a, g, 0, 0))
                ev.append((b, -g, 0, 0))
        for (a, b, need, elig) in waiting:
            if h in elig and b > a:
                ev.append((a, 0, 1, 0))
                ev.append((b, 0, -1, 0))
        ev.sort()
        used = waiters = cap = 0
        last = span["start"]
        total = 0.0
        for t, dg, dw, dc in ev:
            lo, hi = max(last, span["start"]), min(t, span["end"])
            if hi > lo and waiters > 0 and used < cap:
                total += (hi - lo) * (cap - used)
            last = max(last, t)
            used += dg
            waiters += dw
            cap += dc
        out[h] = total / 3600
    return out


def waiting_gpu_jobs(items):
    out = []
    for (release, start, j, parts, blocked) in items:
        if not j.gpu:
            continue
        segs = [(release, start)]
        for a, b in blocked:
            nxt = []
            for s, e in segs:
                if b <= s or a >= e:
                    nxt.append((s, e))
                    continue
                if a > s:
                    nxt.append((s, a))
                if b < e:
                    nxt.append((b, e))
            segs = nxt
        elig = {h for p in parts if p[0] for h in p[3]}
        for s, e in segs:
            out.append((s, e, j.gpu, elig))
    return out


def estimator(m):
    rows = []
    levels = defaultdict(lambda: [0, 0, 0])
    for j in m["jobs"]:
        if j.persistent or not j.finished or j.work < 30:
            continue
        lvl = j.est_level if j.est_total is not None else -1
        levels[lvl][0] += 1
        if j.est_rem is None:
            continue
        ratio = j.work / max(j.est_rem, 1.0)
        rows.append((math.log2(max(ratio, 1e-3)), lvl, j.work))
        if 0.5 <= ratio <= 2.0:
            levels[lvl][1] += 1
        levels[lvl][2] += 1
    bins = defaultdict(int)
    for lr, lvl, w in rows:
        b = max(-6, min(6, math.floor(lr)))
        bins[b] += 1
    within2 = sum(1 for lr, _, _ in rows if -1 <= lr <= 1)
    under = sum(1 for lr, _, _ in rows if lr > 1)
    over = sum(1 for lr, _, _ in rows if lr < -1)
    long_rows = [r for r in rows if r[2] >= 3600]
    long_under = sum(1 for lr, _, _ in long_rows if lr > 1)
    return {
        "n": len(rows),
        "coverage": len(rows) / max(1, sum(v[0] for v in levels.values())),
        "within2": within2 / max(1, len(rows)),
        "under": under / max(1, len(rows)),
        "over": over / max(1, len(rows)),
        "long_n": len(long_rows),
        "long_under": long_under / max(1, len(long_rows)),
        "bins": sorted(bins.items()),
        "levels": {str(k): {"jobs": v[0], "within2": v[1], "with_est": v[2]} for k, v in sorted(levels.items())},
        "median_abs_log2": statistics.median(abs(r[0]) for r in rows) if rows else None,
    }


def outcome(j):
    if not j.finished:
        return "running"
    if j.cause == "process_exit":
        if j.exit_code == 0 and not j.exit_signal:
            return "succeeded"
        return "failed"
    if j.cause in ("force_stopped",):
        return "stopped"
    if j.cause == "executor_identity_lost":
        return "lost"
    if j.cause.startswith("launch_aborted"):
        return "aborted"
    if j.cause == "":
        return "suspended"
    return "other"


def completions(m, span):
    days = defaultdict(lambda: defaultdict(int))
    gpu_waste = defaultdict(float)
    job_waste = defaultdict(float)
    by_project = defaultdict(lambda: defaultdict(int))
    for j in m["jobs"]:
        if j.persistent or not j.finished:
            continue
        o = outcome(j)
        days[day_key(j.end)][o] += 1
        root = j.project.split("-")[0] if j.project else ""
        by_project[root][o] += 1
        if o != "succeeded":
            gpu_waste[o] += j.gpu * j.work / 3600
            job_waste[o] += j.work / 3600
    return {
        "days": {k: dict(v) for k, v in sorted(days.items())},
        "gpu_waste_h": dict(gpu_waste),
        "job_waste_h": dict(job_waste),
        "by_project": {k: dict(v) for k, v in by_project.items()},
    }


def efficiency(m, power):
    cpu_res = cpu_used = ram_res = ram_used = 0.0
    cpu_known = ram_known = 0.0
    queues = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0, 0])
    gpu_held = defaultdict(lambda: defaultdict(float))
    gpu_power = defaultdict(lambda: [0.0, 0.0])
    proj_power = defaultdict(lambda: [0.0, 0.0, 0.0])
    for j in m["jobs"]:
        w = j.work
        key = f"{j.project}/{j.queue}"
        kind = "persistent" if j.persistent else "finite"
        for part in j.parts:
            if part.gpu:
                gpu_held[part.actual or j.host][kind] += part.gpu * w / 3600
        if j.persistent:
            continue
        if j.cpu_used:
            cpu_res += j.cpu_res * w
            cpu_used += min(j.cpu_used, j.cpu_res or j.cpu_used) * w
            cpu_known += w
        if j.ram_used:
            ram_res += j.ram_res * w
            ram_used += min(j.ram_used, j.ram_res or j.ram_used) * w
            ram_known += w
            q = queues[key]
            q[0] += j.ram_res * w / 3600 / (1 << 30)
            q[1] += min(j.ram_used, j.ram_res or j.ram_used) * w / 3600 / (1 << 30)
            q[4] += 1
        if j.cpu_used:
            q = queues[key]
            q[2] += j.cpu_res / 1000 * w / 3600
            q[3] += min(j.cpu_used, j.cpu_res or j.cpu_used) / 1000 * w / 3600
        if j.gpu and j.covered > 60 and j.gpu_model:
            gp = gpu_power[j.gpu_model]
            gp[0] += j.joules
            gp[1] += j.covered
            pp = proj_power[j.project.split("-")[0]]
            pp[0] += j.joules
            pp[1] += j.covered
            pp[2] += j.covered * power["limit"].get(j.gpu_model, 0)
    top = sorted(((k, v) for k, v in queues.items() if v[0] > 0), key=lambda kv: -(kv[1][0] - kv[1][1]))[:12]
    fin = [j for j in m["jobs"] if not j.persistent and j.finished]
    coverage = {
        "jobs": len(fin),
        "cpu": sum(1 for j in fin if j.cpu_used),
        "cpu_mean": sum(1 for j in fin if j.cpu_mean is not None),
        "ram": sum(1 for j in fin if j.ram_used),
        "ram_peak": sum(1 for j in fin if j.ram_peak_known),
        "cpu_res_core_h": sum(j.cpu_res / 1000 * j.work / 3600 for j in fin),
        "cpu_res_core_h_measured": sum(j.cpu_res / 1000 * j.work / 3600 for j in fin if j.cpu_used),
    }
    return {
        "coverage": coverage,
        "cpu_use_ratio": cpu_used / cpu_res if cpu_res else None,
        "ram_use_ratio": ram_used / ram_res if ram_res else None,
        "cpu_res_core_h": cpu_res / 1000 / 3600,
        "cpu_used_core_h": cpu_used / 1000 / 3600,
        "ram_res_gib_h": ram_res / 3600 / (1 << 30),
        "ram_used_gib_h": ram_used / 3600 / (1 << 30),
        "top_ram": [{"queue": k, "res_gib_h": v[0], "used_gib_h": v[1], "cpu_res_h": v[2], "cpu_used_h": v[3], "jobs": v[4]} for k, v in top],
        "gpu_held_h": {h: dict(v) for h, v in gpu_held.items()},
        "gpu_mean_w": {h: v[0] / v[1] for h, v in gpu_power.items() if v[1]},
        "project_power": {k: {"kwh": v[0] / 3.6e6, "gpu_h": v[1] / 3600, "mean_w": v[0] / v[1] if v[1] else None,
                              "limit_share": v[0] / v[2] if v[2] else None} for k, v in proj_power.items()},
    }


def measured_energy(m):
    total = covered = 0.0
    by_month = defaultdict(float)
    persistent = 0.0
    gpu_seconds = 0.0
    saved = 0.0
    for j in m["jobs"]:
        if not j.gpu:
            continue
        gpu_seconds += j.gpu * j.work
        if j.covered:
            total += j.joules
            covered += j.covered
            saved += j.policy_saved
            by_month[datetime.fromtimestamp(j.start, JST).strftime("%Y-%m")] += j.joules / 3.6e6
            if j.persistent:
                persistent += j.joules
    return {"kwh": total / 3.6e6, "coverage": covered / gpu_seconds if gpu_seconds else None,
            "persistent_kwh": persistent / 3.6e6, "policy_saved_kwh": saved / 3.6e6,
            "by_month": dict(sorted(by_month.items()))}


def hourly(raw, m):
    gpu = defaultdict(list)
    for r in raw["gpu_hourly"]:
        gpu[r["device"]].append({"t": r["hour"], "util": r["util"], "leased": r["leased_share"], "util_leased": r["util_leased"], "temp": r["temp"]})
    dev = defaultdict(list)
    for r in raw["device_hourly"]:
        dev[r["device"]].append({"t": r["hour"], "power": r["power"], "limit": r["limit_w"], "thermal": r["thermal"], "cap": r["power_cap"]})
    return {"gpu": dict(gpu), "device": dict(dev)}


def snapshot_health(raw):
    runs = raw["snapshot_runs"]
    total = len(runs)
    ok = sum(1 for r in runs if r["terminal_cause"] == "process_exit" and r["exit_code"] == 0)
    failed = sorted((r["submitted_at"] for r in runs if r["terminal_cause"] == "process_exit" and r["exit_code"] not in (0, None)))
    return {"total": total, "ok": ok, "failed": len(failed), "last_failed": failed[-5:]}


def events_by_kind(raw):
    out = defaultdict(int)
    for r in raw["event_counts"]:
        out[r["event_type"]] += r["n"]
    return dict(out)


def per_queue(named_sims, anchors, finished, top=14):
    agg = defaultdict(lambda: defaultdict(float))
    for name, sim in named_sims.items():
        for s in sim.jobs:
            j = s.j
            if j.id not in finished:
                continue
            a, dmin = anchors[j.id]
            key = f"{j.project}/{j.queue}"
            if name == "actual":
                d = j.end - a - overlap(j.blocked, a, j.start)
                rel = max(j.submitted, j.not_before or 0.0)
                w = max(0.0, j.start - rel - overlap(j.blocked, rel, j.start))
            else:
                d = s.end - a - overlap(j.blocked, a, s.start)
                w = max(0.0, s.start - s.release - overlap(j.blocked, s.release, s.start))
            g = agg[key]
            g[name + ":excess"] += (d - dmin) / 3600
            g[name + ":wait"] += w / 3600
            if name == "actual":
                g["n"] += 1
                g["work"] += dmin / 3600
                g["gpu"] += 1 if j.gpu else 0
    rows = sorted(agg.items(), key=lambda kv: -kv[1].get("actual:excess", 0.0))[:top]
    return [{"queue": k, **{kk: vv for kk, vv in v.items()}} for k, v in rows]
