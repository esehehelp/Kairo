import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import analyze
import engine
import fetch
import kdata
import model

SCENARIOS = [
    ("fifo", dict(order="fifo", place="kairo", estimates="history")),
    ("kairo", dict(order="kairo", place="kairo", estimates="history")),
    ("kairo-exact", dict(order="kairo", place="kairo", estimates="exact")),
    ("spt-eft", dict(order="spt", place="eft", estimates="exact")),
    ("wspt-eft", dict(order="wspt", place="eft", estimates="exact")),
    ("spt-greedy", dict(order="spt", place="eft", estimates="exact", hold=False)),
    ("wspt-greedy", dict(order="wspt", place="eft", estimates="exact", hold=False)),
    ("energy", dict(order="wspt", place="energy", estimates="exact", relaxed=True)),
]
ORACLE_CANDIDATES = ["kairo-exact", "spt-eft", "wspt-eft", "spt-greedy", "wspt-greedy"]


def default_work():
    base = os.environ.get("LOCALAPPDATA") or os.path.expanduser("~/.local/state")
    return os.path.join(base, "kairo", "report")


def run_scenario(m, name, kw, power):
    t = time.time()
    sim = engine.Sim(m, engine.Policy(name, **kw), power).run()
    return sim, time.time() - t


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", default=default_work())
    ap.add_argument("--fetch", action="store_true")
    ap.add_argument("--keep-tar", action="store_true")
    ap.add_argument("--out", default=None)
    ap.add_argument("--render-only", action="store_true")
    args = ap.parse_args()
    os.makedirs(args.work, exist_ok=True)
    if args.render_only:
        import render
        with open(os.path.join(args.work, "report.json"), encoding="utf-8") as f:
            data = json.load(f)
        out = args.out or os.path.join(args.work, "index.html")
        render.write(data, out)
        print(f"wrote {out}", flush=True)
        return
    meta = {}
    if args.fetch:
        print("fetching snapshot and restoring", flush=True)
        meta["fetch"] = fetch.run(os.path.join(args.work, "fetch"), keep_tar=args.keep_tar)
    print("extracting", flush=True)
    raw = kdata.load()
    m = model.apply_accounting(model.build(raw), "history")
    power = analyze.power_model(m, raw)
    span = m["span"]
    hosts = m["hosts"]
    finished = {j.id for j in m["jobs"] if not j.persistent and j.finished}

    sims, timing = {}, {}
    for name, kw in SCENARIOS:
        print(f"simulating {name}", flush=True)
        sims[name], timing[name] = run_scenario(m, name, kw, power)
    anchors = analyze.lower_bound(sims["kairo"])
    results = {}
    for name, sim in sims.items():
        results[name] = analyze.scenario_metrics(sim, anchors, finished, hosts, power, span)
    oracle = min(ORACLE_CANDIDATES, key=lambda n: results[n]["delay_sum_h"])
    kw = dict(dict(SCENARIOS)[oracle], relaxed=True)
    print(f"simulating {oracle}+relaxed", flush=True)
    sims["relaxed"], timing["relaxed"] = run_scenario(m, oracle + "-relaxed", kw, power)
    results["relaxed"] = analyze.scenario_metrics(sims["relaxed"], anchors, finished, hosts, power, span)
    base = sims["kairo"]
    results["actual"] = analyze.actual_metrics(m, base, anchors, finished, hosts, power, span)
    work_h = sum(d for (_, d) in (anchors[i] for i in finished)) / 3600
    results["bound"] = {"delay_sum_h": work_h, "excess_sum_h": 0.0, "work_sum_h": work_h, "wait_mean_min": 0.0}

    actual_intervals = [(j.start, j.end or m["now"], p.gpu, p.actual or j.host) for j in m["jobs"] for p in j.parts if p.gpu]
    actual_wait = analyze.waiting_gpu_jobs([(max(s.j.submitted, s.j.not_before or 0.0), s.j.start, s.j, s.parts, s.j.blocked)
                                            for s in base.jobs if s.j.id in finished])
    idle_wait = {"actual": analyze.gpu_idle_while_waiting(actual_intervals, actual_wait, hosts, span)}
    for name in ("kairo", oracle):
        sim = sims[name]
        iv = [(s.start, s.end, g, h) for s in sim.jobs if s.end is not None for (h, g, _, _) in s.alloc if g]
        wt = analyze.waiting_gpu_jobs([(s.release, s.start, s.j, s.parts, s.j.blocked) for s in sim.jobs if s.end is not None])
        idle_wait[name] = analyze.gpu_idle_while_waiting(iv, wt, hosts, span)

    accounting = {}
    for mode in model.ACCOUNTING:
        row = {}
        for label, name in (("kairo", "kairo"), ("oracle", oracle)):
            if mode == "history":
                r = results[name]
            else:
                print(f"simulating {name} counting {mode}", flush=True)
                mm = model.apply_accounting(model.build(raw), mode)
                sim, _ = run_scenario(mm, name, dict(SCENARIOS)[name], power)
                r = analyze.scenario_metrics(sim, anchors, finished, hosts, power, span)
            row[label] = {"excess_sum_h": r["excess_sum_h"], "wait_mean_min": r["wait_mean_min"]}
        accounting[mode] = row
    queues = analyze.per_queue({"actual": base, "kairo": sims["kairo"], "oracle": sims[oracle]}, anchors, finished)
    data = {
        "generated": time.time(),
        "span": span,
        "meta": meta,
        "snapshot_now": raw["now"],
        "hosts": {h: {"cpu": v.cpu / 1000, "ram_gib": v.ram / (1 << 30), "gpus": v.gpus, "gpu_mem_gib": v.gpu_mem / (1 << 30),
                      "gpu_model": v.gpu_model, "start": v.start} for h, v in hosts.items()},
        "gpu_speed": m["gpu_speed"],
        "devices": {d: {"model": mdl, "host": m["gpu_devices"].get(d)} for d, mdl in m["device_model"].items()},
        "gsteps": {h: [[a, b if b != float("inf") else None, n, mdl] for (a, b, n, mdl, _) in getattr(v, "gsteps", [])] for h, v in hosts.items()},
        "csteps": {h: [[a, b if b != float("inf") else None, c / 1000, r / (1 << 30)] for (a, b, c, r) in getattr(v, "steps", [])] for h, v in hosts.items()},
        "power": power,
        "counts": {
            "executions": len(raw["executions"]),
            "ran": sum(1 for j in m["jobs"]),
            "finite": sum(1 for j in m["jobs"] if not j.persistent),
            "finished": len(finished),
            "persistent": sum(1 for j in m["jobs"] if j.persistent),
            "gpu_jobs": sum(1 for j in m["jobs"] if j.gpu and not j.persistent),
            "with_preds": sum(1 for j in m["jobs"] if j.preds and not j.persistent),
            "gate_blocked": sum(1 for j in m["jobs"] if j.blocked and not j.persistent),
            "gate_blocked_h": sum(model.overlap(j.blocked, j.submitted, j.start) for j in m["jobs"] if not j.persistent) / 3600,
            "multi_host": sum(1 for j in m["jobs"] if not j.persistent and any(len(p.hosts) > 1 for p in j.parts)),
            "multi_host_relaxed": sum(1 for j in m["jobs"] if not j.persistent and any(len(p.hosts_relaxed) > 1 for p in j.parts)),
        },
        "scenarios": results,
        "oracle": oracle,
        "timing": timing,
        "idle_wait": idle_wait,
        "queues": queues,
        "accounting": accounting,
        "estimator": analyze.estimator(m),
        "completions": analyze.completions(m, span),
        "efficiency": analyze.efficiency(m, power),
        "energy": analyze.measured_energy(m),
        "hourly": analyze.hourly(raw, m),
        "snapshots": analyze.snapshot_health(raw),
        "events": analyze.events_by_kind(raw),
        "yields": len(raw["yields"]),
    }
    path = os.path.join(args.work, "report.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    print(f"wrote {path}", flush=True)
    import render
    out = args.out or os.path.join(args.work, "index.html")
    render.write(data, out)
    print(f"wrote {out}", flush=True)


if __name__ == "__main__":
    main()
