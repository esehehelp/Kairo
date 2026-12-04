import html
import json
import math
from datetime import datetime, timedelta, timezone

from kdata import ts

JST = timezone(timedelta(hours=9))

LABELS = {
    "actual": "実績",
    "kairo": "現行方針（履歴から推定）",
    "fifo": "投入順（FIFO）",
    "kairo-exact": "現行方針＋所要時間を正確に知る",
    "spt-eft": "短い順＋最早終了ノード",
    "wspt-eft": "下流の多い短い順＋最早終了ノード",
    "spt-greedy": "短い順・確保なし",
    "wspt-greedy": "下流の多い短い順・確保なし",
    "relaxed": "オラクル＋ノード固定を外す",
    "energy": "省電力配置＋ノード固定を外す",
    "bound": "下限（待ちゼロ）",
}

OUTCOME = {"succeeded": "成功", "failed": "失敗（exit≠0）", "stopped": "強制停止", "lost": "ロスト", "aborted": "起動中止",
           "suspended": "中断→継続", "other": "その他"}


def esc(v):
    return html.escape(str(v), quote=True)


def num(v, d=0):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "—"
    return f"{v:,.{d}f}"


def pct(v, d=0):
    return "—" if v is None else f"{v * 100:.{d}f}%"


def jst(t, fmt="%Y-%m-%d %H:%M"):
    return datetime.fromtimestamp(t, JST).strftime(fmt)


def ladder(d):
    sc = d["scenarios"]
    order = ["actual", "fifo", "kairo", "kairo-exact", "spt-greedy", "spt-eft", "wspt-greedy", "wspt-eft", "relaxed", "bound"]
    top = max(sc[k]["excess_sum_h"] for k in order)
    rows = []
    for k in order:
        v = sc[k]["excess_sum_h"]
        cls = "a" if k == "actual" else ("o" if k == d["oracle"] else ("k" if k == "kairo" else ("r" if k == "relaxed" else "")))
        tag = " · オラクル" if k == d["oracle"] else ""
        rows.append(f'<div class="lr {cls}"><span class="ln">{esc(LABELS[k])}{tag}</span>'
                    f'<span class="lb"><i style="width:{max(0.4, v / top * 100):.2f}%"></i></span>'
                    f'<span class="lv">{num(v)} h</span></div>')
    return "".join(rows)


def decomposition(d):
    sc = d["scenarios"]
    a, k, e, o, r = (sc[x]["excess_sum_h"] for x in ("actual", "kairo", "kairo-exact", d["oracle"], "relaxed"))
    parts = [
        ("シムに無い要因", a - k, "停止・障害・持ち主の使用・当時の方針（今と違う）・常駐タスクの kill 待ちなど。実績と現行方針シムの差"),
        ("所要時間の推定誤差", k - e, "同じ方針で、推定を正解に差し替えると消える分"),
        ("並べ方と配置", e - o, "正確な所要時間を前提に、順序規則と配置規則を変えると消える分"),
        ("実行先の固定", o - r, "selector の node 固定・site ラベルをコンテナ実行で外すと消える分（データの所在は無視）"),
        ("容量の不足", r, "この環境の容量では残る待ち（オラクルは発見的手法なので、真の最適はこれ以下）"),
    ]
    total = a
    rows = []
    for name, v, note in parts:
        rows.append(f"<tr><th>{esc(name)}</th><td>{num(v)} h</td><td>{pct(v / total if total else None)}</td><td class=\"note\">{esc(note)}</td></tr>")
    return "".join(rows)


def kpis(d):
    sc = d["scenarios"]
    a, k, o = sc["actual"], sc["kairo"], sc[d["oracle"]]
    comp = d["completions"]["days"]
    total = sum(sum(v.values()) for v in comp.values())
    ok = sum(v.get("succeeded", 0) for v in comp.values())
    util = a["gpu_util"]
    items = [
        ("超過遅延（実績）", f"{num(a['excess_sum_h'])} h", f"オラクル {num(o['excess_sum_h'])} h"),
        ("平均待ち", f"{num(a['wait_mean_min'], 1)} 分", f"現行シム {num(k['wait_mean_min'], 1)} / オラクル {num(o['wait_mean_min'], 1)}"),
        ("GPU 使用率", " / ".join(f"{pct(u)}" for h, u in sorted(util.items())), " / ".join(esc(h) for h in sorted(util))),
        ("GPU 電力量（実測）", f"{num(d['energy']['kwh'], 1)} kWh", f"計測された GPU 時間 {pct(d['energy']['coverage'])}"),
        ("完了した有限 Execution", f"{num(total)}", f"成功 {pct(ok / total if total else None)}"),
        ("推定が 2 倍以内", pct(d["estimator"]["within2"]), f"1 時間超は過小評価 {pct(d['estimator']['long_under'])}"),
    ]
    return "".join(f'<div class="kp"><div class="kl">{esc(l)}</div><div class="kv">{v}</div><div class="ks">{s}</div></div>' for l, v, s in items)


def scenario_table(d):
    sc = d["scenarios"]
    order = ["actual", "fifo", "kairo", "kairo-exact", "spt-eft", "wspt-eft", "spt-greedy", "wspt-greedy", "relaxed", "energy", "bound"]
    rows = []
    for k in order:
        v = sc[k]
        util = v.get("gpu_util") or {}
        cls = ' class="hl"' if k in ("actual", d["oracle"]) else ""
        rows.append(f"<tr{cls}><th>{esc(LABELS[k])}</th><td>{num(v['excess_sum_h'])}</td><td>{num(v.get('wait_mean_min'), 1)}</td>"
                    f"<td>{num(v.get('wait_p90_min'), 1)}</td><td>{num(v.get('wait_p99_min'), 0)}</td><td>{pct(v.get('waited_share'))}</td>"
                    f"<td>{num(v.get('slowdown_mean'), 1)}</td><td>{num(v.get('energy_kwh'), 1)}</td>"
                    f"<td>{' / '.join(pct(util[h]) for h in sorted(util)) if util else '—'}</td></tr>")
    return "".join(rows)


def queue_table(d):
    rows = []
    for q in d["queues"]:
        rows.append(f"<tr><th>{esc(q['queue'])}</th><td>{num(q.get('n'))}</td><td>{num(q.get('work'))}</td>"
                    f"<td>{num(q.get('actual:excess'))}</td><td>{num(q.get('kairo:excess'))}</td><td>{num(q.get('oracle:excess'))}</td>"
                    f"<td>{num(q.get('actual:wait'))}</td><td>{num(q.get('oracle:wait'))}</td></tr>")
    return "".join(rows)


def estimator_table(d):
    names = {"4": "プログラム＋サブコマンド＋設定", "3": "プログラム＋サブコマンド", "2": "Task 名（数字を伏せる）", "1": "キュー", "0": "プロジェクト", "-1": "推定なし"}
    rows = []
    for k in ["4", "3", "2", "1", "0", "-1"]:
        v = d["estimator"]["levels"].get(k)
        if not v:
            continue
        share = v["within2"] / v["with_est"] if v["with_est"] else None
        rows.append(f"<tr><th>{esc(names[k])}</th><td>{num(v['jobs'])}</td><td>{pct(share)}</td></tr>")
    return "".join(rows)


def ram_table(d):
    rows = []
    for r in d["efficiency"]["top_ram"][:10]:
        use = r["used_gib_h"] / r["res_gib_h"] if r["res_gib_h"] else None
        cuse = r["cpu_used_h"] / r["cpu_res_h"] if r["cpu_res_h"] else None
        rows.append(f"<tr><th>{esc(r['queue'])}</th><td>{num(r['jobs'])}</td><td>{num(r['res_gib_h'])}</td><td>{num(r['res_gib_h'] - r['used_gib_h'])}</td>"
                    f"<td>{pct(use)}</td><td>{pct(cuse)}</td></tr>")
    return "".join(rows)


def project_power_table(d):
    rows = []
    pp = sorted(d["efficiency"]["project_power"].items(), key=lambda kv: -kv[1]["gpu_h"])
    for k, v in pp:
        rows.append(f"<tr><th>{esc(k)}</th><td>{num(v['gpu_h'])}</td><td>{num(v['kwh'], 1)}</td><td>{num(v['mean_w'])}</td><td>{pct(v['limit_share'])}</td></tr>")
    return "".join(rows)


def gpu_hours_rows(d):
    held = d["efficiency"]["gpu_held_h"]
    util = d["scenarios"]["actual"]["gpu_util"]
    busy = d["scenarios"]["actual"]["gpu_busy_h"]
    rows = []
    for h in sorted(busy):
        avail = busy[h] / util[h] if util.get(h) else 0
        fin = held.get(h, {}).get("finite", 0.0)
        res = held.get(h, {}).get("persistent", 0.0)
        idle = max(0.0, avail - fin - res)
        total = max(avail, fin + res, 1e-9)
        rows.append(f'<div class="sr"><span class="ln">{esc(h)}<small>{num(avail)} GPU 時間</small></span><span class="sb">'
                    f'<i class="f" style="width:{fin / total * 100:.2f}%" title="有限 {num(fin)} h"></i>'
                    f'<i class="p" style="width:{res / total * 100:.2f}%" title="常駐 {num(res)} h"></i>'
                    f'<i class="z" style="width:{idle / total * 100:.2f}%" title="空き {num(idle)} h"></i></span>'
                    f'<span class="lv">{pct(fin / total)} / {pct(res / total)} / {pct(idle / total)}</span></div>')
    return "".join(rows)


def idle_wait_rows(d):
    iw = d["idle_wait"]
    rows = []
    for k in ("actual", "kairo", d["oracle"]):
        v = iw.get(k, {})
        rows.append(f"<tr><th>{esc(LABELS.get(k, k))}</th>" + "".join(f"<td>{num(v.get(h), 1)}</td>" for h in sorted(v)) + f"<td>{num(sum(v.values()), 1)}</td></tr>")
    hosts = sorted(iw.get("actual", {}))
    head = "".join(f"<th>{esc(h)}</th>" for h in hosts)
    return head, "".join(rows)


def energy_rows(d):
    pw = d["power"]
    sp = d["gpu_speed"]
    rows = []
    for model in sorted(pw["active"]):
        w = pw["active"][model]
        s = sp.get(model, 1.0)
        rows.append(f"<tr><th>{esc(model)}</th><td>{num(s, 2)}×</td><td>{num(w)}</td><td>{num(pw['limit'].get(model))}</td>"
                    f"<td>{pct(w / pw['limit'][model] if pw['limit'].get(model) else None)}</td><td>{num(pw['idle'].get(model), 1)}</td><td>{num(w / s)}</td></tr>")
    return "".join(rows)


def waste_rows(d):
    c = d["completions"]
    rows = []
    for k in ("failed", "stopped", "lost", "aborted", "suspended", "other"):
        jh = c["job_waste_h"].get(k)
        gh = c["gpu_waste_h"].get(k)
        if jh is None and gh is None:
            continue
        rows.append(f"<tr><th>{esc(OUTCOME.get(k, k))}</th><td>{num(jh)}</td><td>{num(gh)}</td></tr>")
    return "".join(rows)


def event_rows(d):
    ev = d["events"]
    names = [("attempt_lost", "Attempt のロスト"), ("force_stop_requested", "強制停止"), ("suspend_requested", "サスペンド要求"),
             ("yield_termination_requested", "常駐タスクの kill（空きを作る）"), ("execution_replanned", "入力による置き直し"),
             ("node_quarantined", "ノード隔離"), ("disk_low_watermark", "ディスク残量の警告"), ("stale_lease_reconciled", "stale な Lease の解消"),
             ("task_rerun", "再実行"), ("task_cancelled", "キャンセル"), ("execution_withdrawn", "取り下げ"), ("checkpoint_published", "チェックポイント公開")]
    return "".join(f"<tr><th>{esc(label)}</th><td>{num(ev.get(k, 0))}</td></tr>" for k, label in names)


def host_rows(d):
    rows = []
    for h, v in sorted(d["hosts"].items()):
        cs = d["csteps"].get(h, [])
        gs = d["gsteps"].get(h, [])
        cpu_hist = " → ".join(f"{num(c)}" for (_, _, c, _) in cs) or "—"
        gpu_hist = " → ".join(f"{n}×{m}" if n else "0" for (_, _, n, m) in gs) or "—"
        rows.append(f"<tr><th>{esc(h)}</th><td>{esc(jst(v['start'], '%m/%d'))}</td><td>{esc(cpu_hist)}</td><td>{esc(gpu_hist)}</td></tr>")
    return "".join(rows)


def chart_data(d):
    sc = d["scenarios"]
    o = d["oracle"]
    weeks = sorted({int(k) for k in sc["actual"]["weekly"]})
    weekly = {"t": weeks, "series": {}}
    for k in ("actual", "kairo", o):
        w = sc[k]["weekly"]
        weekly["series"][k] = {"excess": [round(w.get(str(t), {}).get("excess_h") or 0.0, 1) for t in weeks],
                               "wait": [round(w.get(str(t), {}).get("wait_min") or 0.0, 2) for t in weeks],
                               "n": [w.get(str(t), {}).get("n") or 0 for t in weeks]}
    cdf = {k: [[q, round(v, 3)] for q, v in sc[k]["wait_cdf"]] for k in ("actual", "kairo", o)}
    days = sorted(d["completions"]["days"])
    keys = ["succeeded", "failed", "stopped", "lost", "aborted", "suspended", "other"]
    daily = {"d": days, "k": keys, "v": [[d["completions"]["days"][day].get(k, 0) for k in keys] for day in days]}
    power = []
    for dev, rows in sorted(d["hourly"]["device"].items()):
        info = d["devices"].get(dev)
        if not info:
            continue
        util = {r["t"]: r for r in d["hourly"]["gpu"].get(dev, [])}
        power.append({"label": f"{info.get('host') or '?'} · {info['model']} · {dev[4:12]}",
                      "t": [r["t"] for r in rows], "p": [round(r["power"] or 0, 1) for r in rows],
                      "l": [round(r["limit"] or 0, 1) for r in rows], "th": [round(r["thermal"] or 0, 3) for r in rows],
                      "lease": [round((util.get(r["t"]) or {}).get("leased") or 0, 3) for r in rows]})
    return {"weekly": weekly, "cdf": cdf, "est": d["estimator"]["bins"], "daily": daily, "power": power,
            "labels": {k: LABELS[k] for k in ("actual", "kairo", o)}, "oracle": o}


def power_title(d):
    pw, sp = d["power"], d["gpu_speed"]
    per = {m: pw["active"][m] / sp.get(m, 1.0) for m in pw["active"]}
    if len(per) < 2:
        return "GPU の電力"
    best = min(per, key=per.get)
    worst = max(per, key=per.get)
    return f"同じ仕事なら {best} のほうが少ない電力で終わる（仕事あたり {num(per[best])} W 対 {num(per[worst])} W）"


def energy_note(d):
    sc = d["scenarios"]
    a, e = sc["actual"]["energy_kwh"], sc["energy"]["energy_kwh"]
    if a and abs(a - e) / a < 0.02:
        return f"差は {num(a - e, 1)} kWh：実行先がほぼ固定されているので、配置で削れる電力はわずか。"
    return f"省電力配置にすると実績より {num(a - e, 1)} kWh 少ない。"


ACCT_LABELS = {"reserved": "予約どおり", "current": "12/4 までの Kairo（実測がなければ予約どおり）", "history": "今の Kairo（実測がなければ同種の Run の履歴で）", "used": "実使用ちょうど", "ram-free": "RAM を制約から外す",
               "cpu-free": "CPU を制約から外す", "gpu-only": "GPU だけが制約"}


def acct_rows(d):
    rows = []
    for k in ("reserved", "current", "history", "used", "ram-free", "cpu-free", "gpu-only"):
        v = d.get("accounting", {}).get(k)
        if not v:
            continue
        cls = ' class="hl"' if k == ("history" if "history" in d.get("accounting", {}) else "current") else ""
        rows.append(f"<tr{cls}><th>{esc(ACCT_LABELS[k])}</th><td>{num(v['kairo']['excess_sum_h'])}</td><td>{num(v['kairo']['wait_mean_min'], 1)}</td>"
                    f"<td>{num(v['oracle']['excess_sum_h'])}</td><td>{num(v['oracle']['wait_mean_min'], 1)}</td></tr>")
    return "".join(rows)


def res_title(d):
    a = d.get("accounting") or {}
    base = "history" if "history" in a else "current"
    if base not in a:
        return "CPU と RAM の予約と実使用"
    cur = a[base]["kairo"]["excess_sum_h"]
    gains = {k: cur - a[k]["kairo"]["excess_sum_h"] for k in ("cpu-free", "ram-free") if k in a}
    k = max(gains, key=gains.get)
    name = "CPU" if k == "cpu-free" else "RAM"
    other = "RAM" if name == "CPU" else "CPU"
    return (f"{name} を制約から外すと遅れは最大 {num(gains[k])} 時間（{pct(gains[k] / cur if cur else None)}）減る。"
            f"{other} は {num(gains.get('ram-free' if name == 'CPU' else 'cpu-free', 0))} 時間")


def coverage_text(d):
    c = d["efficiency"].get("coverage") or {}
    if not c:
        return ""
    jobs = c["jobs"] or 1
    share = c["cpu_res_core_h_measured"] / c["cpu_res_core_h"] if c["cpu_res_core_h"] else None
    text = (f"完了した有限 Execution {num(c['jobs'])} 件のうち、CPU の使用量が記録されているのは {num(c['cpu'])} 件（{pct(c['cpu'] / jobs, 1)}、"
            f"予約コア時間の {pct(share, 1)}）、RAM は {num(c['ram'])} 件（{pct(c['ram'] / jobs)}）。"
            "記録のない実行を Kairo は予約どおりに数えるので、今の計上は CPU についてはほぼ予約どおり。")
    if c.get("cpu_mean"):
        text += f"累積 CPU 時間（平均の算出に使う）が記録された実行は {num(c['cpu_mean'])} 件。"
    return text


def title(d):
    sc = d["scenarios"]
    a, o = sc["actual"]["excess_sum_h"], sc[d["oracle"]]["excess_sum_h"]
    return f"待ちによる遅れは実績 {num(a)} 時間、オラクルなら {num(o)} 時間（−{pct((a - o) / a if a else None)}）"


def write(d, path):
    sc = d["scenarios"]
    o = d["oracle"]
    span = d["span"]
    iw_head, iw_rows = idle_wait_rows(d)
    eff = d["efficiency"]
    en = d["energy"]
    snap = d["snapshots"]
    k_exc, e_exc, o_exc = sc["kairo"]["excess_sum_h"], sc["kairo-exact"]["excess_sum_h"], sc[o]["excess_sum_h"]
    fifo_exc = sc["fifo"]["excess_sum_h"]
    months = "".join(f"<tr><th>{esc(m)}</th><td>{num(v, 1)}</td></tr>" for m, v in en["by_month"].items())
    replace = {
        "TITLE": esc(title(d)),
        "PERIOD": esc(f"{jst(span['start'], '%Y-%m-%d')} 〜 {jst(span['end'])}（JST）"),
        "SNAP": esc(jst(span["end"])),
        "GEN": esc(jst(d["generated"])),
        "COUNTS": esc(f"Execution {num(d['counts']['executions'])} 件のうち走った {num(d['counts']['ran'])} 件、"
                      f"そのうち有限で完了した {num(d['counts']['finished'])} 件を比べる（常駐扱い {num(d['counts']['persistent'])} 件は除く）"),
        "KPIS": kpis(d),
        "LADDER": ladder(d),
        "DECOMP": decomposition(d),
        "SCEN": scenario_table(d),
        "QUEUES": queue_table(d),
        "ORACLE": esc(LABELS[o]),
        "KAIRO_VS_FIFO": esc(f"現行方針 {num(k_exc)} h と FIFO {num(fifo_exc)} h はほぼ同じ"),
        "EST_COST": esc(num(k_exc - e_exc)),
        "EST_SHARE": esc(pct((k_exc - e_exc) / k_exc if k_exc else None)),
        "EST_TABLE": estimator_table(d),
        "EST_N": esc(num(d["estimator"]["n"])),
        "EST_W2": esc(pct(d["estimator"]["within2"])),
        "EST_UNDER": esc(pct(d["estimator"]["under"])),
        "EST_OVER": esc(pct(d["estimator"]["over"])),
        "EST_LONG": esc(pct(d["estimator"]["long_under"])),
        "EST_LONGN": esc(num(d["estimator"]["long_n"])),
        "GPUH": gpu_hours_rows(d),
        "IW_HEAD": iw_head,
        "IW_ROWS": iw_rows,
        "CPU_USE": esc(pct(eff["cpu_use_ratio"])),
        "RAM_USE": esc(pct(eff["ram_use_ratio"])),
        "CPU_RES": esc(num(eff["cpu_res_core_h"])),
        "CPU_USED": esc(num(eff["cpu_used_core_h"])),
        "RAM_RES": esc(num(eff["ram_res_gib_h"])),
        "RAM_USED": esc(num(eff["ram_used_gib_h"])),
        "RAM_TABLE": ram_table(d),
        "PP_TABLE": project_power_table(d),
        "ENERGY_ROWS": energy_rows(d),
        "EN_KWH": esc(num(en["kwh"], 1)),
        "EN_COV": esc(pct(en["coverage"])),
        "EN_PERS": esc(num(en["persistent_kwh"], 1)),
        "EN_SAVED": esc(num(en["policy_saved_kwh"], 2)),
        "EN_MONTHS": months,
        "EN_SIM": esc(f"{num(sc['actual']['energy_kwh'], 1)} / {num(sc[o]['energy_kwh'], 1)} / {num(sc['energy']['energy_kwh'], 1)}"),
        "POWER_TITLE": esc(power_title(d)),
        "EN_SIM_NOTE": esc(energy_note(d)),
        "EN_IDLE": esc(num(sc["actual"]["energy_idle_kwh"], 1)),
        "WASTE": waste_rows(d),
        "EVENTS": event_rows(d),
        "YIELDS": esc(num(d["yields"])),
        "SNAP_OK": esc(f"{num(snap['ok'])} / {num(snap['total'])}"),
        "SNAP_FAIL": esc(", ".join(jst(ts(t), "%m/%d %H:%M") for t in snap["last_failed"]) or "なし"),
        "HOSTS": host_rows(d),
        "RES_TITLE": esc(res_title(d)),
        "ACCT": acct_rows(d),
        "COVERAGE": esc(coverage_text(d)),
        "RAM_KIND": esc("Attempt のピーク" if (eff.get("coverage") or {}).get("ram_peak", 0) * 2 > (eff.get("coverage") or {}).get("ram", 0) else "最後のサンプルで、ピークではない"),
        "SPEED": esc(", ".join(f"{k} {num(v, 2)}×" for k, v in sorted(d["gpu_speed"].items()))),
        "GATE": esc(f"{num(d['counts']['gate_blocked'])} 件・{num(d['counts']['gate_blocked_h'])} 時間"),
        "PINNED": esc(f"{num(d['counts']['multi_host'])} 件 → {num(d['counts']['multi_host_relaxed'])} 件"),
        "TIMING": esc(", ".join(f"{k} {v:.0f}s" for k, v in d["timing"].items())),
        "DATA": json.dumps(chart_data(d), ensure_ascii=False).replace("</", "<\\/"),
    }
    out = TEMPLATE
    for k, v in replace.items():
        out = out.replace("{{" + k + "}}", v)
    with open(path, "w", encoding="utf-8") as f:
        f.write(out)


TEMPLATE = """<!DOCTYPE html>
<html lang="ja"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Kairo 運用レポート</title>
<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Literata:opsz,wght@7..72,400;7..72,600&family=Noto+Serif+JP:wght@400;600&display=swap" rel="stylesheet">
<style>
:root{color-scheme:light dark;--bg:light-dark(#ffffff,#0f1217);--ink:light-dark(#10131a,#e6e8ec);--mut:light-dark(#5b616e,#9aa1ad);--rule:light-dark(#dfe2e7,#2a2f38);--soft:light-dark(#f4f5f7,#171b22);--car:light-dark(#c1121f,#ff5a63);--pru:light-dark(#0b4f8a,#5aa7ec);--gry:light-dark(#9aa1ad,#59606c)}
:root[data-theme=light]{color-scheme:light}:root[data-theme=dark]{color-scheme:dark}
*{box-sizing:border-box;min-width:0}
body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.6 Literata,"Noto Serif JP",Georgia,serif;overflow-x:clip}
.band{padding-block:clamp(28px,4vw,56px);padding-left:max(5vw,16px);padding-right:max(5vw,16px)}
.wrap{max-width:1240px;margin:0 auto}
h1{font-weight:600;font-size:clamp(28px,4.2vw,46px);line-height:1.12;letter-spacing:-.01em;margin:0 0 12px;text-wrap:balance}
h2{font-weight:600;font-size:clamp(22px,2.6vw,30px);line-height:1.2;margin:0 0 6px;text-wrap:balance}
h3{font-weight:600;font-size:18px;margin:24px 0 8px}
p{margin:8px 0;max-width:72ch}
.lede{color:var(--mut);font-size:15px}
.top{border-bottom:1px solid var(--rule)}
.kps{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,11.5em),1fr));gap:0;margin:22px 0 6px;border-top:1px solid var(--ink)}
.kp{padding:12px 14px 12px 0;border-bottom:1px solid var(--rule)}
.kl{font-size:13px;color:var(--mut)}
.kv{font-size:clamp(22px,2.6vw,28px);font-weight:600;font-variant-numeric:tabular-nums;white-space:nowrap}
.ks{font-size:13px;color:var(--mut)}
.grid2{display:grid;grid-template-columns:minmax(0,1.25fr) minmax(0,1fr);gap:clamp(20px,3vw,44px);align-items:start}
@media(max-width:900px){.grid2{grid-template-columns:minmax(0,1fr)}}
.ladder{margin-top:10px}
.lr{display:grid;grid-template-columns:minmax(0,15em) minmax(0,1fr) 6.5em;gap:10px;align-items:center;padding:5px 0;border-bottom:1px solid var(--rule)}
.ln{font-size:14px;line-height:1.3}
.ln small{display:block;color:var(--mut);font-size:13px}
.lb{height:14px;background:var(--soft);position:relative}
.lb i{position:absolute;inset:0 auto 0 0;background:var(--gry)}
.lr.a .lb i{background:var(--car)}.lr.o .lb i{background:var(--pru)}.lr.k .lb i{background:var(--ink)}.lr.r .lb i{background:color-mix(in srgb,var(--pru) 55%,var(--bg))}
.lr.a .ln,.lr.o .ln{font-weight:600}
.lv{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap;font-size:14px}
@media(max-width:600px){.lr{grid-template-columns:minmax(0,1fr) 5.5em}.lr .lb{grid-column:1/-1;order:3}}
.sr{display:grid;grid-template-columns:minmax(0,9em) minmax(0,1fr) 10.5em;gap:10px;align-items:center;padding:7px 0;border-bottom:1px solid var(--rule)}
.sb{display:flex;height:16px;background:var(--soft)}
.sb i{display:block;height:100%}
.sb .f{background:var(--pru)}.sb .p{background:color-mix(in srgb,var(--pru) 40%,var(--bg))}.sb .z{background:var(--soft)}
@media(max-width:600px){.sr{grid-template-columns:minmax(0,1fr) auto}.sr .sb{grid-column:1/-1;order:3}}
.key{display:flex;flex-wrap:wrap;gap:6px 16px;font-size:13px;color:var(--mut);margin:8px 0}
.key b{display:inline-block;width:12px;height:12px;margin-right:6px;vertical-align:-1px}
table{border-collapse:collapse;width:100%;font-size:14px;font-variant-numeric:tabular-nums}
th,td{padding:6px 8px;border-bottom:1px solid var(--rule);text-align:right;vertical-align:top}
th:first-child{text-align:left;font-weight:400}
thead th{font-size:13px;color:var(--mut);font-weight:400;border-bottom:1px solid var(--ink);white-space:nowrap}
tr.hl th,tr.hl td{font-weight:600}
td.note{text-align:left;color:var(--mut);font-size:13px;min-width:16em}
.scroll{overflow-x:auto}
.fig{position:relative;min-height:300px;margin-top:8px}
.fig>svg{position:absolute;inset:0;width:100%;height:100%;overflow:visible}
.fig.s{min-height:220px}
.multi{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,340px),1fr));gap:18px}
svg text{font:13px Literata,"Noto Serif JP",serif;fill:var(--mut);paint-order:stroke;stroke:var(--bg);stroke-width:4px}
svg .ax{stroke:var(--rule)}
.sec{border-top:1px solid var(--rule)}
.nav{display:flex;flex-wrap:wrap;gap:4px 18px;font-size:14px;margin-top:14px}
.nav a{color:var(--pru);text-decoration:none}
.nav a:hover{text-decoration:underline}
ul.as{margin:8px 0;padding-left:1.2em;max-width:80ch}
ul.as li{margin:4px 0}
code{font-size:13px;overflow-wrap:anywhere;background:var(--soft);padding:1px 5px}
.foot{color:var(--mut);font-size:13px}
@media(max-width:600px){table{font-size:13px}th,td{padding:6px 4px}}
</style></head><body>
<header class="band top"><div class="wrap">
<h1>{{TITLE}}</h1>
<p class="lede">期間 {{PERIOD}}。{{COUNTS}}。遅れは「依存元が最速で終わった場合に始められた時刻」から完了までの時間から、正味の実行時間と人が閉じたゲートの時間を引いたもの。オラクルは各ジョブの所要時間を正確に知るスケジューラ群の最良（{{ORACLE}}）。</p>
<div class="kps">{{KPIS}}</div>
<nav class="nav"><a href="#time">完了時間</a><a href="#estimate">推定器</a><a href="#resource">資源効率</a><a href="#power">電力</a><a href="#count">完了数</a><a href="#ops">運用</a><a href="#assume">前提と再生成</a></nav>
</div></header>

<section class="band" id="time"><div class="wrap">
<div class="grid2">
<div>
<h2>同じ仕事を別の方針で流し直すと、遅れはここまで縮む</h2>
<p class="lede">有限 Execution の超過遅延の合計（時間）。灰はほかの方針、黒は今の Kairo の方針、赤は実績、青はオラクル。</p>
<div class="ladder">{{LADDER}}</div>
</div>
<div>
<h3>差の内訳</h3>
<div class="scroll"><table><thead><tr><th>要因</th><th>時間</th><th>実績比</th><th>意味</th></tr></thead><tbody>{{DECOMP}}</tbody></table></div>
<p class="lede">{{KAIRO_VS_FIFO}}：履歴の推定で並べ替えても、この期間では投入順と同じ程度にしかならない。推定を正解に差し替えると {{EST_COST}} h 減る。</p>
</div>
</div>
<h3>週ごとの超過遅延</h3>
<div class="key"><span><b style="background:var(--car)"></b>実績</span><span><b style="background:var(--ink)"></b>現行方針（シム）</span><span><b style="background:var(--pru)"></b>オラクル</span></div>
<div class="fig" id="fWeek"><svg></svg></div>
<div class="grid2">
<div>
<h3>待ち時間の分布</h3>
<p class="lede">横軸は待ち（分、対数）。縦軸はその待ち以下で始まった割合。0.1 分未満は左端に寄せている。</p>
<div class="fig" id="fCdf"><svg></svg></div>
</div>
<div>
<h3>シナリオ別の指標</h3>
<div class="scroll"><table><thead><tr><th>シナリオ</th><th>超過遅延 h</th><th>平均待ち 分</th><th>p90</th><th>p99</th><th>1 分以上待った</th><th>平均の伸び率</th><th>GPU kWh</th><th>GPU 使用率</th></tr></thead><tbody>{{SCEN}}</tbody></table></div>
<p class="lede">伸び率は（遅れ＋実行）÷実行（1 分未満は 1 分）。GPU kWh は有限ジョブの稼働分に空き時間のアイドル電力を足した推定。GPU 使用率は pve0 / windows-pc。</p>
</div>
</div>
<h3>遅れの大きいキュー</h3>
<div class="scroll"><table><thead><tr><th>キュー</th><th>件数</th><th>実行 h</th><th>超過 実績</th><th>現行シム</th><th>オラクル</th><th>待ち 実績 h</th><th>待ち オラクル h</th></tr></thead><tbody>{{QUEUES}}</tbody></table></div>
</div></section>

<section class="band sec" id="estimate"><div class="wrap">
<div class="grid2">
<div>
<h2>推定の誤差だけで、今の方針の遅れの {{EST_SHARE}} が生じている</h2>
<p>完了した有限 Execution {{EST_N}} 件で、投入時点に Kairo が持っていた推定（同種の直近 5 件の中央値）と実際の実行時間を比べた。2 倍以内は {{EST_W2}}、実際が推定の 2 倍を超えたのが {{EST_UNDER}}、半分未満が {{EST_OVER}}。1 時間を超える {{EST_LONGN}} 件に限ると、{{EST_LONG}} が 2 倍超の過小評価。</p>
<div class="fig s" id="fEst"><svg></svg></div>
<p class="lede">横軸は log2（実際 ÷ 推定）。0 が的中、+1 は実際が 2 倍。</p>
</div>
<div>
<h3>どのキーで推定したか</h3>
<div class="scroll"><table><thead><tr><th>一致したキー</th><th>件数</th><th>2 倍以内</th></tr></thead><tbody>{{EST_TABLE}}</tbody></table></div>
</div>
</div>
</div></section>

<section class="band sec" id="resource"><div class="wrap">
<h2>{{RES_TITLE}}</h2>
<div class="grid2">
<div>
<h3>GPU 時間の行き先（実績）</h3>
<div class="key"><span><b style="background:var(--pru)"></b>有限ジョブ</span><span><b style="background:color-mix(in srgb,var(--pru) 40%,var(--bg))"></b>常駐（推論サーバなど）</span><span><b style="background:var(--soft);outline:1px solid var(--rule)"></b>空き</span></div>
{{GPUH}}
<h3>GPU ジョブが待つ間に空いていた GPU 時間</h3>
<div class="scroll"><table><thead><tr><th></th>{{IW_HEAD}}<th>計</th></tr></thead><tbody>{{IW_ROWS}}</tbody></table></div>
<p class="lede">そのホストで動ける GPU ジョブが待っている間に、空いていた GPU の時間。実績には持ち主の利用・外部プロセス・CPU や RAM 不足による待ちも含む。</p>
</div>
<div>
<h3>CPU と RAM の数え方だけを変えて流し直す</h3>
<div class="scroll"><table><thead><tr><th>数え方</th><th>現行方針 超過 h</th><th>平均待ち 分</th><th>オラクル 超過 h</th><th>平均待ち 分</th></tr></thead><tbody>{{ACCT}}</tbody></table></div>
<p class="lede">「実使用ちょうど」は記録のある実行だけを実使用で数え、記録のない実行は予約どおり。「外す」はその資源を制約にしない（詰め込んだときの減速は入れていないので上限）。</p>
<h3>使用量の記録</h3>
<p>{{COVERAGE}}</p>
<p>記録のある実行で見ると、CPU は {{CPU_RES}} コア時間の予約に対して {{CPU_USED}}（{{CPU_USE}}）、RAM は {{RAM_RES}} GiB 時間に対して {{RAM_USED}}（{{RAM_USE}}、{{RAM_KIND}}）。</p>
<h3>予約しすぎの大きいキュー（RAM）</h3>
<div class="scroll"><table><thead><tr><th>キュー</th><th>件数</th><th>予約 GiB·h</th><th>未使用</th><th>RAM 使用率</th><th>CPU 使用率</th></tr></thead><tbody>{{RAM_TABLE}}</tbody></table></div>
</div>
</div>
</div></section>

<section class="band sec" id="power"><div class="wrap">
<h2>{{POWER_TITLE}}</h2>
<div class="grid2">
<div>
<h3>機種ごとの速さと電力</h3>
<div class="scroll"><table><thead><tr><th>機種</th><th>速さ</th><th>保持中の平均 W</th><th>上限 W</th><th>上限比</th><th>アイドル W</th><th>仕事あたり W</th></tr></thead><tbody>{{ENERGY_ROWS}}</tbody></table></div>
<p class="lede">速さは同種ジョブの実行時間の比（3060 を 1）。仕事あたり W は平均 W ÷ 速さで、小さいほど同じ仕事を少ない電力量で終える。</p>
<p>実測された GPU 電力量は {{EN_KWH}} kWh（GPU を持っていた時間の {{EN_COV}} を計測）。うち常駐タスク {{EN_PERS}} kWh、動作点ポリシーの節約推定 {{EN_SAVED}} kWh。シムでの比較（実績 / オラクル / 省電力配置、kWh）は {{EN_SIM}}。{{EN_SIM_NOTE}}空き時間のアイドル電力は {{EN_IDLE}} kWh と見積もった。</p>
<h3>月ごとの実測 GPU 電力量</h3>
<div class="scroll"><table><thead><tr><th>月</th><th>kWh</th></tr></thead><tbody>{{EN_MONTHS}}</tbody></table></div>
</div>
<div>
<h3>プロジェクト別：GPU を持っている間にどれだけ電力を使ったか</h3>
<div class="scroll"><table><thead><tr><th>プロジェクト</th><th>計測 GPU 時間</th><th>kWh</th><th>平均 W</th><th>上限比</th></tr></thead><tbody>{{PP_TABLE}}</tbody></table></div>
<p class="lede">上限比が低いほど、GPU を確保したまま計算に使っていない。</p>
</div>
</div>
<h3>直近 72 時間の GPU 電力</h3>
<div class="key"><span><b style="background:var(--pru)"></b>消費電力</span><span><b style="background:var(--gry)"></b>電力上限</span><span><b style="background:color-mix(in srgb,var(--car) 35%,var(--bg))"></b>熱でクロックが下がっていた時間の割合</span><span><b style="background:var(--soft);outline:1px solid var(--rule)"></b>Lease されていた割合</span></div>
<div class="multi" id="fPower"></div>
</div></section>

<section class="band sec" id="count"><div class="wrap">
<h2>日ごとの完了数</h2>
<div class="key" id="kDaily"></div>
<div class="fig" id="fDaily"><svg></svg></div>
<div class="grid2">
<div>
<h3>成功しなかった実行に使った時間</h3>
<div class="scroll"><table><thead><tr><th>終わり方</th><th>実行時間 h</th><th>GPU 時間</th></tr></thead><tbody>{{WASTE}}</tbody></table></div>
</div>
<div>
<h3>期間中の出来事</h3>
<div class="scroll"><table><thead><tr><th>イベント</th><th>回数</th></tr></thead><tbody>{{EVENTS}}</tbody></table></div>
</div>
</div>
</div></section>

<section class="band sec" id="ops"><div class="wrap">
<h2>運用</h2>
<p>自己バックアップ（毎時の control-snapshot）は成功 {{SNAP_OK}}。直近の失敗：{{SNAP_FAIL}}。</p>
<h3>環境の変遷（宣言されていたノードの合計）</h3>
<div class="scroll"><table><thead><tr><th>ホスト</th><th>開始</th><th>CPU コアの推移</th><th>GPU の推移</th></tr></thead><tbody>{{HOSTS}}</tbody></table></div>
</div></section>

<section class="band sec" id="assume"><div class="wrap">
<h2>前提と再生成</h2>
<ul class="as">
<li>環境：物理ホストごとに、各時点で有効だったノードが宣言していた CPU・RAM の合計（当時の重複宣言をそのまま使う）と、リースの記録から復元した GPU の所在。</li>
<li>速さ：GPU ジョブの所要時間は機種の速さの比で換算（{{SPEED}}、同種ジョブの実行時間から推定）。CPU だけのジョブは換算しない。</li>
<li>対象：走った有限 Execution。serve と router のキュー、Persistent のタスクは常駐扱いとして対象外（資源の統計には含む）。失敗やキャンセルされた実行も、実際に走った時間だけ資源を使う仕事として流す。</li>
<li>依存：Task の依存と、継続（continuation）の前後をつなぐ。依存元の終了から投入までの実際の間隔と、Task の宣言時刻は保つ。</li>
<li>人の操作：ゲートが閉じていた時間（{{GATE}}）は待ちから引き、シムでもその間は始めない。再実行は実際の時刻に投入する。</li>
<li>実行先：selector に合う Executor のあったホスト。ノード固定を外す版はコンテナ実行の node と site を外す（複数ホストに置ける実行 {{PINNED}}）。データの所在と転送時間は無視。</li>
<li>現行方針のシム：有限を先、「投入時刻＋推定の残り」が早い順、配置後の空き GPU が少ないノード、推定に基づく確保（保守的バックフィル）。推定は投入時点までに終わった同種の Run から作る。進捗による見積もり、所有者の使用、障害、常駐タスクの停止にかかる時間は入れていない。</li>
<li>オラクル：所要時間を正確に知る方針（現行方針・短い順・下流の多い短い順 × 確保あり・なし）のうち、超過遅延が最小のもの。真の最適ではなく上限。</li>
<li>電力：GPU ジョブは実測の J/GPU 秒（なければ機種平均）× 換算後の時間。アイドルは P8 状態の中央値。</li>
</ul>
<p>再生成：<code>python sim/report/main.py --fetch</code>（<code>kairo control snapshot</code> を取り、ローカルの <code>kairo-dev-pg</code> に復元して計算し直す。<code>--fetch</code> なしなら復元済みの DB をそのまま使う）。出力は <code>%LOCALAPPDATA%\\kairo\\report\\</code> の <code>report.json</code> と <code>index.html</code>。</p>
<p class="foot">スナップショット {{SNAP}}（JST）・生成 {{GEN}}・シミュレーション時間 {{TIMING}}</p>
</div></section>

<script type="application/json" id="data">{{DATA}}</script>
<script>
{
const D = JSON.parse(document.getElementById('data').textContent);
const NS = 'http://www.w3.org/2000/svg';
const css = v => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const col = {actual: 'var(--car)', kairo: 'var(--ink)'};
col[D.oracle] = 'var(--pru)';
const esc = s => String(s).replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
const fmt = (v, d = 0) => Number(v).toLocaleString('ja-JP', {maximumFractionDigits: d, minimumFractionDigits: d});
const md = t => { const x = new Date(t); return (x.getMonth() + 1) + '/' + x.getDate(); };
const ticks = (lo, hi, n) => { const step = Math.pow(10, Math.floor(Math.log10((hi - lo) / n || 1))); const err = (hi - lo) / n / step; const m = err >= 7 ? 10 : err >= 3 ? 5 : err >= 1.5 ? 2 : 1; const s = m * step; const out = []; for (let v = Math.ceil(lo / s) * s; v <= hi + 1e-9; v += s) out.push(v); return out; };
const draw = (el, fn) => { const svg = el.querySelector('svg'); const go = () => { const W = svg.clientWidth, H = svg.clientHeight; if (W > 0 && H > 0) svg.innerHTML = fn(W, H); }; const ro = new ResizeObserver(go); ro.observe(svg); go(); };

const week = document.getElementById('fWeek');
draw(week, (W, H) => {
  const L = W < 520 ? 44 : 56, R = 16, T = 14, B = 30;
  const w = D.weekly, ks = Object.keys(w.series);
  const t0 = w.t[0] * 1000, t1 = w.t[w.t.length - 1] * 1000;
  const ymax = Math.max(1, ...ks.flatMap(k => w.series[k].excess));
  const x = t => L + (t * 1000 - t0) / Math.max(1, t1 - t0) * (W - L - R);
  const y = v => T + (1 - v / ymax) * (H - T - B);
  let s = '';
  for (const v of ticks(0, ymax, 4)) s += `<line class="ax" x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/><text x="${L - 6}" y="${y(v) + 4}" text-anchor="end">${fmt(v)}</text>`;
  const every = W < 520 ? 3 : 1;
  w.t.forEach((t, i) => { if (i % every === 0) s += `<text x="${x(t)}" y="${H - 8}" text-anchor="middle">${md(t * 1000)}</text>`; });
  for (const k of ks) {
    const pts = w.t.map((t, i) => `${x(t)},${y(w.series[k].excess[i])}`).join(' ');
    s += `<polyline points="${pts}" fill="none" stroke="${col[k]}" stroke-width="${k === 'actual' ? 2.5 : 2}"/>`;
    w.t.forEach((t, i) => { s += `<circle cx="${x(t)}" cy="${y(w.series[k].excess[i])}" r="3" fill="${col[k]}"><title>${esc(D.labels[k])} ${md(t * 1000)}週: ${fmt(w.series[k].excess[i])} h（${w.series[k].n[i]} 件、平均待ち ${fmt(w.series[k].wait[i], 1)} 分）</title></circle>`; });
  }
  s += `<text x="${L}" y="${T - 2}">時間</text>`;
  return s;
});

const cdfEl = document.getElementById('fCdf');
draw(cdfEl, (W, H) => {
  const L = 44, R = 14, T = 12, B = 30;
  const ks = Object.keys(D.cdf);
  const vmax = Math.max(10, ...ks.flatMap(k => D.cdf[k].map(p => p[1])));
  const lx0 = Math.log10(0.1), lx1 = Math.log10(vmax);
  const x = v => L + (Math.log10(Math.max(0.1, v)) - lx0) / (lx1 - lx0) * (W - L - R);
  const y = q => T + (1 - q) * (H - T - B);
  let s = '';
  for (const q of [0, 0.25, 0.5, 0.75, 1]) s += `<line class="ax" x1="${L}" x2="${W - R}" y1="${y(q)}" y2="${y(q)}"/><text x="${L - 6}" y="${y(q) + 4}" text-anchor="end">${Math.round(q * 100)}%</text>`;
  for (const v of [0.1, 1, 10, 60, 600, 6000].filter(v => v <= vmax * 1.01)) s += `<text x="${x(v)}" y="${H - 8}" text-anchor="middle">${v >= 60 ? fmt(v / 60) + 'h' : fmt(v, v < 1 ? 1 : 0) + '分'}</text>`;
  for (const k of ks) {
    const pts = D.cdf[k].map(p => `${x(p[1])},${y(p[0])}`).join(' ');
    s += `<polyline points="${pts}" fill="none" stroke="${col[k]}" stroke-width="2"/>`;
  }
  return s;
});

const estEl = document.getElementById('fEst');
draw(estEl, (W, H) => {
  const L = 40, R = 10, T = 12, B = 30;
  const bins = D.est, n = bins.length;
  const vmax = Math.max(1, ...bins.map(b => b[1]));
  const bw = (W - L - R) / n;
  let s = '';
  for (const v of ticks(0, vmax, 3)) s += `<line class="ax" x1="${L}" x2="${W - R}" y1="${T + (1 - v / vmax) * (H - T - B)}" y2="${T + (1 - v / vmax) * (H - T - B)}"/><text x="${L - 6}" y="${T + (1 - v / vmax) * (H - T - B) + 4}" text-anchor="end">${fmt(v)}</text>`;
  bins.forEach((b, i) => {
    const h = b[1] / vmax * (H - T - B);
    const c = (b[0] === 0 || b[0] === -1) ? 'var(--pru)' : (b[0] > 0 ? 'var(--car)' : 'var(--gry)');
    s += `<rect x="${L + i * bw + 2}" y="${H - B - h}" width="${Math.max(1, bw - 4)}" height="${h}" fill="${c}"><title>log2 ${b[0]}〜${b[0] + 1}: ${fmt(b[1])} 件</title></rect>`;
    if (W >= 520 || i % 2 === 0) s += `<text x="${L + i * bw + bw / 2}" y="${H - 8}" text-anchor="middle">${b[0] <= -6 ? '≤-6' : b[0] >= 6 ? '≥6' : b[0]}</text>`;
  });
  return s;
});

const OUT = {succeeded: ['成功', 'var(--pru)'], failed: ['失敗', 'var(--car)'], stopped: ['強制停止', 'color-mix(in srgb,var(--car) 45%,var(--bg))'], lost: ['ロスト', 'var(--ink)'], aborted: ['起動中止', 'var(--gry)'], suspended: ['中断→継続', 'color-mix(in srgb,var(--pru) 35%,var(--bg))'], other: ['その他', 'var(--rule)']};
document.getElementById('kDaily').innerHTML = D.daily.k.map(k => `<span><b style="background:${OUT[k][1]}"></b>${OUT[k][0]}</span>`).join('');
const dailyEl = document.getElementById('fDaily');
draw(dailyEl, (W, H) => {
  const L = 44, R = 10, T = 12, B = 30;
  const dd = D.daily, n = dd.d.length;
  const tot = dd.v.map(r => r.reduce((a, b) => a + b, 0));
  const vmax = Math.max(1, ...tot);
  const bw = (W - L - R) / n;
  const y = v => T + (1 - v / vmax) * (H - T - B);
  let s = '';
  for (const v of ticks(0, vmax, 4)) s += `<line class="ax" x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/><text x="${L - 6}" y="${y(v) + 4}" text-anchor="end">${fmt(v)}</text>`;
  const every = Math.max(1, Math.ceil(n / (W < 520 ? 5 : 12)));
  dd.v.forEach((row, i) => {
    let acc = 0;
    row.forEach((v, j) => { if (!v) return; const h = v / vmax * (H - T - B); s += `<rect x="${L + i * bw + 0.5}" y="${y(acc + v)}" width="${Math.max(0.6, bw - 1)}" height="${h}" fill="${OUT[dd.k[j]][1]}"><title>${dd.d[i]} ${OUT[dd.k[j]][0]} ${fmt(v)} 件（計 ${fmt(tot[i])}）</title></rect>`; acc += v; });
    if (i % every === 0) s += `<text x="${L + i * bw + bw / 2}" y="${H - 8}" text-anchor="middle">${dd.d[i].slice(5).replace('-', '/')}</text>`;
  });
  return s;
});

const pw = document.getElementById('fPower');
pw.innerHTML = D.power.map((p, i) => `<div><div class="ln">${esc(p.label)}</div><div class="fig s" id="pw${i}"><svg></svg></div></div>`).join('');
D.power.forEach((p, i) => draw(document.getElementById('pw' + i), (W, H) => {
  const L = 40, R = 8, T = 10, B = 26;
  const ts = p.t.map(t => Date.parse(t));
  const t0 = Math.min(...ts), t1 = Math.max(...ts);
  const vmax = Math.max(50, ...p.l, ...p.p) * 1.05;
  const x = t => L + (t - t0) / Math.max(1, t1 - t0) * (W - L - R);
  const y = v => T + (1 - v / vmax) * (H - T - B);
  const bw = Math.max(1, (W - L - R) / Math.max(1, ts.length));
  let s = '';
  ts.forEach((t, j) => { if (p.lease[j] > 0) s += `<rect x="${x(t)}" y="${T}" width="${bw}" height="${(H - T - B) * p.lease[j]}" fill="var(--soft)"/>`; if (p.th[j] > 0) s += `<rect x="${x(t)}" y="${H - B - (H - T - B) * p.th[j]}" width="${bw}" height="${(H - T - B) * p.th[j]}" fill="color-mix(in srgb,var(--car) 35%,var(--bg))"/>`; });
  for (const v of ticks(0, vmax, 3)) s += `<line class="ax" x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/><text x="${L - 6}" y="${y(v) + 4}" text-anchor="end">${fmt(v)}</text>`;
  s += `<polyline points="${ts.map((t, j) => x(t) + ',' + y(p.l[j])).join(' ')}" fill="none" stroke="var(--gry)" stroke-width="1.5" stroke-dasharray="4 3"/>`;
  s += `<polyline points="${ts.map((t, j) => x(t) + ',' + y(p.p[j])).join(' ')}" fill="none" stroke="var(--pru)" stroke-width="2"/>`;
  const days = [...new Set(ts.map(t => new Date(t).toDateString()))];
  days.forEach(ds => { const t = Date.parse(ds); if (t >= t0 && t <= t1) s += `<line class="ax" x1="${x(t)}" x2="${x(t)}" y1="${T}" y2="${H - B}"/><text x="${x(t) + 3}" y="${H - 8}">${md(t)}</text>`; });
  s += `<text x="${L}" y="${T - 1}">W</text>`;
  return s;
}));
}
</script>
</body></html>
"""
