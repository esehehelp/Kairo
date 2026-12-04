from datetime import datetime

import db


def ts(value):
    if not value:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    v = value.replace(" ", "T")
    head, sep, tail = v.partition(".")
    zone = ""
    if sep:
        digits = ""
        for i, ch in enumerate(tail):
            if ch.isdigit():
                digits += ch
            else:
                zone = tail[i:]
                break
        frac = (digits + "000000")[:6]
    else:
        for marker in ("Z", "+", "-"):
            idx = head.rfind(marker)
            if idx > 10:
                head, zone = head[:idx], head[idx:]
                break
        frac = "000000"
    if zone in ("", "Z"):
        zone = "+00:00"
    elif len(zone) == 3:
        zone += ":00"
    return datetime.fromisoformat(f"{head}.{frac}{zone}").timestamp()


EXECUTIONS = """
select e.id, e.project_scope_id as pscope, e.queue_scope_id as qscope, e.task_scope_id as tscope,
       p.external_key as project, q.external_key as queue, t.external_key as task,
       e.persistent, e.checkpointable, e.preemptible, e.executor_selector_json as selector, e.argv_json as argv,
       e.submitted_at, e.started_at, e.terminal_at, e.terminal_cause, e.not_before, e.state,
       ote.execution_ordinal as ordinal, ote.reason,
       (select json_agg(json_build_object('kind', r.kind, 'q', r.quantity, 'c', r.constraints_json, 'f', r.filesystem))
          from resource_requests r where r.execution_id = e.id) as req,
       (select json_agg(json_build_object('id', a.id, 's', a.started_at, 'x', a.exited_at, 'code', a.exit_code, 'sig', a.exit_signal,
               'state', a.state, 'ex', a.executor_id, 'node', ex.node_id, 'j', en.gpu_joules, 'cov', en.gpu_seconds_covered,
               'partial', en.partial, 'ps', en.policy_seconds, 'psaved', en.policy_saved_joules,
               'ram', u.ram_bytes, 'cpu', u.cpu_millis, 'wr', u.disk_written_bytes,
               'rampk', {rampk}, 'cpupk', {cpupk}, 'cput', {cput}, 'cpuc', {cpuc}) order by a.started_at)
          from attempts a left join executors ex on ex.id = a.executor_id
          left join attempt_energy en on en.attempt_id = a.id left join attempt_usage u on u.attempt_id = a.id
          where a.execution_id = e.id) as att,
       (select json_agg(distinct ri.stable_identity) from leases l join lease_items li on li.lease_id = l.id
          join resource_instances ri on ri.id = li.resource_id where l.execution_id = e.id and li.kind = 'gpu') as gpus,
       (select min(l.created_at) from leases l where l.execution_id = e.id) as leased_at,
       gm.gang_id, gm.rank,
       exists(select 1 from bench_run_executions b where b.execution_id = e.id) as bench
from execution_requests e
join coordination_scopes p on p.id = e.project_scope_id
left join coordination_scopes q on q.id = e.queue_scope_id
left join coordination_scopes t on t.id = e.task_scope_id
left join orchestration_task_executions ote on ote.execution_id = e.id
left join gang_members gm on gm.execution_id = e.id
"""

TASKS = """
select t.task_scope_id as id, p.external_key as project, t.name, t.queue_name as queue, t.state, t.created_at, t.policy_id,
       coalesce((select json_agg(d.dependency_task_scope_id) from orchestration_task_dependencies d
                 where d.task_scope_id = t.task_scope_id), '[]') as deps
from orchestration_tasks t join coordination_scopes p on p.id = t.project_scope_id
"""

GATES = """
select aggregate_id as scope, event_type as kind, created_at as at from coordination_events
where event_type in ('admission_gate_closed', 'admission_gate_opened') order by sequence
"""

NODES = "select id, attributes_json as attrs, enabled, created_at from nodes"

EXECUTORS = "select id, node_id as node, kind, attributes_json as attrs, enabled, created_at, last_seen_at from executors"

CAPACITY = """
select ri.node_id as node, ri.kind, ri.stable_identity as identity, ri.admin_state,
       (select o.total_bytes from resource_observations o where o.resource_id = ri.id order by o.observed_at desc limit 1) as total
from resource_instances ri where ri.kind in ('gpu', 'cpu', 'ram')
"""

BENCH = """
select distinct on (r.class, r.device_id, r.node_id, p.kind) r.class, r.device_id as device, r.node_id as node, r.host_id as host,
       p.kind, (p.metrics_json::json->>'work_per_second')::float8 as wps
from bench_points p join bench_runs r on r.id = p.run_id
where r.state = 'finished' and p.valid and (r.class = 'gpu' and p.kind = 'gemm' and p.phase = 'reference'
   or r.class = 'cpu' and p.kind = 'cpu-compute' and p.phase = 'reference')
order by r.class, r.device_id, r.node_id, p.kind, r.created_at desc, p.measured_at desc
"""

DEVICE_POWER = """
select device, pstate, count(*) as n, percentile_cont(0.5) within group (order by power_w) as median_w, avg(power_w) as mean_w
from device_samples where power_w is not null group by 1, 2
"""

GPU_HOURLY = """
select h.resource_id as resource, ri.stable_identity as device, ri.node_id as node,
       date_trunc('hour', h.sampled_at) as hour,
       avg(h.utilization) as util, avg(case when h.reserved > 0 then 1 else 0 end) as leased_share,
       avg(case when h.reserved > 0 then h.utilization end) as util_leased,
       avg(h.temperature_c) as temp, count(*) as n
from resource_history h join resource_instances ri on ri.id = h.resource_id
where ri.kind = 'gpu' group by 1, 2, 3, 4 order by 4
"""

DEVICE_HOURLY = """
select device, date_trunc('hour', observed_at::timestamptz) as hour, avg(power_w) as power, avg(power_limit_w) as limit_w,
       avg(case when (event_reasons & 64) > 0 or (event_reasons & 32) > 0 then 1 else 0 end) as thermal,
       avg(case when (event_reasons & 4) > 0 then 1 else 0 end) as power_cap, count(*) as n
from device_samples where power_w is not null group by 1, 2 order by 2
"""

HOST_HOURLY = """
select h.resource_id as resource, ri.node_id as node, ri.kind, date_trunc('hour', h.sampled_at) as hour,
       avg(h.total_bytes) as total, avg(h.total_bytes - h.free_bytes) as used, avg(h.reserved) as reserved, count(*) as n
from resource_history h join resource_instances ri on ri.id = h.resource_id
where ri.kind in ('cpu', 'ram') group by 1, 2, 3, 4 order by 4
"""

YIELDS = "select attempt_id, execution_id, node_id as node, reason, requested_at, terminated_at from yield_terminations"

EVENT_COUNTS = """
select event_type, date_trunc('day', created_at::timestamptz) as day, count(*) as n from coordination_events
where event_type in ('attempt_lost', 'force_stop_requested', 'suspend_requested', 'yield_termination_requested',
                     'node_quarantined', 'disk_low_watermark', 'execution_replanned', 'owner_use_set', 'stale_lease_reconciled',
                     'task_rerun', 'task_cancelled', 'execution_withdrawn', 'checkpoint_published', 'disk_hot', 'disk_health_problem')
group by 1, 2 order by 2
"""

GPU_LEASES = """
select ri.stable_identity as device, ex.node_id as node, min(l.created_at) as first, max(coalesce(l.released_at, l.created_at)) as last
from lease_items li join leases l on l.id = li.lease_id join executors ex on ex.id = l.executor_id
join resource_instances ri on ri.id = li.resource_id where li.kind = 'gpu' group by 1, 2
"""

DEVICE_PROPS = "select device, default_power_limit_w as power from device_properties"

SNAPSHOT_RUNS = """
select t.external_key as name, e.terminal_cause, a.exit_code, e.submitted_at
from execution_requests e join coordination_scopes q on q.id = e.queue_scope_id
join coordination_scopes t on t.id = e.task_scope_id left join attempts a on a.execution_id = e.id
where q.external_key = 'control-snapshot'
"""


USAGE_COLUMNS = {"rampk": "ram_peak_bytes", "cpupk": "cpu_peak_millis", "cput": "cpu_time_ms", "cpuc": "cpu_covered_ms"}


def usage_columns():
    have = {r["column_name"] for r in db.rows("select column_name from information_schema.columns where table_name = 'attempt_usage'")}
    return {k: (f"u.{c}" if c in have else "null::bigint") for k, c in USAGE_COLUMNS.items()}


def load():
    return {
        "executions": db.rows(EXECUTIONS.format(**usage_columns())),
        "tasks": db.rows(TASKS),
        "gates": db.rows(GATES),
        "nodes": db.rows(NODES),
        "executors": db.rows(EXECUTORS),
        "capacity": db.rows(CAPACITY),
        "bench": db.rows(BENCH),
        "device_power": db.rows(DEVICE_POWER),
        "gpu_hourly": db.rows(GPU_HOURLY),
        "device_hourly": db.rows(DEVICE_HOURLY),
        "host_hourly": db.rows(HOST_HOURLY),
        "yields": db.rows(YIELDS),
        "event_counts": db.rows(EVENT_COUNTS),
        "snapshot_runs": db.rows(SNAPSHOT_RUNS),
        "device_props": db.rows(DEVICE_PROPS),
        "gpu_leases": db.rows(GPU_LEASES),
        "now": db.value("select now()"),
    }
