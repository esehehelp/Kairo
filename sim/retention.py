import argparse
import math
import random
import statistics
from collections import defaultdict, deque

GB = 1e9
LAN_BPS = 110e6
LOCAL_DISK_BPS = 400e6
TRANSFER_OVERHEAD = 1.25


class Node:
    def __init__(self, name, site, gpu_speed, cpu_speed, cap_gb):
        self.name = name
        self.site = site
        self.gpu_speed = gpu_speed
        self.cpu_speed = cpu_speed
        self.cap_bytes = int(cap_gb * GB)


class Artifact:
    def __init__(self, oid, size_gb, exec_s, uses_gpu, inputs, lifecycle="temporal",
                 reproducible=True, eligible_nodes=None, created_at=0.0):
        self.id = oid
        self.size = int(size_gb * GB)
        self.exec_s = float(exec_s)
        self.uses_gpu = bool(uses_gpu)
        self.inputs = list(inputs)
        self.lifecycle = lifecycle
        self.reproducible = bool(reproducible)
        self.eligible_nodes = list(eligible_nodes) if eligible_nodes else []
        self.created_at = created_at
        self.last_used = created_at
        self.reads = 0


class Request:
    def __init__(self, t, node, inputs, output=None, declared_at=None):
        self.t = t
        self.declared_at = t if declared_at is None else declared_at
        self.node = node
        self.inputs = list(inputs)
        self.output = output
        self.done = False


class ClusterSim:
    def __init__(self, nodes, wan_mbps, artifacts, requests, durable_holders, policy,
                 half_life_h=24.0):
        self.nodes = {n.name: n for n in nodes}
        self.wan_bps = wan_mbps * 1e6 / 8.0
        self.artifacts = {a.id: a for a in artifacts}
        self.requests = sorted(requests, key=lambda r: r.t)
        self.policy = policy
        self.half_life_s = half_life_h * 3600.0

        self.durable = {oid: set(ns) for oid, ns in durable_holders.items()}
        self.volatile = {n: set() for n in self.nodes}
        self.placed_at = {}
        self.children = defaultdict(set)
        for a in artifacts:
            for u in a.inputs:
                self.children[u].add(a.id)

        self.clock_l = defaultdict(float)
        self.last_l = {}

        self.recompute_s = 0.0
        self.transfer_s = 0.0
        self.completion_delay_s = 0.0
        self.wan_bytes = 0.0
        self.evictions = 0
        self.evicted_bytes = 0
        self.recomputations = 0
        self.refetches = 0
        self.now = 0.0
        self.req_idx = 0

    def link_bps(self, src, dst):
        if src == dst:
            return LOCAL_DISK_BPS
        if self.nodes[src].site == self.nodes[dst].site:
            return LAN_BPS
        return self.wan_bps

    def transfer_seconds(self, oid, src, dst):
        size = self.artifacts[oid].size
        if src == dst:
            return size / LOCAL_DISK_BPS
        return size / self.link_bps(src, dst) * TRANSFER_OVERHEAD

    def speed(self, node, uses_gpu):
        n = self.nodes[node]
        return n.gpu_speed if uses_gpu else n.cpu_speed

    def exec_seconds(self, oid, node):
        a = self.artifacts[oid]
        if a.exec_s <= 0:
            return 0.0
        return a.exec_s / max(self.speed(node, a.uses_gpu), 1e-6)

    def used_bytes(self, node):
        return sum(self.artifacts[oid].size for oid in self.volatile[node])

    def copy_holders(self, oid, vol_state=None):
        vol = self.volatile if vol_state is None else vol_state
        holders = set(self.durable.get(oid, ()))
        for n, objs in vol.items():
            if oid in objs:
                holders.add(n)
        return holders

    def best_fetch(self, oid, dst, vol_state=None):
        holders = self.copy_holders(oid, vol_state)
        if not holders:
            return math.inf, None
        best_t, best_src = math.inf, None
        for src in holders:
            t = self.transfer_seconds(oid, src, dst)
            if t < best_t:
                best_t, best_src = t, src
        return best_t, best_src

    def is_regenerable(self, oid):
        a = self.artifacts[oid]
        return a.lifecycle == "temporal" and a.reproducible and a.exec_s > 0

    def materialize_cost(self, oid, dst, vol_state=None):
        vol = self.volatile if vol_state is None else vol_state
        if oid in vol[dst]:
            return 0.0, True

        recompute_set = set()
        boundary_fetch = {}
        visiting = set()
        impossible = False

        def walk(x, target_node):
            nonlocal impossible
            if impossible or x in vol[target_node]:
                return
            fetch_t, _ = self.best_fetch(x, target_node, vol)
            can_regen = self.is_regenerable(x) and (
                not self.artifacts[x].eligible_nodes or target_node in self.artifacts[x].eligible_nodes
            )
            if fetch_t < math.inf and not can_regen:
                prev = boundary_fetch.get((x, target_node))
                if prev is None or fetch_t < prev:
                    boundary_fetch[(x, target_node)] = fetch_t
                return
            if fetch_t < math.inf and can_regen:
                own_exec = self.exec_seconds(x, target_node)
                if fetch_t <= own_exec:
                    prev = boundary_fetch.get((x, target_node))
                    if prev is None or fetch_t < prev:
                        boundary_fetch[(x, target_node)] = fetch_t
                    return
            if not can_regen:
                impossible = True
                return
            if x in visiting:
                impossible = True
                return
            if x in recompute_set:
                return
            visiting.add(x)
            for u in self.artifacts[x].inputs:
                walk(u, target_node)
            visiting.remove(x)
            recompute_set.add(x)

        fetch_direct, _ = self.best_fetch(oid, dst, vol)
        walk(oid, dst)
        if impossible:
            if fetch_direct < math.inf:
                return fetch_direct, True
            return math.inf, False

        recompute_total = sum(self.exec_seconds(x, dst) for x in recompute_set)
        recompute_total += sum(boundary_fetch.values())
        best = min(fetch_direct, recompute_total)
        return best, math.isfinite(best)

    def pending_consumers(self):
        counts = defaultdict(int)
        for r in self.requests[self.req_idx:]:
            if not r.done and r.declared_at <= self.now:
                for u in r.inputs:
                    counts[(u, r.node)] += 1
        return counts

    def reachable_descendants(self, oid):
        seen = {oid}
        q = deque([oid])
        while q:
            cur = q.popleft()
            for ch in self.children.get(cur, ()):
                if ch not in seen:
                    seen.add(ch)
                    q.append(ch)
        return seen

    def cumulative_cost(self, oid, node):
        seen = set()
        stack = [oid]
        total = 0.0
        while stack:
            x = stack.pop()
            if x in seen:
                continue
            seen.add(x)
            a = self.artifacts[x]
            if a.exec_s > 0:
                total += self.exec_seconds(x, node)
            for u in a.inputs:
                stack.append(u)
        return total

    def can_evict(self, oid, node, pinned):
        if oid in pinned:
            return False
        a = self.artifacts[oid]
        if a.lifecycle == "durable":
            return len(self.copy_holders(oid)) > 1 or bool(self.durable.get(oid))
        if not a.reproducible:
            return False
        vol_without = {n: set(s) for n, s in self.volatile.items()}
        vol_without[node].discard(oid)
        _, ok = self.materialize_cost(oid, node, vol_without)
        return ok

    def working_set_tau(self, node, vol_state):
        ages = []
        for x in vol_state[node]:
            a = self.artifacts[x]
            lu = max(a.last_used, self.placed_at.get((node, x), a.created_at))
            ages.append(max(0.0, self.now - lu))
        if not ages:
            return self.half_life_s
        span = max(ages)
        return max(1800.0, min(self.half_life_s, span * 0.5 if span > 0 else self.half_life_s))

    def score_candidate(self, oid, node, vol_state, pending):
        a = self.artifacts[oid]
        size = max(a.size, 1)
        last_used = max(a.last_used, self.placed_at.get((node, oid), a.created_at))

        if self.policy == "kairo-lru":
            cat = 0 if a.lifecycle == "durable" else 1
            return (cat, last_used, oid)

        if self.policy == "size-lru":
            age = max(1.0, self.now - last_used)
            return (-age * size, oid)

        if self.policy == "static-cpb":
            if a.lifecycle == "durable":
                cost, _ = self.best_fetch(oid, node, {n: (s - {oid} if n == node else s) for n, s in vol_state.items()})
            else:
                cost = self.exec_seconds(oid, node)
            return (cost / size, last_used, oid)

        if self.policy == "cumulative-cpb":
            if a.lifecycle == "durable":
                cost, _ = self.best_fetch(oid, node, {n: (s - {oid} if n == node else s) for n, s in vol_state.items()})
            else:
                cost = self.cumulative_cost(oid, node)
            return (cost / size, last_used, oid)

        vol_without = {n: (s - {oid} if n == node else s) for n, s in vol_state.items()}
        self_after, ok_self = self.materialize_cost(oid, node, vol_without)
        if not ok_self:
            return (math.inf, last_used, oid)

        desc = self.reachable_descendants(oid)

        if self.policy == "dag-naive":
            delta_t = 0.0
            for d in desc:
                if d != oid and d in vol_state[node]:
                    continue
                if self.artifacts[d].created_at > self.now and self.artifacts[d].reads == 0:
                    continue
                before, ok_b = self.materialize_cost(d, node, vol_state)
                after, ok_a = self.materialize_cost(d, node, vol_without)
                if not ok_a:
                    return (math.inf, last_used, oid)
                if ok_b:
                    delta_t += max(0.0, after - before)
            return (delta_t / size, last_used, oid)

        delta_pending = 0.0
        for (d, target_node), cnt in pending.items():
            if d not in desc:
                continue
            if d != oid and d in vol_state[target_node]:
                continue
            before, ok_b = self.materialize_cost(d, target_node, vol_state)
            after, ok_a = self.materialize_cost(d, target_node, vol_without)
            if not ok_a:
                return (math.inf, last_used, oid)
            if ok_b:
                delta_pending += cnt * max(0.0, after - before)

        if self.policy == "dag-value":
            tau = self.working_set_tau(node, vol_state)
            age_self = max(0.0, self.now - last_used)
            decay_self = 1.0 / (1.0 + age_self / tau)
            delta_t = delta_pending + decay_self * self_after
            for d in desc:
                if d == oid or d in vol_state[node]:
                    continue
                ad = self.artifacts[d]
                if ad.reads == 0:
                    continue
                age_d = max(0.0, self.now - ad.last_used)
                if age_d > 2.0 * tau:
                    continue
                before, ok_b = self.materialize_cost(d, node, vol_state)
                after, ok_a = self.materialize_cost(d, node, vol_without)
                if ok_b and ok_a and after > before:
                    w_d = 0.25 / (1.0 + age_d / tau)
                    delta_t += w_d * (after - before)
            return (delta_t / size, last_used, oid)

        if self.policy == "gd-dag":
            base_v = (delta_pending + self_after) / size
            h = self.last_l.get((node, oid), 0.0) + base_v
            return (h, last_used, oid)

        raise ValueError(self.policy)

    def make_room(self, node, need_bytes, pinned):
        if self.policy == "unlimited":
            return
        cap = self.nodes[node].cap_bytes
        while self.used_bytes(node) + need_bytes > cap:
            candidates = [oid for oid in self.volatile[node] if self.can_evict(oid, node, pinned)]
            if not candidates:
                break
            pending = self.pending_consumers()
            scored = [(self.score_candidate(oid, node, self.volatile, pending), oid) for oid in candidates]
            best_score, victim = min(scored, key=lambda x: x[0])
            if self.policy == "gd-dag" and math.isfinite(best_score[0]):
                self.clock_l[node] = max(self.clock_l[node], best_score[0])
            self.volatile[node].remove(victim)
            self.evictions += 1
            self.evicted_bytes += self.artifacts[victim].size

    def touch(self, node, oid):
        self.artifacts[oid].last_used = self.now
        self.artifacts[oid].reads += 1
        self.last_l[(node, oid)] = self.clock_l[node]

    def materialize(self, oid, node, pinned):
        if oid in self.volatile[node]:
            self.touch(node, oid)
            return 0.0

        fetch_t, fetch_src = self.best_fetch(oid, node)
        can_regen = self.is_regenerable(oid) and (
            not self.artifacts[oid].eligible_nodes or node in self.artifacts[oid].eligible_nodes
        )

        recomp_est = math.inf
        if can_regen:
            recomp_est, ok = self.materialize_cost(oid, node, self.volatile)
            if not ok:
                recomp_est = math.inf

        if fetch_t < math.inf and (not can_regen or fetch_t <= recomp_est):
            self.make_room(node, self.artifacts[oid].size, pinned | {oid})
            self.volatile[node].add(oid)
            self.placed_at[(node, oid)] = self.now
            self.touch(node, oid)
            self.transfer_s += fetch_t
            self.refetches += 1
            if fetch_src is not None and self.nodes[fetch_src].site != self.nodes[node].site:
                self.wan_bytes += self.artifacts[oid].size
            return fetch_t

        a = self.artifacts[oid]
        sub_pinned = set(pinned) | {oid} | set(a.inputs)
        delay = 0.0
        for u in a.inputs:
            delay += self.materialize(u, node, sub_pinned)
        self.make_room(node, a.size, sub_pinned)
        self.volatile[node].add(oid)
        self.placed_at[(node, oid)] = self.now
        self.touch(node, oid)
        comp_t = self.exec_seconds(oid, node)
        self.recompute_s += comp_t
        self.recomputations += 1
        return delay + comp_t

    def run(self):
        for idx, r in enumerate(self.requests):
            self.req_idx = idx
            self.now = r.t
            pinned = set(r.inputs)
            if r.output:
                pinned.add(r.output)
            req_delay = 0.0
            for u in r.inputs:
                req_delay += self.materialize(u, r.node, pinned)
            self.completion_delay_s += req_delay
            r.done = True
            if r.output:
                out = self.artifacts[r.output]
                out.created_at = self.now
                out.last_used = self.now
                if out.lifecycle == "durable":
                    self.durable.setdefault(out.id, set()).add("org-nas")
                self.make_room(r.node, out.size, pinned)
                self.volatile[r.node].add(out.id)
                self.placed_at[(r.node, out.id)] = self.now
                self.last_l[(r.node, out.id)] = self.clock_l[r.node]
        return self


def build_iterative_ml(seed, budget_scale=1.0):
    rng = random.Random(seed)
    nodes = [
        Node("home-fast", "home", gpu_speed=1.8, cpu_speed=1.4, cap_gb=65 * budget_scale),
        Node("home-mid", "home", gpu_speed=0.8, cpu_speed=1.0, cap_gb=55 * budget_scale),
        Node("org-nas", "org", gpu_speed=1.0, cpu_speed=1.0, cap_gb=120 * budget_scale),
    ]
    artifacts = [
        Artifact("base_model", 25.0, 0.0, True, [], lifecycle="durable"),
        Artifact("raw_corpus", 15.0, 0.0, False, [], lifecycle="durable"),
        Artifact("golden_eval", 8.0, 0.0, False, [], lifecycle="temporal", reproducible=False),
    ]
    durable = {"base_model": {"org-nas"}, "raw_corpus": {"org-nas"}}
    requests = []
    t = 0.0

    for wave in range(3):
        wave_start = t
        clean_id = f"clean_w{wave}"
        tok_id = f"tok_w{wave}"
        emb_id = f"emb_w{wave}"
        artifacts.append(Artifact(clean_id, 12.0, 2700.0 * rng.uniform(0.8, 1.2), False, ["raw_corpus"], created_at=t))
        requests.append(Request(t, "home-fast", ["raw_corpus"], output=clean_id, declared_at=wave_start))
        t += 600.0

        artifacts.append(Artifact(tok_id, 10.0, 1800.0 * rng.uniform(0.8, 1.2), False, [clean_id], created_at=t))
        requests.append(Request(t, "home-fast", [clean_id], output=tok_id, declared_at=wave_start))
        t += 600.0

        artifacts.append(Artifact(emb_id, 10.0, 5400.0 * rng.uniform(0.85, 1.15), True, [tok_id, "base_model"], created_at=t))
        requests.append(Request(t, "home-fast", [tok_id, "base_model"], output=emb_id, declared_at=wave_start))
        t += 1200.0

        for k in range(10):
            ft_id = f"ft_w{wave}_{k}"
            cheap_id = f"view_w{wave}_{k}"
            artifacts.append(Artifact(cheap_id, 10.0, 90.0, False, [emb_id], created_at=t))
            requests.append(Request(t, "home-fast", [emb_id], output=cheap_id, declared_at=wave_start))
            t += 300.0
            artifacts.append(Artifact(ft_id, 8.0, 2400.0 * rng.uniform(0.7, 1.3), True, [emb_id, "base_model"], created_at=t))
            node = "home-fast" if k % 3 != 0 else "home-mid"
            requests.append(Request(t, node, [emb_id, "base_model"], output=ft_id, declared_at=wave_start))
            t += 1800.0
            eval_id = f"eval_w{wave}_{k}"
            artifacts.append(Artifact(eval_id, 2.0, 180.0, True, [ft_id, "base_model"], created_at=t))
            requests.append(Request(t, node, [ft_id, "base_model"], output=eval_id, declared_at=wave_start))
            t += 600.0
            if k % 3 == 2:
                requests.append(Request(t, "home-fast", [tok_id, emb_id], declared_at=wave_start))
                t += 600.0

    return nodes, artifacts, requests, durable


def build_deep_chain(seed, budget_scale=1.0):
    rng = random.Random(seed)
    nodes = [
        Node("home-fast", "home", gpu_speed=1.5, cpu_speed=1.2, cap_gb=45 * budget_scale),
        Node("org-nas", "org", gpu_speed=1.0, cpu_speed=1.0, cap_gb=100 * budget_scale),
    ]
    artifacts = [
        Artifact("raw", 10.0, 0.0, False, [], lifecycle="durable"),
    ]
    durable = {"raw": {"org-nas"}}
    requests = []
    t = 0.0

    for c in range(4):
        wave_start = t
        s1 = f"heavy_{c}"
        s2 = f"mid_{c}"
        s3 = f"leaf_{c}"
        artifacts.append(Artifact(s1, 10.0, 7200.0 * rng.uniform(0.8, 1.2), True, ["raw"], created_at=t))
        requests.append(Request(t, "home-fast", ["raw"], output=s1, declared_at=wave_start))
        t += 600.0
        artifacts.append(Artifact(s2, 10.0, 120.0, False, [s1], created_at=t))
        requests.append(Request(t, "home-fast", [s1], output=s2, declared_at=wave_start))
        t += 600.0
        artifacts.append(Artifact(s3, 10.0, 60.0, False, [s2], created_at=t))
        requests.append(Request(t, "home-fast", [s2], output=s3, declared_at=wave_start))
        t += 600.0
        for r in range(6):
            branch = f"branch_{c}_{r}"
            artifacts.append(Artifact(branch, 10.0, 300.0, False, [s1], created_at=t))
            requests.append(Request(t, "home-fast", [s1], output=branch, declared_at=wave_start))
            t += 900.0
            if r % 2 == 0:
                requests.append(Request(t, "home-fast", [s3], declared_at=wave_start))
                t += 300.0

    return nodes, artifacts, requests, durable


def build_fanout_dag(seed, budget_scale=1.0):
    rng = random.Random(seed)
    nodes = [
        Node("home-fast", "home", gpu_speed=1.5, cpu_speed=1.2, cap_gb=50 * budget_scale),
        Node("org-nas", "org", gpu_speed=1.0, cpu_speed=1.0, cap_gb=100 * budget_scale),
    ]
    artifacts = [
        Artifact("raw", 10.0, 0.0, False, [], lifecycle="durable"),
    ]
    durable = {"raw": {"org-nas"}}
    requests = []
    t = 0.0
    wave_start = 0.0

    shared = "shared_mid"
    artifacts.append(Artifact(shared, 10.0, 3600.0 * rng.uniform(0.9, 1.1), True, ["raw"], created_at=t))
    requests.append(Request(t, "home-fast", ["raw"], output=shared, declared_at=wave_start))
    t += 600.0

    for i in range(24):
        leaf = f"final_{i}"
        artifacts.append(Artifact(leaf, 10.0, 180.0 * rng.uniform(0.8, 1.2), False, [shared], created_at=t))
        requests.append(Request(t, "home-fast", [shared], output=leaf, declared_at=wave_start))
        t += 600.0
        if i >= 4 and i % 4 == 0:
            decoy = f"decoy_{i}"
            artifacts.append(Artifact(decoy, 10.0, 300.0, False, ["raw"], created_at=t))
            requests.append(Request(t, "home-fast", ["raw"], output=decoy, declared_at=wave_start))
            t += 300.0

    return nodes, artifacts, requests, durable


def build_phase_shift(seed, budget_scale=1.0):
    rng = random.Random(seed)
    nodes = [
        Node("home-fast", "home", gpu_speed=1.5, cpu_speed=1.2, cap_gb=55 * budget_scale),
        Node("org-nas", "org", gpu_speed=1.0, cpu_speed=1.0, cap_gb=100 * budget_scale),
    ]
    artifacts = [
        Artifact("raw_a", 10.0, 0.0, False, [], lifecycle="durable"),
        Artifact("raw_b", 10.0, 0.0, False, [], lifecycle="durable"),
    ]
    durable = {"raw_a": {"org-nas"}, "raw_b": {"org-nas"}}
    requests = []
    t = 0.0

    p1_start = t
    for i in range(4):
        old_id = f"old_heavy_{i}"
        artifacts.append(Artifact(old_id, 10.0, 14400.0 * rng.uniform(0.8, 1.2), True, ["raw_a"], created_at=t))
        requests.append(Request(t, "home-fast", ["raw_a"], output=old_id, declared_at=p1_start))
        t += 3600.0
        for j in range(3):
            out = f"old_eval_{i}_{j}"
            artifacts.append(Artifact(out, 2.0, 180.0, True, [old_id], created_at=t))
            requests.append(Request(t, "home-fast", [old_id], output=out, declared_at=p1_start))
            t += 1800.0

    t += 10 * 86400.0
    p2_start = t

    for w in range(2):
        mid = f"new_mid_{w}"
        artifacts.append(Artifact(mid, 12.0, 2400.0, True, ["raw_b"], created_at=t))
        requests.append(Request(t, "home-fast", ["raw_b"], output=mid, declared_at=p2_start))
        t += 1200.0
        for k in range(12):
            sub = f"new_sub_{w}_{k}"
            artifacts.append(Artifact(sub, 12.0, 120.0, False, [mid], created_at=t))
            requests.append(Request(t, "home-fast", [mid], output=sub, declared_at=p2_start))
            t += 1800.0
            if k % 2 == 1:
                requests.append(Request(t, "home-fast", [mid], declared_at=p2_start))
                t += 600.0

    return nodes, artifacts, requests, durable


def build_hetero_wan(seed, budget_scale=1.0):
    rng = random.Random(seed)
    nodes = [
        Node("home-fast", "home", gpu_speed=1.8, cpu_speed=1.4, cap_gb=65 * budget_scale),
        Node("org-nas", "org", gpu_speed=1.0, cpu_speed=1.0, cap_gb=120 * budget_scale),
    ]
    artifacts = [
        Artifact("llm_base_a", 25.0, 0.0, True, [], lifecycle="durable"),
        Artifact("llm_base_b", 25.0, 0.0, True, [], lifecycle="durable"),
        Artifact("small_lan", 8.0, 0.0, False, [], lifecycle="durable"),
    ]
    durable = {"llm_base_a": {"org-nas"}, "llm_base_b": {"org-nas"}, "small_lan": {"home-fast"}}
    requests = []
    t = 0.0

    for i in range(18):
        wave_start = t
        model = "llm_base_a" if i % 2 == 0 else "llm_base_b"
        cheap_tok = f"tok_{i}"
        artifacts.append(Artifact(cheap_tok, 15.0, 90.0 * rng.uniform(0.7, 1.3), False, ["small_lan"], created_at=t))
        requests.append(Request(t, "home-fast", ["small_lan"], output=cheap_tok, declared_at=wave_start))
        t += 600.0
        ft = f"lora_{i}"
        artifacts.append(Artifact(ft, 6.0, 1800.0, True, [model, cheap_tok], created_at=t))
        requests.append(Request(t, "home-fast", [model, cheap_tok], output=ft, declared_at=wave_start))
        t += 2400.0

    return nodes, artifacts, requests, durable


def build_cheap_shared_mid(seed, budget_scale=1.0):
    rng = random.Random(seed)
    nodes = [
        Node("home-fast", "home", gpu_speed=1.5, cpu_speed=1.2, cap_gb=45 * budget_scale),
        Node("org-nas", "org", gpu_speed=1.0, cpu_speed=1.0, cap_gb=100 * budget_scale),
    ]
    artifacts = [
        Artifact("raw", 10.0, 0.0, False, [], lifecycle="durable"),
        Artifact("raw_other", 10.0, 0.0, False, [], lifecycle="durable"),
    ]
    durable = {"raw": {"org-nas"}, "raw_other": {"org-nas"}}
    requests = []
    t = 0.0
    wave_start = 0.0

    mid = "shared_mid"
    artifacts.append(Artifact(mid, 10.0, 600.0 * rng.uniform(0.9, 1.1), False, ["raw"], created_at=t))
    requests.append(Request(t, "home-fast", ["raw"], output=mid, declared_at=wave_start))
    t += 600.0

    for i in range(16):
        leaf = f"heavy_leaf_{i}"
        artifacts.append(Artifact(leaf, 10.0, 2400.0 * rng.uniform(0.85, 1.15), True, [mid], created_at=t))
        requests.append(Request(t, "home-fast", [mid], output=leaf, declared_at=wave_start))
        t += 1200.0
        other = f"other_big_{i}"
        artifacts.append(Artifact(other, 14.0, 2000.0, True, ["raw_other"], created_at=t))
        requests.append(Request(t, "home-fast", ["raw_other"], output=other, declared_at=wave_start))
        t += 1200.0

    return nodes, artifacts, requests, durable


def build_adhoc_reuse(seed, budget_scale=1.0):
    nodes, artifacts, requests, durable = build_iterative_ml(seed, budget_scale=budget_scale)
    for r in requests:
        r.declared_at = r.t
    return nodes, artifacts, requests, durable


WORKLOADS = {
    "iterative-ml": build_iterative_ml,
    "deep-chain": build_deep_chain,
    "fanout-dag": build_fanout_dag,
    "cheap-shared": build_cheap_shared_mid,
    "adhoc-reuse": build_adhoc_reuse,
    "phase-shift": build_phase_shift,
    "hetero-wan": build_hetero_wan,
}

POLICIES = ["kairo-lru", "static-cpb", "cumulative-cpb", "dag-naive", "dag-value", "gd-dag", "unlimited"]


def run_benchmark(workload, policies, budgets, seeds, wan_mbps, half_life_h):
    builder = WORKLOADS[workload]
    print(f"\n=== workload: {workload} (WAN {wan_mbps:g} Mbps, half-life {half_life_h:g}h, median of {seeds} seeds) ===")
    header = f"{'budget':>7} " + " ".join(f"{p:>18}" for p in policies)
    print(header)
    print("-" * len(header))
    for b in budgets:
        cells = []
        for p in policies:
            delays, recomps, wans = [], [], []
            for s in range(seeds):
                nodes, arts, reqs, dur = builder(s, budget_scale=b)
                sim = ClusterSim(nodes, wan_mbps, arts, reqs, dur, p, half_life_h=half_life_h).run()
                delays.append(sim.completion_delay_s / 3600.0)
                recomps.append(sim.recompute_s / 3600.0)
                wans.append(sim.wan_bytes / GB)
            md = statistics.median(delays)
            mr = statistics.median(recomps)
            mw = statistics.median(wans)
            cells.append(f"{md:5.1f}h({mr:4.1f}c,{mw:4.0f}G)")
        print(f"{b:>6.2f}x " + " ".join(f"{c:>18}" for c in cells))


def main():
    ap = argparse.ArgumentParser(description="Simulate dependency-graph data retention vs LRU policies")
    ap.add_argument("--workloads", nargs="+", default=list(WORKLOADS), choices=list(WORKLOADS))
    ap.add_argument("--policies", nargs="+", default=POLICIES, choices=POLICIES)
    ap.add_argument("--budgets", type=float, nargs="+", default=[0.7, 1.0, 1.4])
    ap.add_argument("--seeds", type=int, default=10)
    ap.add_argument("--wan-mbps", type=float, default=100.0)
    ap.add_argument("--half-life-h", type=float, default=24.0)
    args = ap.parse_args()
    print("Format: total_delay_h (recompute_compute_h, wan_transfer_GB)")
    for w in args.workloads:
        run_benchmark(w, args.policies, args.budgets, args.seeds, args.wan_mbps, args.half_life_h)


if __name__ == "__main__":
    main()
