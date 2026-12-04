import bisect
import heapq
import math

HOLD_LIMIT = 48
EPS = 1e-6
INF = math.inf


class Policy:
    def __init__(self, name, order="kairo", place="kairo", estimates="history", hold=True, relaxed=False):
        self.name, self.order, self.place, self.estimates = name, order, place, estimates
        self.hold, self.relaxed = hold, relaxed


class Profile:
    def __init__(self, cap, items):
        self.cap = cap
        self.items = list(items)

    def add(self, a, b, g, c, r):
        self.items.append((a, b, g, c, r))

    def usage_at(self, t):
        g = c = r = 0
        for (a, b, ig, ic, ir) in self.items:
            if a <= t + EPS and t < b - EPS:
                g += ig
                c += ic
                r += ir
        return g, c, r

    def fits(self, g, c, r, t0, t1):
        cg, cc, cr = self.cap
        if g > cg or c > cc or r > cr:
            return False
        points = [t0]
        for (a, b, _, _, _) in self.items:
            if t0 < a < t1:
                points.append(a)
        for t in points:
            ug, uc, ur = self.usage_at(t)
            if cg - ug < g or cc - uc < c or cr - ur < r:
                return False
        return True

    def ends_after(self, base):
        return sorted({b for (a, b, _, _, _) in self.items if b > base and b < INF})


class SJob:
    pass


class Sim:
    def __init__(self, m, policy, power):
        self.m, self.p, self.power = m, policy, power
        self.hosts = m["hosts"]
        self.speed = m["gpu_speed"]
        self.names = sorted(self.hosts)
        self.gsteps = {}
        for h in self.names:
            host = self.hosts[h]
            steps = getattr(host, "gsteps", None) or []
            self.gsteps[h] = ([g[0] for g in steps], steps)
        self.jobs = []
        index = {}
        for j in m["jobs"]:
            if j.persistent:
                continue
            s = SJob()
            s.j, s.preds, s.succs, s.state = j, [], [], "future"
            s.start = s.end = s.release = None
            s.alloc = None
            s.model = None
            s.energy_used = 0.0
            s.cls = 1 if j.bench else 0
            s.blocked = j.blocked
            s.blocked_starts = [b[0] for b in j.blocked]
            s.parts = []
            for part in j.parts:
                hs = part.hosts_relaxed if policy.relaxed else part.hosts
                ok = [h for h in hs if self.capable(part, h)]
                if not ok and j.host in self.hosts:
                    ok = [j.host]
                if not ok:
                    ok = [n for n in self.names if self.capable(part, n)] or [self.names[0]]
                cpu = min(part.cpu, min(self.hosts[h].cpu for h in ok))
                ram = min(part.ram, min(self.hosts[h].ram for h in ok))
                gpu = min(part.gpu, min(self.hosts[h].gpus for h in ok)) if part.gpu else 0
                s.parts.append((gpu, cpu, ram, ok, part.gpu_mem if gpu else 0))
            s.options = sorted({h for part in s.parts for h in part[3]})
            s.seq = len(self.jobs)
            s.dmin_pass = -1
            index[j.id] = s
            self.jobs.append(s)
        for s in self.jobs:
            s.outside = []
            for p in s.j.preds:
                ps = index.get(p.id)
                if ps is not None:
                    s.preds.append(ps)
                    ps.succs.append(s)
                elif p.end:
                    s.outside.append(p.end)
        for s in reversed(self.topo()):
            s.desc = len(s.succs) + sum(x.desc for x in s.succs)
        self.pseudo = {}
        for h in self.names:
            host = self.hosts[h]
            items = []
            steps = getattr(host, "steps", None) or [(host.start, INF, host.cpu, host.ram)]
            items.append((-INF, steps[0][0], 0, host.cpu, host.ram))
            for (a, b, cpu, ram) in steps:
                if cpu < host.cpu or ram < host.ram:
                    items.append((a, b, 0, host.cpu - cpu, host.ram - ram))
            if host.gpus:
                starts, gs = self.gsteps[h]
                first = gs[0][0] if gs else INF
                items.append((-INF, first, host.gpus, 0, 0))
                for (a, b, n, _, _) in gs:
                    if n < host.gpus:
                        items.append((a, b, host.gpus - n, 0, 0))
            self.pseudo[h] = items
        for s in self.jobs:
            if policy.estimates == "exact":
                s.est = None
            else:
                s.est = s.j.est_rem

    def topo(self):
        indeg = {id(s): len(s.preds) for s in self.jobs}
        queue = [s for s in self.jobs if not s.preds]
        out = []
        while queue:
            s = queue.pop()
            out.append(s)
            for x in s.succs:
                indeg[id(x)] -= 1
                if indeg[id(x)] == 0:
                    queue.append(x)
        seen = {id(s) for s in out}
        out.extend(s for s in self.jobs if id(s) not in seen)
        return out

    def capable(self, part, h):
        host = self.hosts[h]
        if part.gpu and (host.gpus < part.gpu or (part.gpu_mem and part.gpu_mem > host.gpu_mem)):
            return False
        return True

    def gstep_at(self, h, t):
        starts, steps = self.gsteps[h]
        i = bisect.bisect_right(starts, t + EPS) - 1
        if i < 0:
            return None
        step = steps[i]
        return step if t < step[1] else None

    def model_at(self, h, t):
        step = self.gstep_at(h, t)
        return step[3] if step and step[2] > 0 else None

    def dur_at(self, s, h, t):
        j = s.j
        if not j.gpu or not j.gpu_model:
            return j.work
        model = self.model_at(h, t)
        if model is None or model not in self.speed or j.gpu_model not in self.speed:
            return j.work
        return j.work * self.speed[j.gpu_model] / self.speed[model]

    def watts(self, s, model):
        j = s.j
        avg = self.power["active"]
        own = j.joules / j.covered if j.covered > 60 else None
        if own is None:
            return avg.get(model, avg.get(j.gpu_model, 0.0))
        if j.gpu_model in avg and model in avg and avg[j.gpu_model] > 0:
            return own * avg[model] / avg[j.gpu_model]
        return own

    def energy_at(self, s, h, t):
        if not s.j.gpu:
            return 0.0
        model = self.model_at(h, t) or s.j.gpu_model
        return self.watts(s, model) * s.j.gpu * self.dur_at(s, h, t)

    def gpu_ok(self, part, h, t):
        if not part[0]:
            return True
        step = self.gstep_at(h, t)
        if not step or step[2] < part[0]:
            return False
        return not part[4] or step[4] >= part[4]

    def blocked_until(self, s, t):
        i = bisect.bisect_right(s.blocked_starts, t + EPS) - 1
        if i >= 0 and s.blocked[i][1] > t + EPS:
            return s.blocked[i][1]
        return None

    def release_of(self, s):
        j = s.j
        ends = [p.end for p in s.preds] + s.outside
        if ends:
            return max(j.floor, max(ends) + j.gap)
        if j.preds:
            return max(j.floor, j.submitted)
        return j.floor

    def run(self):
        self.events, self.seq = [], 0
        self.used = {h: [0, 0, 0] for h in self.names}
        self.running = set()
        self.ready = set()
        self.wakes = set()
        self.passes = 0
        for h in self.names:
            for item in self.pseudo[h]:
                for t in item[:2]:
                    if math.isfinite(t):
                        self.push(t, "wake", None)
        for s in self.jobs:
            s.pending = len(s.preds)
            if not s.preds:
                s.release = self.release_of(s)
                self.push(s.release, "release", s)
        while self.events:
            now = self.events[0][0]
            while self.events and self.events[0][0] <= now + EPS:
                _, _, kind, s = heapq.heappop(self.events)
                if kind == "release":
                    s.state = "ready"
                    self.ready.add(s)
                elif kind == "finish" and s.state == "running":
                    self.finish(s, now)
            self.plan(now)
        return self

    def push(self, t, kind, s):
        self.seq += 1
        heapq.heappush(self.events, (t, self.seq, kind, s))

    def wake(self, t, now):
        if t is None or not math.isfinite(t) or t <= now + EPS:
            return
        key = round(t, 2)
        if key not in self.wakes:
            self.wakes.add(key)
            self.push(t, "wake", None)

    def finish(self, s, now):
        s.state, s.end = "done", now
        self.running.discard(s)
        for (h, g, c, r) in s.alloc:
            u = self.used[h]
            u[0] -= g
            u[1] -= c
            u[2] -= r
        for x in s.succs:
            x.pending -= 1
            if x.pending == 0:
                x.release = max(self.release_of(x), now)
                self.push(x.release, "release", x)

    def believed_end(self, s, now):
        if self.p.estimates == "exact":
            return s.true_end
        if s.est is None:
            return INF
        elapsed = now - s.start
        if elapsed < s.est:
            return s.start + s.est
        return now + max(s.j.done_before + elapsed, 60.0)

    def plan_duration(self, s, h, t):
        if self.p.estimates == "exact":
            return self.dur_at(s, h, t)
        if s.est is None:
            return 3600.0
        return s.est

    def dmin(self, s, now):
        if s.dmin_pass != self.passes:
            s.dmin_now = min(self.dur_at(s, h, now) for h in s.options)
            s.dmin_pass = self.passes
        return s.dmin_now

    def order_key(self, s, now):
        o = self.p.order
        if o == "kairo":
            run = 3600.0 if (self.p.estimates != "exact" and s.est is None) else (
                self.dmin(s, now) if self.p.estimates == "exact" else s.est)
            return (s.cls, s.release + run, s.release, s.seq)
        if o == "fifo":
            return (s.cls, s.release, s.seq)
        if o == "spt":
            return (self.dmin(s, now), s.release, s.seq)
        if o == "wspt":
            return (self.dmin(s, now) / (1.0 + s.desc), s.release, s.seq)
        raise ValueError(o)

    def place_key(self, s, h, part, t):
        u = self.used[h]
        host = self.hosts[h]
        rank = (host.gpus - u[0] - part[0], -(host.cpu - u[1] - part[1]) / max(1, host.cpu), h)
        if self.p.place == "kairo":
            return (t,) + rank
        if self.p.place == "eft":
            return (t + self.dur_at(s, h, t),) + rank
        if self.p.place == "energy":
            return (self.energy_at(s, h, t), t + self.dur_at(s, h, t)) + rank
        raise ValueError(self.p.place)

    def plan(self, now):
        self.passes += 1
        if not self.ready:
            return
        prof = {}
        for h in self.names:
            host = self.hosts[h]
            prof[h] = Profile((host.gpus, host.cpu, host.ram), self.pseudo[h])
        for x in self.running:
            end = self.believed_end(x, now)
            for (h, g, c, r) in x.alloc:
                prof[h].add(now, max(end, now + 1.0), g, c, r)
        cands = []
        for s in self.ready:
            until = self.blocked_until(s, now)
            if until is not None:
                self.wake(until, now)
                continue
            cands.append(s)
        cands.sort(key=lambda s: self.order_key(s, now))
        holds = 0
        for s in cands:
            chosen = self.assign(s, now, prof, now)
            if chosen is not None:
                self.start(s, now, chosen, prof)
                continue
            if not self.p.hold or holds >= HOLD_LIMIT:
                continue
            plan = self.assign_later(s, now, prof)
            if plan is None:
                continue
            t, chosen = plan
            for (h, g, c, r) in chosen:
                prof[h].add(t, t + self.plan_duration(s, h, t), g, c, r)
            holds += 1
        if self.p.estimates != "exact" and self.ready:
            nxt = INF
            for x in self.running:
                e = self.believed_end(x, now)
                if e > now + EPS:
                    nxt = min(nxt, e)
            self.wake(nxt, now)

    def part_fits(self, s, part, h, prof, t):
        if not self.gpu_ok(part, h, t):
            return False
        return prof[h].fits(part[0], part[1], part[2], t, t + self.plan_duration(s, h, t))

    def assign(self, s, now, prof, t):
        parts = s.parts
        if len(parts) == 1:
            part = parts[0]
            best, key = None, None
            for h in part[3]:
                if self.part_fits(s, part, h, prof, t):
                    k = self.place_key(s, h, part, t)
                    if key is None or k < key:
                        best, key = h, k
            return [(best, part[0], part[1], part[2])] if best else None
        order = sorted(range(len(parts)), key=lambda i: len(parts[i][3]))
        chosen = {}

        def walk(k, used):
            if k == len(order):
                return True
            part = parts[order[k]]
            opts = [h for h in part[3] if h not in used and self.part_fits(s, part, h, prof, t)]
            opts.sort(key=lambda h: self.place_key(s, h, part, t))
            for h in opts:
                chosen[order[k]] = h
                if walk(k + 1, used | {h}):
                    return True
            return False

        if not walk(0, frozenset()):
            return None
        return [(chosen[i], parts[i][0], parts[i][1], parts[i][2]) for i in range(len(parts))]

    def earliest(self, s, part, h, prof, now):
        cands = [now] + prof[h].ends_after(now)
        for t in cands:
            if self.part_fits(s, part, h, prof, t):
                return t
        return INF

    def assign_later(self, s, now, prof):
        if len(s.parts) == 1:
            part = s.parts[0]
            best, key = None, None
            for h in part[3]:
                t = self.earliest(s, part, h, prof, now)
                if not math.isfinite(t):
                    continue
                k = self.place_key(s, h, part, t)
                if key is None or k < key:
                    best, key = (t, [(h, part[0], part[1], part[2])]), k
            return best
        times = set()
        for part in s.parts:
            for h in part[3]:
                times.add(self.earliest(s, part, h, prof, now))
        for t in sorted(x for x in times if math.isfinite(x)):
            chosen = self.assign(s, now, prof, t)
            if chosen:
                return t, chosen
        return None

    def start(self, s, now, chosen, prof):
        self.ready.discard(s)
        s.state, s.start, s.alloc = "running", now, chosen
        dur = max(self.dur_at(s, h, now) for (h, _, _, _) in chosen)
        s.true_end = now + dur
        s.host = chosen[0][0]
        gpu_host = next((h for (h, g, _, _) in chosen if g), None)
        s.model = self.model_at(gpu_host, now) if gpu_host else None
        s.energy_used = (self.watts(s, s.model or s.j.gpu_model) * s.j.gpu * dur) if s.j.gpu else 0.0
        for (h, g, c, r) in chosen:
            u = self.used[h]
            u[0] += g
            u[1] += c
            u[2] += r
        self.running.add(s)
        end = self.believed_end(s, now)
        for (h, g, c, r) in chosen:
            prof[h].add(now, max(end, now + 1.0), g, c, r)
        self.push(now + dur, "finish", s)
