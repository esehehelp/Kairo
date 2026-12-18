#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
. ops/site.sh
sha=${1:?usage: ops/replace-linux-agents.sh SHA NODE...}
shift
binary=$(build_of "$sha" linux)
[ -f "$binary" ] || { echo "$binary is missing (bash ops/build.sh at $sha)" >&2; exit 1; }
want=$(sha256sum "$binary" | cut -d' ' -f1)

holders() {
  kairo resource status --json | python -c '
import json, sys
n = sys.argv[1]
ids = set()
seen = False
for r in json.load(sys.stdin)["resources"]:
    if r.get("node_id") == n:
        seen = True
        for h in r.get("holders") or []:
            if h:
                ids.add(h.get("execution_id") or str(h))
if not seen:
    sys.exit("no resources of node " + n)
print("\n".join(sorted(ids)))' "$1"
}
fresh() {
  kairo resource status --json | python -c '
import json, sys
n, limit = sys.argv[1], float(sys.argv[2])
print(any(r.get("node_id") == n and (r.get("observation_age_seconds") or 1e9) < limit for r in json.load(sys.stdin)["resources"]))' "$1" "$2"
}

for n in "$@"; do
  send "$n" "$binary"
  on "$n" "test \"\$(sha256sum bin/kairo.new | cut -d' ' -f1)\" = $want && chmod 755 bin/kairo.new && bin/kairo.new version | head -1"
  if ! held=$(holders "$n"); then
    if [ "${ADOPT:-}" != 1 ]; then say "refused: the leases of $n not read"; exit 1; fi
    say "the leases of $n not read; the new agent adopts whatever runs there"
    held=
  fi
  if [ -n "$held" ] && [ "${ADOPT:-}" != 1 ]; then say "refused: $n holds leases ($(echo $held))"; exit 1; fi
  if [ -n "$held" ]; then say "$n holds leases ($(echo $held)); adopted by the new agent"; fi
  start=$(date +%s)
  on "$n" "set -e; systemctl stop kairo-agent; test -e bin/kairo.before-$sha || cp -a bin/kairo bin/kairo.before-$sha; mv bin/kairo.new bin/kairo; systemctl start kairo-agent; systemctl is-active kairo-agent; bin/kairo version | head -1"
  say "agent $n replaced by $sha (old: bin/kairo.before-$sha)"
  pruned=$(on "$n" "ls -1t bin/kairo.before-* 2>/dev/null | tail -n +11 | while read -r old; do rm -f -- \"\$old\" && echo \"\$old\"; done | wc -l")
  say "agent $n: $pruned older binaries removed (the newest 10 bin/kairo.before-* kept)"
  ok=False
  for _ in $(seq 1 24); do
    sleep 5
    ok=$(fresh "$n" $(($(date +%s) - start)))
    [ "$ok" = True ] && break
  done
  if [ "$ok" != True ]; then say "$n has not reported within 2 min (journalctl -u kairo-agent)"; exit 1; fi
  say "$n reporting"
done
if behind=$(kairo resource status --json | python -c '
import json, sys
body = json.load(sys.stdin)
if "nodes" not in body:
    sys.exit("the daemon lists no builds of its nodes")
want = sys.argv[1][:12]
print(", ".join("%s (%s)" % (n["node_id"], n.get("build") or "build unknown") for n in body["nodes"] if not (n.get("build") or "").startswith(want) or (n.get("build") or "").endswith("-dirty")))' "$sha"); then
  if [ -n "$behind" ]; then say "live nodes not on $sha: $behind"; else say "every live node runs $sha"; fi
else
  say "the builds of the live nodes not read"
fi
