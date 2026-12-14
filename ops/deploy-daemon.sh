#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
. ops/site.sh
sha=${1:?usage: ops/deploy-daemon.sh SHA NAME}
name=${2:?usage: ops/deploy-daemon.sh SHA NAME}
case $name in *[!a-z0-9-]* | "") echo "NAME is letters, digits and -" >&2; exit 1 ;; esac
win=$(build_of "$sha" windows)
linux=$(build_of "$sha" linux)
for built in "$win" "$linux"; do
  [ -f "$built" ] || { echo "$built is missing (bash ops/build.sh at $sha)" >&2; exit 1; }
done
version=$("$win" version 2>/dev/null | head -1 | awk '{print $3}' || true)
case $version in "$sha"*) ;; *) echo "$win is $version, not $sha (bash ops/build.sh)" >&2; exit 1 ;; esac
dumps=${KAIRO_DB_DUMP_DIR:?site.env: KAIRO_DB_DUMP_DIR, a directory on $KAIRO_PVE_HOST for the dumps (not in the database container)}
keep=${KAIRO_DB_DUMP_KEEP:-5}
days=${KAIRO_DB_DUMP_DAYS:-14}
case $keep in *[!0-9]* | "" | 0) echo "site.env: KAIRO_DB_DUMP_KEEP is a whole number of at least 1, not $keep" >&2; exit 1 ;; esac
case $days in *[!0-9]* | "") echo "site.env: KAIRO_DB_DUMP_DAYS is a whole number, not $days" >&2; exit 1 ;; esac
keep_bins=${KAIRO_DAEMON_BIN_KEEP:-10}
case $keep_bins in *[!0-9]* | "" | 0) echo "site.env: KAIRO_DAEMON_BIN_KEEP is a whole number of at least 1, not $keep_bins" >&2; exit 1 ;; esac
dump=$dumps/kairo-before-$name-$(date +%Y%m%d-%H%M%S).dump
dumpfns=$(tr -d '\r' < ops/dumps.sh)
pve "$dumpfns
set -e
install -d -m 0700 $dumps
dumps_room $dumps
pct exec $KAIRO_DB_VMID -- su postgres -c \"pg_dump -Fc -d kairo\" > $dump.part || { rm -f $dump.part; exit 1; }
test -s $dump.part || { rm -f $dump.part; exit 1; }
mv $dump.part $dump
ls -la $dump"
pruned=$(pve "$dumpfns
set -e
dumps_prune $dumps $keep $days")
say "$KAIRO_PVE_HOST: $pruned"
scp -q -o BatchMode=yes "$linux" "$KAIRO_PVE_HOST:/tmp/kairo-$name"
pve "set -e
pct push $KAIRO_DAEMON_VMID /tmp/kairo-$name /srv/kairo/bin/kairo.new
rm /tmp/kairo-$name
pct exec $KAIRO_DAEMON_VMID -- bash -c 'set -e; cd /srv/kairo/bin; chmod 755 kairo.new; ./kairo.new version | head -1; test -e kairo.before-$name || cp -a kairo kairo.before-$name'"
snapshots_running() {
  pve "pct exec $KAIRO_DB_VMID -- su postgres -c \"psql -d kairo -XAt -c \\\"SELECT count(*) FROM execution_requests e JOIN orchestration_task_executions o ON o.execution_id=e.id JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id WHERE t.queue_name='control-snapshot' AND e.state IN('authorized','started')\\\"\""
}
for i in $(seq 1 36); do
  running=$(snapshots_running) || break
  [ "$running" = 0 ] && break
  [ "$i" = 1 ] && say "a control snapshot is being sent by the daemon; waiting up to 3 minutes for it before the restart"
  [ "$i" = 36 ] && say "the control snapshot still runs after 3 minutes; restarting anyway (it is taken again next hour)"
  sleep 5
done
pve "set -e
pct exec $KAIRO_DAEMON_VMID -- bash -c 'set -e; cd /srv/kairo/bin; mv kairo.new kairo; systemctl restart kairo-daemon; sleep 6; systemctl is-active kairo-daemon; journalctl -u kairo-daemon --since -1min --no-pager | tail -12'"
say "daemon replaced by $sha (old: /srv/kairo/bin/kairo.before-$name)"
pruned=$(pve "pct exec $KAIRO_DAEMON_VMID -- bash -c 'cd /srv/kairo/bin && ls -1t kairo.before-* 2>/dev/null | tail -n +$((keep_bins + 1)) | while read -r old; do rm -f -- \"\$old\" && echo \"\$old\"; done | wc -l'")
say "$pruned older daemon binaries removed from /srv/kairo/bin (the newest $keep_bins kairo.before-* kept)"
cli=$(command -v kairo || true)
if [ -n "$cli" ]; then
  case $cli in *.exe) ;; *) [ -e "$cli.exe" ] && cli=$cli.exe ;; esac
  mv "$cli" "${cli%.exe}.old-$(date +%Y%m%d%H%M%S).exe"
  cp "$win" "$cli"
  ls -1t "${cli%.exe}".old-*.exe 2>/dev/null | tail -n +4 | while read -r old; do rm -f -- "$old"; done
fi
kairo version
