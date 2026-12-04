#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
. ops/site.sh
standby=${KAIRO_STANDBY_HOST:?site.env: KAIRO_STANDBY_HOST, the host of the control plane standby}
standby_db=${KAIRO_STANDBY_DB_VMID:?site.env: KAIRO_STANDBY_DB_VMID}
standby_daemon=${KAIRO_STANDBY_DAEMON_VMID:?site.env: KAIRO_STANDBY_DAEMON_VMID}
daemon_ip=${KAIRO_DAEMON_IP:?site.env: KAIRO_DAEMON_IP}
primary=$KAIRO_PVE_HOST
reach() { ssh -n -o BatchMode=yes -o ConnectTimeout=10 "$@"; }

status() {
  echo "primary $primary (daemon $KAIRO_DAEMON_VMID, database $KAIRO_DB_VMID):"
  if ! reach "$primary" true 2>/dev/null; then
    echo "  does not answer"
  else
    ssh -o BatchMode=yes -o ConnectTimeout=10 "$primary" bash -s <<EOF || true
echo "  daemon \$(pct status $KAIRO_DAEMON_VMID | awk '{print \$2}'), database \$(pct status $KAIRO_DB_VMID | awk '{print \$2}')"
pct exec $KAIRO_DB_VMID -- su postgres -c "psql -X -A -t -F ' ' -c \"select '  replica', client_addr, state, coalesce(replay_lag::text, '-'), pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)) || ' behind' from pg_stat_replication\" -c \"select '  slot', slot_name, case when active then 'active' else 'inactive' end, wal_status from pg_replication_slots\""
echo "  last copy of the daemon's files: \$(cat /run/kairo-standby-sync.at 2>/dev/null || echo never), timer \$(systemctl is-active kairo-standby-sync.timer)"
EOF
  fi
  echo "standby $standby (daemon $standby_daemon, database $standby_db):"
  ssh -o BatchMode=yes -o ConnectTimeout=10 "$standby" bash -s <<EOF
echo "  daemon \$(pct status $standby_daemon | awk '{print \$2}'), database \$(pct status $standby_db | awk '{print \$2}')"
pct exec $standby_db -- su postgres -c "psql -X -A -t -F ' ' -c \"select '  recovering', pg_is_in_recovery(), 'replayed', coalesce(pg_last_xact_replay_timestamp()::text, '-')\"" 2>/dev/null
echo "  daemon files copied at \$(cat /srv/kairo-standby/synced-at 2>/dev/null || echo never)"
EOF
}

failover() {
  if [ "${1:-}" != "--confirm" ]; then
    echo "usage: ops/standby.sh failover --confirm" >&2
    echo "stops the control plane on $primary if it answers (and keeps it from starting at boot), promotes the database on $standby and starts its daemon as $daemon_ip" >&2
    exit 2
  fi
  if reach "$primary" true 2>/dev/null; then
    say "failover: stopping the control plane on $primary"
    reach "$primary" "pct set $KAIRO_DAEMON_VMID --onboot 0; pct set $KAIRO_DB_VMID --onboot 0; systemctl disable --now kairo-standby-sync.timer; pct stop $KAIRO_DAEMON_VMID; pct shutdown $KAIRO_DB_VMID --timeout 60 || pct stop $KAIRO_DB_VMID"
  else
    say "failover: $primary does not answer; when it is back, LXC $KAIRO_DB_VMID there is no longer the database (do not start it), and LXC $KAIRO_DAEMON_VMID refuses to start while $daemon_ip answers"
  fi
  say "failover: promoting the database on $standby"
  ssh -o BatchMode=yes -o ConnectTimeout=10 "$standby" bash -s <<EOF
set -e
pct exec $standby_db -- su postgres -c "pg_ctlcluster 17 main promote"
for i in \$(seq 1 60); do
  [ "\$(pct exec $standby_db -- su postgres -c "psql -X -A -t -c 'select pg_is_in_recovery()'")" = f ] && break
  sleep 1
done
[ "\$(pct exec $standby_db -- su postgres -c "psql -X -A -t -c 'select pg_is_in_recovery()'")" = f ]
pct set $standby_daemon --onboot 1
pct start $standby_daemon
EOF
  for i in $(seq 1 60); do
    if kairo store status >/dev/null 2>&1; then
      say "failover: the daemon on $standby answers as $daemon_ip"
      echo "now in $site_env: KAIRO_PVE_HOST=$standby KAIRO_DAEMON_VMID=$standby_daemon KAIRO_DB_VMID=$standby_db (ops scripts then act on the new primary)"
      return 0
    fi
    sleep 5
  done
  say "failover: the daemon on $standby did not answer within 5 minutes"
  exit 1
}

case ${1:-} in
status) status ;;
failover) shift; failover "$@" ;;
*) echo "usage: ops/standby.sh status | failover --confirm" >&2; exit 2 ;;
esac
