upath() { if command -v cygpath >/dev/null 2>&1; then cygpath -u "$1"; else printf '%s\n' "$1"; fi; }
if [ -n "${KAIRO_CONFIG_DIR:-}" ]; then
  kairo_config=$KAIRO_CONFIG_DIR
elif [ -n "${APPDATA:-}" ]; then
  kairo_config=$(upath "$APPDATA")/kairo
else
  kairo_config=${XDG_CONFIG_HOME:-$HOME/.config}/kairo
fi
if [ -n "${KAIRO_STATE_DIR:-}" ]; then
  kairo_state=$KAIRO_STATE_DIR
elif [ -n "${LOCALAPPDATA:-}" ]; then
  kairo_state=$(upath "$LOCALAPPDATA")/kairo
else
  kairo_state=${XDG_STATE_HOME:-$HOME/.local/state}/kairo
fi
site_env=$kairo_config/site.env
[ -f "$site_env" ] || { echo "$site_env is missing (README: Operating an installation)" >&2; exit 2; }
. "$site_env"

route_of() {
  local entry
  for entry in ${KAIRO_NODES:-}; do
    if [ "${entry%%=*}" = "$1" ]; then
      printf '%s\n' "${entry#*=}"
      return 0
    fi
  done
  echo "node $1 is not in KAIRO_NODES ($site_env)" >&2
  return 1
}

on() {
  local route
  route=$(route_of "$1") || return 1
  case $route in
  ssh:*) ssh -n -o BatchMode=yes "${route#ssh:}" "cd /srv/kairo && $2" ;;
  pct:*)
    local rest=${route#pct:}
    ssh -n -o BatchMode=yes "${rest%:*}" "pct exec ${rest##*:} -- bash -c $(printf '%q' "cd /srv/kairo && $2")"
    ;;
  esac
}

send() {
  local route
  route=$(route_of "$1") || return 1
  case $route in
  ssh:*) scp -q -o BatchMode=yes "$2" "${route#ssh:}:/srv/kairo/bin/kairo.new" ;;
  pct:*)
    local rest=${route#pct:}
    scp -q -o BatchMode=yes "$2" "${rest%:*}:/tmp/kairo-agent.new" &&
      ssh -n -o BatchMode=yes "${rest%:*}" "pct push ${rest##*:} /tmp/kairo-agent.new /srv/kairo/bin/kairo.new && rm /tmp/kairo-agent.new"
    ;;
  esac
}

pve() { ssh -n -o BatchMode=yes "$KAIRO_PVE_HOST" "$1"; }

build_of() {
  case $2 in
  windows) printf '%s\n' "$kairo_state/builds/kairo-$1.exe" ;;
  linux) printf '%s\n' "$kairo_state/builds/kairo-$1-linux" ;;
  linux-controller) printf '%s\n' "$kairo_state/builds/kairo-controller-$1-linux" ;;
  esac
}

say() { echo "$(date -Iseconds) $*" | tee -a "$kairo_state/logs/ops.log"; }
mkdir -p "$kairo_state/logs" "$kairo_state/builds"
