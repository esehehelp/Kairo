#!/usr/bin/env bash
set -euo pipefail
check=${1:?usage: ci/check.sh CHECK}
cd "$(dirname "$0")/.."
if [ -z "${GITHUB_ACTIONS:-}" ]; then
  case "$(uname -s)" in
  MINGW* | MSYS* | CYGWIN*) export PATH="/c/Program Files/Go/bin:$HOME/.local/bin:$HOME/.cargo/bin:$PATH" ;;
  *) export PATH="/usr/local/go/bin:$PATH" ;;
  esac
fi
step() { printf '\n== %s\n' "$*"; }
pg_reachable() {
  local hostport
  hostport=$(printf '%s' "${KAIRO_TEST_PG:-postgres://kairo:kairo-test@127.0.0.1:55432/kairo}" | sed -E 's#^[a-z]+://[^@]*@([^/?]+).*#\1#')
  (exec 3<>"/dev/tcp/${hostport%:*}/${hostport##*:}") 2>/dev/null
}
pg_version=17.12.0
pg_sha256=7a8951dc117490f2d4161600836c8b1055306aff86e0a472aad55457651e5cbd
start_pg() {
  pg_reachable && return 0
  local cache=${KAIRO_CACHE_DIR:?start-pg needs KAIRO_CACHE_DIR} scratch=${KAIRO_SCRATCH:?start-pg needs KAIRO_SCRATCH}
  local pg=$cache/pg-$pg_version
  if [ ! -e "$pg/.complete" ]; then
    step "fetch PostgreSQL $pg_version"
    find "$cache" -maxdepth 1 -name "pg-$pg_version.partial.*" -mmin +60 -exec rm -rf {} + 2>/dev/null || true
    local tmp=$pg.partial.$$
    local jar=$tmp.jar
    rm -rf "$tmp" "$jar"
    mkdir -p "$tmp"
    curl -fsSL -o "$jar" "https://repo1.maven.org/maven2/io/zonky/test/postgres/embedded-postgres-binaries-linux-amd64/$pg_version/embedded-postgres-binaries-linux-amd64-$pg_version.jar"
    echo "$pg_sha256  $jar" | sha256sum -c - >/dev/null
    python3 - "$jar" "$tmp" <<'PY'
import lzma, sys, tarfile, zipfile
jar = zipfile.ZipFile(sys.argv[1])
name = next(n for n in jar.namelist() if n.endswith(".txz"))
with tarfile.open(fileobj=lzma.open(jar.open(name)), mode="r|") as archive:
    archive.extractall(sys.argv[2])
PY
    rm -f "$jar"
    touch "$tmp/.complete"
    mv -T "$tmp" "$pg" 2>/dev/null || rm -rf "$tmp"
  fi
  step "start PostgreSQL $pg_version"
  local data=$scratch/pgdata
  mkdir -p "$data"
  if [ "$(id -u)" = 0 ]; then
    chown 65534:65534 "$data"
    as_nobody() { setpriv --reuid=65534 --regid=65534 --clear-groups "$@"; }
  else
    as_nobody() { "$@"; }
  fi
  chmod 700 "$data"
  as_nobody "$pg/bin/initdb" -D "$data" -U kairo --auth=trust -E UTF8 >/dev/null
  echo "CREATE DATABASE kairo;" | as_nobody "$pg/bin/postgres" --single -D "$data" postgres >/dev/null
  as_nobody "$pg/bin/pg_ctl" -D "$data" -l "$data/server.log" -w start \
    -o "-p 55432 -k /tmp -c listen_addresses=127.0.0.1 -c max_connections=300 -c fsync=off -c synchronous_commit=off -c full_page_writes=off" >/dev/null
}
need_pg() {
  if ! pg_reachable; then
    echo "PostgreSQL for the store tests is not reachable (KAIRO_TEST_PG or 127.0.0.1:55432)" >&2
    exit 2
  fi
}
go_modules() {
  local cache
  cache=$(go env GOMODCACHE)
  local mark=$cache/.kairo-ci-verified-$(sha256sum go.sum | cut -c1-16) lock=$cache/.kairo-ci-download waited=0 status=0
  [ -e "$mark" ] && return 0
  mkdir -p "$cache"
  until mkdir "$lock" 2>/dev/null; do
    [ -e "$mark" ] && return 0
    if [ "$waited" -ge 900 ]; then
      echo "kairo-ci: $lock held for 15 minutes: taken over" >&2
      break
    fi
    sleep 2
    waited=$((waited + 2))
  done
  step "go mod download"
  go mod download || status=$?
  if [ "$status" = 0 ] && ! go mod verify >/dev/null; then
    step "empty the module cache (go mod verify failed), go mod download"
    find "$cache" -mindepth 1 -maxdepth 1 ! -name .kairo-ci-download -exec chmod -R u+w {} + -exec rm -rf {} + || status=$?
    [ "$status" = 0 ] && { go mod download && go mod verify >/dev/null || status=$?; }
  fi
  [ "$status" = 0 ] && touch "$mark"
  rmdir "$lock" 2>/dev/null || true
  return "$status"
}
step "kairo-ci $check on $(hostname) ($( (go version 2>/dev/null || echo no-go) | cut -d' ' -f3-))"
case "$check" in
start-pg)
  start_pg
  ;;
linux)
  step gofmt
  unformatted=$(gofmt -l .)
  if [ -n "$unformatted" ]; then
    echo "not gofmt-formatted:" >&2
    echo "$unformatted" >&2
    exit 1
  fi
  go_modules
  step "go vet (linux)"
  go vet ./...
  step "go vet (windows)"
  GOOS=windows go vet ./...
  need_pg
  step "go test"
  go test -count=1 ./...
  ;;
linux-race)
  need_pg
  go_modules
  step "go test -race"
  go test -race -count=1 -p 2 ./...
  ;;
linux-root)
  [ "$(id -u)" = 0 ] || { echo "linux-root runs as root" >&2; exit 2; }
  go_modules
  step "go test as root (executor, process identity, provider, fabric)"
  go test -count=1 ./internal/executor/ ./internal/processidentity/ ./internal/provider/ ./internal/fabric/
  ;;
windows)
  go_modules
  step "go vet"
  go vet ./...
  need_pg
  step "go test"
  go test -count=1 ./...
  ;;
sdk-python)
  step "pytest (Python SDK)"
  uv run --project sdk/python pytest -q
  ;;
sdk-rust)
  step "cargo test (Rust SDK)"
  cargo test --manifest-path sdk/rust/Cargo.toml
  cargo test --manifest-path sdk/rust/Cargo.toml --all-features
  ;;
*)
  echo "unknown check $check" >&2
  exit 2
  ;;
esac
step "kairo-ci $check passed"
