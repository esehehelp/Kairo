#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
rev=HEAD
wait=
for arg in "$@"; do
  case "$arg" in
  --wait) wait=1 ;;
  -*) echo "unknown flag $arg" >&2; exit 2 ;;
  *) rev=$arg ;;
  esac
done
. ops/site.sh
sha=$(git rev-parse --short=12 "$rev^{commit}")
work=$kairo_state/ci
mkdir -p "$work/src"
tar=$work/src/$sha.tar
git -c core.autocrlf=false -c core.eol=lf archive --format=tar -o "$tar" "$sha"
echo "kairo-ci $sha: $(git log -1 --format=%s "$sha")"

tree=$work/tree/$sha
rm -rf "$tree"
mkdir -p "$tree"
tar -xf "$tar" -C "$tree"
paths=$(git ls-tree --name-only "$sha" | sed 's/.*/"&"/' | paste -sd, -)

spec=$work/spec
mkdir -p "$spec"
lock=$work/spec.lock
waited=0
until mkdir "$lock" 2>/dev/null; do
  if [ "$waited" -ge 1800 ]; then echo "kairo-ci: $lock held for 30 minutes: taken over" >&2; break; fi
  sleep 5; waited=$((waited + 5))
done
trap 'rmdir "$lock" 2>/dev/null || true' EXIT
generated=$work/kairo-ci-$sha.toml
sed -e "s/@SHA@/$sha/g" -e "s|@TREE@|../tree/$sha|g" -e "s|@PATHS@|$paths|g" ci/tasks.toml.in > "$generated"
awk -v project="$spec/kairo_project.toml" -v tasks="$spec/kairo_task.toml" 'BEGIN { out = project } /^\[\[tasks\]\]/ { out = tasks } { print > out }' "$generated"
rm -f "$generated"
kairo project apply "$spec"
rmdir "$lock" 2>/dev/null || true
rm -rf "$tree"
if [ -z "$wait" ]; then
  echo "declared; follow with: kairo task list kairo-ci | grep $sha"
  exit 0
fi
status=0
kairo task wait kairo-ci --match "$sha-" --timeout 3h || status=$?
kairo task list kairo-ci 2>/dev/null | grep -E "TASK|$sha-" || true
exit $status
