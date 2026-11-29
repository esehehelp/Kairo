#!/usr/bin/env bash
# Run Kairo's CI for one commit as Kairo tasks (project kairo-ci, ci/tasks.toml.in) on this installation's own nodes:
#   bash ci/kairo-ci.sh [REV] [--wait]
# The commit's tree goes to the checks as a code snapshot (made from the commit, not the working copy); the tasks are
# declared with kairo project apply, and with --wait the script waits for them and prints their states (exit 0 only
# when every check succeeded). A commit already declared is not declared again (the tasks are immutable); kairo task
# rerun kairo-ci ci <sha>-<check> runs one again.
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
# The site's settings (site.env) and the script's files are this operator machine's, outside the checkout (ops/site.sh).
# CI_LINUX_NODE and CI_LINUX_SITE: the CI node (one with a container executor: the checks run in images) and its site
# label.
. ops/site.sh
sha=$(git rev-parse --short=12 "$rev^{commit}")
work=$kairo_state/ci
mkdir -p "$work/src"
tar=$work/src/$sha.tar
# The tree as committed: no CRLF conversion (core.autocrlf), which would break the scripts and gofmt on Linux.
git -c core.autocrlf=false -c core.eol=lf archive --format=tar -o "$tar" "$sha"
echo "kairo-ci $sha: $(git log -1 --format=%s "$sha")"

# the Linux checks' code snapshot: the commit's tree, unpacked here for kairo project apply to pack
tree=$work/tree/$sha
rm -rf "$tree"
mkdir -p "$tree"
tar -xf "$tar" -C "$tree"
paths=$(git ls-tree --name-only "$sha" | sed 's/.*/"&"/' | paste -sd, -)

# The project is declared from one place (README: the files a project is declared from): $work/spec's
# kairo_project.toml (what comes before the first [[tasks]] of the template: this commit's tree as its source) and
# kairo_task.toml (this commit's checks; earlier commits' stay declared in the daemon).
spec=$work/spec
mkdir -p "$spec"
# one run at a time writes and applies the pair (two at once could apply one commit's checks with the other's tree);
# a lock left by a run killed meanwhile is taken over after 30 minutes
lock=$work/spec.lock
waited=0
until mkdir "$lock" 2>/dev/null; do
  if [ "$waited" -ge 1800 ]; then echo "kairo-ci: $lock held for 30 minutes: taken over" >&2; break; fi
  sleep 5; waited=$((waited + 5))
done
trap 'rmdir "$lock" 2>/dev/null || true' EXIT
generated=$work/kairo-ci-$sha.toml
sed -e "s/@SHA@/$sha/g" -e "s|@CI_LINUX_NODE@|$CI_LINUX_NODE|g" -e "s|@CI_LINUX_SITE@|$CI_LINUX_SITE|g" -e "s|@TREE@|../tree/$sha|g" -e "s|@PATHS@|$paths|g" ci/tasks.toml.in > "$generated"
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
