#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
. ops/dumps.sh

tmpdir=$(mktemp -d)
trap 'rm -rf "$tmpdir"' EXIT

# 1. Empty directory
[ -z "$(dumps_listed "$tmpdir")" ]
out=$(dumps_prune "$tmpdir" 5 14)
[[ "$out" == "0 old dumps removed"* ]]
dumps_room "$tmpdir"

# 2. Non-target files and .part files are never touched
touch "$tmpdir/unrelated.txt" "$tmpdir/kairo-before-notadump.txt" "$tmpdir/kairo-before-abc-20261205-120000.dump.part"
[ -z "$(dumps_listed "$tmpdir")" ]
dumps_prune "$tmpdir" 1 1 >/dev/null
[ -e "$tmpdir/unrelated.txt" ]
[ -e "$tmpdir/kairo-before-notadump.txt" ]
[ -e "$tmpdir/kairo-before-abc-20261205-120000.dump.part" ]

# 3. Ordering by timestamp regardless of commit sha prefix, keeping newest N + newest of D earlier dump-days
mkdump() { printf '%*s' "$2" '' > "$tmpdir/$1"; }
# Day 20261206: 3 dumps (all 3 in top keep=3)
mkdump kairo-before-zzz-20261206-150000.dump 100
mkdump kairo-before-aaa-20261206-120000.dump 80
mkdump kairo-before-mmm-20261206-090000.dump 60
# Earlier day 1 (20261205): 2 dumps -> keep 180000, drop 100000
mkdump kairo-before-bbb-20261205-180000.dump 50
mkdump kairo-before-ccc-20261205-100000.dump 40
# Earlier day 2 (20261120, gap in calendar days): 2 dumps -> keep 230000, drop 010000
mkdump kairo-before-ddd-20261120-230000.dump 30
mkdump kairo-before-eee-20261120-010000.dump 20
# Earlier day 3 (20261110, beyond days=2): 1 dump -> drop
mkdump kairo-before-fff-20261110-120000.dump 10

first_listed=$(dumps_listed "$tmpdir" | head -1 | cut -f2)
[ "$first_listed" = "kairo-before-zzz-20261206-150000.dump" ]

prune_out=$(dumps_prune "$tmpdir" 3 2)
[[ "$prune_out" == "3 old dumps removed from $tmpdir, 70 bytes (0 MiB); kept the last 3 and the last of each of 2 days before them" ]]

for kept in \
  kairo-before-zzz-20261206-150000.dump \
  kairo-before-aaa-20261206-120000.dump \
  kairo-before-mmm-20261206-090000.dump \
  kairo-before-bbb-20261205-180000.dump \
  kairo-before-ddd-20261120-230000.dump \
  unrelated.txt \
  kairo-before-abc-20261205-120000.dump.part; do
  [ -e "$tmpdir/$kept" ] || { echo "missing kept file $kept" >&2; exit 1; }
done
for gone in \
  kairo-before-ccc-20261205-100000.dump \
  kairo-before-eee-20261120-010000.dump \
  kairo-before-fff-20261110-120000.dump; do
  [ ! -e "$tmpdir/$gone" ] || { echo "unremoved file $gone" >&2; exit 1; }
done

# 4. Free-space guard (requires >= 2 * newest dump = 200 bytes)
df() { printf 'Avail\n%s\n' "$MOCK_AVAIL"; }
export -f df

MOCK_AVAIL=199
if dumps_room "$tmpdir" 2>/dev/null; then
  echo "dumps_room should fail when free < 2 * newest" >&2
  exit 1
fi
MOCK_AVAIL=200
dumps_room "$tmpdir"

# 5. days=0 keeps only newest N
prune_zero=$(dumps_prune "$tmpdir" 2 0)
[[ "$prune_zero" == "3 old dumps removed"* ]]
[ "$(dumps_listed "$tmpdir" | wc -l)" -eq 2 ]
