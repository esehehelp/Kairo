dumps_listed() {
  find "$1" -maxdepth 1 -type f -name 'kairo-before-*.dump' -printf '%f\t%s\n' |
    LC_ALL=C awk -F'\t' 'match($1, /-[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]-[0-9][0-9][0-9][0-9][0-9][0-9]\.dump$/) { print substr($1, RSTART + 1, 15) "\t" $1 "\t" $2 }' |
    LC_ALL=C sort -r
}

dumps_room() {
  local dir=$1 newest free
  newest=$(dumps_listed "$dir" | head -1 | cut -f3)
  [ -n "$newest" ] || return 0
  free=$(df -B1 --output=avail "$dir" | tail -1 | tr -d ' ')
  if [ "$free" -lt $((newest * 2)) ]; then
    echo "$dir has $free bytes free, less than twice the last dump ($newest bytes): no dump, no deploy" >&2
    return 1
  fi
}

dumps_prune() {
  local dir=$1 keep=$2 days=$3 name size count=0 bytes=0
  while IFS=$'\t' read -r name size; do
    rm -f -- "$dir/$name"
    count=$((count + 1))
    bytes=$((bytes + size))
  done < <(dumps_listed "$dir" | LC_ALL=C awk -F'\t' -v keep="$keep" -v days="$days" '
    { day = substr($1, 1, 8) }
    NR <= keep { seen[day] = 1; next }
    !(day in seen) && kept < days { seen[day] = 1; kept++; next }
    { print $2 "\t" $3 }')
  echo "$count old dumps removed from $dir, $bytes bytes ($((bytes / 1048576)) MiB); kept the last $keep and the last of each of $days days before them"
}
