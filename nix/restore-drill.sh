# Restores the newest snapshot's collector state, passkeys and one whole day of raw/ into a scratch directory and
# compares the day's files with the live ones. Writes the result to raw/backup/drill/, where the query server can read
# it, and fails when a file is missing or differs. DIR is the state directory; restic's settings come from the
# backup's environment file.
umask 077
scratch=$(mktemp -d /var/tmp/personal-data-drill.XXXXXX)
trap 'rm -rf "$scratch"' EXIT
today=$(date -u +%Y/%m/%d)
# The newest day before today that has files: nothing is written to it any more.
day=$(find "$DIR/raw" -mindepth 5 -maxdepth 5 -type d \
  | grep -oE '[0-9]{4}/[0-9]{2}/[0-9]{2}$' | sort -u | awk -v t="$today" '$0 < t' | tail -n 1)
[ -n "$day" ] || day=$today
snapshot=$(restic snapshots latest --json | jq -r '.[0] | "\(.short_id) \(.time)"')
start=$(date +%s)
restic restore latest --target "$scratch" \
  --include "$DIR/raw/*/*/$day" \
  --include "$DIR/collector/state.json" \
  --include "$DIR/query/passkeys.json" >/dev/null
seconds=$(($(date +%s) - start))
restored=0 missing=0 differ=0 bytes=0
while IFS= read -r -d '' live; do
  restored_file="$scratch$live"
  if [ ! -f "$restored_file" ]; then
    missing=$((missing + 1))
  elif cmp -s "$live" "$restored_file"; then
    restored=$((restored + 1))
    bytes=$((bytes + $(stat -c %s "$live")))
  else
    differ=$((differ + 1))
  fi
done < <(find "$DIR"/raw/*/*/"$day" -type f -print0 2>/dev/null)
state_ok=false
jq -e 'type == "object"' "$scratch$DIR/collector/state.json" >/dev/null 2>&1 && state_ok=true
passkeys_ok=false
[ ! -e "$DIR/query/passkeys.json" ] || [ -s "$scratch$DIR/query/passkeys.json" ] && passkeys_ok=true
ok=false
[ "$missing" -eq 0 ] && [ "$differ" -eq 0 ] && [ "$restored" -gt 0 ] && $state_ok && $passkeys_ok && ok=true
now=$(date -u +%Y%m%dT%H%M%SZ)
out="$DIR/raw/backup/drill/$(date -u +%Y/%m/%d)"
install -d -o personal-data-collector -g personal-data -m 750 "$DIR/raw/backup" "$DIR/raw/backup/drill" \
  "$DIR/raw/backup/drill/$(date -u +%Y)" "$DIR/raw/backup/drill/$(date -u +%Y/%m)" "$out"
jq -n --arg snapshot "$snapshot" --arg day "$day" --argjson restored "$restored" --argjson missing "$missing" \
  --argjson differ "$differ" --argjson bytes "$bytes" --argjson seconds "$seconds" \
  --argjson state_ok "$state_ok" --argjson passkeys_ok "$passkeys_ok" --argjson ok "$ok" \
  '{ok: $ok, snapshot: $snapshot, day: $day, files_same: $restored, files_missing: $missing,
    files_differ: $differ, bytes: $bytes, restore_seconds: $seconds, state_ok: $state_ok, passkeys_ok: $passkeys_ok}' \
  > "$out/$now.json"
chown personal-data-collector:personal-data "$out/$now.json"
chmod 640 "$out/$now.json"
cat "$out/$now.json"
$ok
