# Copy the Tigris bucket's raw/ and query log to this host until the collector moves here: rclone fetches what is new
# into import/, then each new or changed .json.gz becomes raw/<path>.json.zst and any other .gz is unzipped, the way the
# collector writes them here. Then the query server is asked to build. Safe to run again: it only adds.
: "${AWS_ACCESS_KEY_ID:?}" "${AWS_SECRET_ACCESS_KEY:?}" "${AWS_ENDPOINT_URL_S3:?}" "${BUCKET_NAME:?}" "${MCP_TOKEN:?}"
dir=$STATE_DIR
# The remote is configured from the environment only; the VM test points it at a local directory.
export RCLONE_CONFIG=/dev/null
export RCLONE_CONFIG_TIGRIS_TYPE=${RCLONE_CONFIG_TIGRIS_TYPE:-s3}
if [ "$RCLONE_CONFIG_TIGRIS_TYPE" = s3 ]; then
  export RCLONE_CONFIG_TIGRIS_PROVIDER=Other RCLONE_CONFIG_TIGRIS_ENDPOINT=$AWS_ENDPOINT_URL_S3
  export RCLONE_CONFIG_TIGRIS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID RCLONE_CONFIG_TIGRIS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY
fi

rclone copy --fast-list --transfers 16 --stats-one-line --stats 60s "tigris:$BUCKET_NAME/raw" "$dir/import/raw"

# At the cutover, fly-ops export-state puts the Fly collector's state.json (its cursors and tokens) and the query
# server's passkeys.json in the bucket's cutover/. They are installed once, and then the collector may start.
[ -d "$dir/cutover" ] || mkdir -m 700 "$dir/cutover"
rclone copy "tigris:$BUCKET_NAME/cutover" "$dir/cutover"
if [ -s "$dir/cutover/state.json" ] && [ ! -e "$dir/cutover/installed" ]; then
  install -o personal-data-collector -g personal-data -m 600 "$dir/cutover/state.json" "$dir/collector/state.json"
  if [ -s "$dir/cutover/passkeys.json" ]; then
    install -o personal-data-query -g personal-data-query -m 600 "$dir/cutover/passkeys.json" "$dir/query/passkeys.json"
  fi
  touch "$dir/cutover/installed"
  echo "installed the collector state and passkeys from the cutover"
  systemctl start --no-block personal-data-collector.service || true
fi
# As the query server's user: a day's directory made by root would refuse the server's own entries until the chown.
mkdir -p "$dir/query/logs/queries"
chown -R personal-data-query:personal-data-query "$dir/query/logs"
setpriv --reuid personal-data-query --regid personal-data-query --clear-groups \
  rclone copy --fast-list --transfers 16 --stats-one-line --stats 60s "tigris:$BUCKET_NAME/logs/queries" \
  "$dir/query/logs/queries"
chown -R personal-data-query:personal-data-query "$dir/query/logs"

convert() {
  source=$1
  key=${source#"$dir/import/"}
  case $key in
    *.json.gz) target=$dir/${key%.gz}.zst ;;
    *.gz) target=$dir/${key%.gz} ;;
    *) target=$dir/$key ;;
  esac
  # The copy keeps the bucket file's mtime, so a file the collector wrote again under the same name, which comes
  # with a new mtime, is converted again.
  [ -e "$target" ] && [ "$(stat -c %Y "$source")" = "$(stat -c %Y "$target")" ] && return 0
  temporary=$dir/incoming/import-$$-$RANDOM
  case $key in
    *.json.gz) gzip -dc "$source" | zstd -19 -q -o "$temporary" ;;
    *.gz) gzip -dc "$source" > "$temporary" ;;
    *) cp "$source" "$temporary" ;;
  esac
  touch -r "$source" "$temporary"
  mkdir -p "$(dirname "$target")"
  mv "$temporary" "$target"
}
export -f convert
export dir

# shellcheck disable=SC2016
find "$dir/import/raw" -type f -print0 \
  | xargs -0 -r -n 64 -P 3 bash -c 'set -euo pipefail; for f; do convert "$f"; done' _
chown -R personal-data-collector:personal-data "$dir/raw"
echo "raw: $(find "$dir/raw" -type f | wc -l) files"

curl -fsS -X POST --max-time 30 "http://127.0.0.1:$QUERY_PORT/$MCP_TOKEN/ingest" \
  -H 'content-type: application/json' -d '{"message": "import from the bucket", "paths": ["raw/import"]}' || true
