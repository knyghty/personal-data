# Started by OnFailure= of a personal-data unit (UNIT, the failed unit's name): hand the failure to the fixer routine.
# Through the collector's /admin/fixer, which adds its own state and starts the routine at most once an hour per key;
# if the collector does not answer, straight to the routine, at most once an hour per unit.
unit=${UNIT:?}
status=${MONITOR_EXIT_STATUS:-unknown}
result=${MONITOR_SERVICE_RESULT:-unknown}

# curl's 22 is an answer of 400 or more: the collector ran and reported failed jobs, which it escalates itself
# (the routine fires once a job has failed two runs in a row).
if [ "$unit" = personal-data-hourly.service ] && [ "$status" = 22 ]; then
  echo "the collector answered the hourly run and escalates its own failed jobs"
  exit 0
fi

host=$(cat /proc/sys/kernel/hostname)
log=$(journalctl --unit "$unit" --lines 40 --no-pager --output short-iso 2>&1 | tail -c 3000)
text=$(printf 'Systemd: %s failed on %s (result %s, exit status %s)\nLast lines of its journal:\n%s' \
  "$unit" "$host" "$result" "$status" "$log")

body=$(jq -nc --arg key "unit/$unit" --arg text "$text" '{key: $key, text: $text}')
if curl -fsS --max-time 60 -X POST -H "Authorization: Bearer $ADMIN_SECRET" -H "Content-Type: application/json" \
  --data "$body" "http://127.0.0.1:$COLLECTOR_PORT/admin/fixer"; then
  echo
  exit 0
fi

echo "the collector did not take it: starting the routine directly"
stamp="$STATE_DIRECTORY/$unit"
if [ -n "$(find "$stamp" -mmin -60 2>/dev/null)" ]; then
  echo "started the routine for $unit within the hour"
  exit 0
fi
body=$(jq -nc --arg text "$text" '{text: ($text + "\n\nCollector state: the collector did not answer /admin/fixer.")}')
curl -fsS --retry 3 --retry-all-errors --max-time 60 -X POST -H "Authorization: Bearer $ROUTINE_TOKEN" \
  -H "anthropic-beta: experimental-cc-routine-2026-04-01" -H "anthropic-version: 2023-06-01" \
  -H "Content-Type: application/json" --data "$body" "$ROUTINE_FIRE_URL" >/dev/null
touch "$stamp"
echo "started the routine"
