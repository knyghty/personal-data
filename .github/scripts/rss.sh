# Run on a machine through `fly-ops rss`: each process's memory now (VmRSS) and at its peak (VmHWM), and the machine's.
for p in /proc/[0-9]*; do
  [ -r "$p/status" ] || continue
  grep -q '^VmRSS' "$p/status" || continue
  echo "$(grep -E '^(Name|VmRSS|VmHWM)' "$p/status" | tr -s ' \t\n' ' ')"
done
grep -E '^(MemTotal|MemAvailable)' /proc/meminfo
