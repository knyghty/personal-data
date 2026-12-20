# Run on the query server through `fly-ops memtest`: a full rebuild of every table into a scratch lake under
# /data/memtest, which is deleted afterwards, to measure memory. Settings in the environment (DUCKDB_BUILD_*) apply.
# Prints each process's memory, then the build's per-table peaks (build.py prints them), then the processes again.
# With REF=<commit sha> in the environment, the build runs build.py and tables.sql from that commit of the repository
# instead of the deployed ones, to measure a change before it is merged.
# The job log is public, so of the build's output only the timing and peak lines and the names of failed tables pass.
import os, re, shutil, subprocess, sys, time, urllib.request

SCRATCH = "/data/memtest"


def processes() -> None:
    for pid in sorted(p for p in os.listdir("/proc") if p.isdigit()):
        try:
            with open(f"/proc/{pid}/status") as f:
                fields = dict(line.split(":", 1) for line in f if ":" in line)
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                cmd = f.read().replace(b"\0", b" ").decode(errors="replace")[:80]
        except OSError:
            continue
        if "VmRSS" in fields:
            print(f"  pid {pid}: rss {int(fields['VmRSS'].split()[0]) >> 10} MB, peak {int(fields['VmHWM'].split()[0]) >> 10} MB: {cmd}")
    with open("/proc/meminfo") as f:
        info = {k: int(v.split()[0]) >> 10 for k, v in (line.split(":", 1) for line in f)}
    print(f"  machine: total {info['MemTotal']} MB, available {info['MemAvailable']} MB")


print("before:")
processes()
shutil.rmtree(SCRATCH, ignore_errors=True)
os.makedirs(SCRATCH)
env = dict(
    os.environ,
    LAKE_CATALOG=f"{SCRATCH}/catalog.sqlite",
    LAKE_DATA=f"{SCRATCH}/lake/",
    BUILD_STATE=f"{SCRATCH}/state.sqlite",
    SENTRY_DSN="",
    BUILD_PRINT_PEAK_MB=os.environ.get("BUILD_PRINT_PEAK_MB", "400"),
)
env.pop("BUILD_FAILURES", None)
app = "/app"
if ref := os.environ.get("REF"):
    if not re.fullmatch(r"[0-9a-f]{7,40}", ref):
        sys.exit("REF must be a commit sha")
    app = f"{SCRATCH}/app"
    os.makedirs(app)
    for name in ("build.py", "tables.sql", "telemetry.py", "sync.py"):
        url = f"https://raw.githubusercontent.com/{os.environ['GITHUB_REPO']}/{ref}/duckdb/{name}"
        with urllib.request.urlopen(url, timeout=60) as r, open(f"{app}/{name}", "wb") as f:
            f.write(r.read())
    print(f"build.py and tables.sql from {ref}")
print("settings:", {k: v for k, v in env.items() if k.startswith(("DUCKDB_", "MALLOC_", "COMPACT_"))}, flush=True)
started, code = time.monotonic(), None
PASS = re.compile(r"^  \d+s, peak \d+ MB: (merge )?[\w.]+$|^build peak \d+ MB$|^compacted in \d+s, peak \d+ MB$")
# A failed table's line is `<table>: <error>`: only the table and the kind of error pass.
FAILED = re.compile(r"^([\w.]+): ((?:[A-Za-z]+ )*Error|[A-Za-z]+Exception)?")
try:
    build = subprocess.Popen(
        ["nice", "-n", "10", sys.executable, f"{app}/build.py"], cwd="/data", env=env,
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
    )
    for line in build.stderr:
        line = line.rstrip("\n")
        if PASS.match(line):
            print(line, flush=True)
        elif line.startswith("compact: "):
            for table, kind in re.findall(r"([\w.]+): ((?:[A-Za-z]+ )*Error)", line[9:]):
                print(f"failed: merge {table} ({kind})", flush=True)
            print("failed: compact", flush=True)
        elif (m := FAILED.match(line)) and not line.endswith(" new files"):
            print(f"failed: {m.group(1)} ({m.group(2) or 'error'})", flush=True)
    code = build.wait()
finally:
    print(f"build exit {code} after {time.monotonic() - started:.0f}s")
    shutil.rmtree(SCRATCH, ignore_errors=True)
print("after:")
processes()
