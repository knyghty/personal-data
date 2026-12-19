# Run on the query server through `fly-ops gzip-size`, under `uv run --with zstandard`. Prints only byte counts.
import collections, gzip, lzma, os, time
import zstandard

LEVELS = {"gzip6": lambda b: gzip.compress(b, 6)}
for level in (3, 9, 19):
    LEVELS[f"zstd{level}"] = (lambda c: lambda b: c.compress(b))(zstandard.ZstdCompressor(level=level))
LEVELS["xz6"] = lambda b: lzma.compress(b, preset=6)
# The slow ones run on every 10th file and are scaled up.
SAMPLED = {"zstd19", "xz6"}

size = collections.defaultdict(collections.Counter)
took = collections.Counter()
n = 0
for d, _, fs in os.walk("/data/raw"):
    src = os.path.relpath(d, "/data/raw").split("/")[0]
    for f in sorted(fs):
        try:
            b = open(os.path.join(d, f), "rb").read()
        except OSError:
            continue
        n += 1
        size[src]["plain"] += len(b)
        size[src]["plain_sampled"] += len(b) if n % 10 == 0 else 0
        for name, fn in LEVELS.items():
            if name in SAMPLED and n % 10:
                continue
            t = time.monotonic()
            size[src][name] += len(fn(b))
            took[name] += time.monotonic() - t

total = collections.Counter()
for s in sorted(size, key=lambda s: size[s]["plain"], reverse=True):
    row = size[s]
    total.update(row)
    print("raw", s, *(f"{k}={v}" for k, v in sorted(row.items())))
print("RAW_TOTAL", *(f"{k}={v}" for k, v in sorted(total.items())))
print("SECONDS", *(f"{k}={v:.0f}" for k, v in sorted(took.items())))
lake = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk("/data/lake") for f in fs)
print("LAKE", lake)
