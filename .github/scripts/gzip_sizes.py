import gzip, os, collections
raw = collections.Counter(); gz = collections.Counter()
for d, _, fs in os.walk("/data/raw"):
    src = os.path.relpath(d, "/data/raw").split("/")[0]
    for f in fs:
        p = os.path.join(d, f)
        try:
            b = open(p, "rb").read()
        except OSError:
            continue
        raw[src] += len(b); gz[src] += len(gzip.compress(b, 6))
lake = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk("/data/lake") for f in fs)
lakegz = 0
for d, _, fs in os.walk("/data/lake"):
    for f in fs:
        lakegz += len(gzip.compress(open(os.path.join(d, f), "rb").read(), 6))
other = {f: os.path.getsize("/data/" + f) for f in os.listdir("/data") if os.path.isfile("/data/" + f)}
for s in sorted(raw, key=raw.get, reverse=True):
    print(f"raw {s} {raw[s]} {gz[s]}")
print(f"RAW_TOTAL {sum(raw.values())} {sum(gz.values())}")
print(f"LAKE {lake} {lakegz}")
print(f"FILES {sum(other.values())}")
