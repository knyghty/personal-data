# Run on the query server through `fly-ops merge`: makes the daily merge of small files due and runs a build, which
# then merges, instead of waiting for COMPACT_HOUR_UTC. Prints the build's status and the merge's peak memory.
# The job log is public and the rebuild URL holds the server's token, so no URL, reply or error text is printed.
import os, sqlite3, time, urllib.request

state = os.environ.get("BUILD_STATE", os.path.join(os.path.dirname(os.environ["LAKE_CATALOG"]), "build_state.sqlite"))
with sqlite3.connect(state, timeout=60) as db:
    db.execute("DELETE FROM built WHERE tbl = 'compacted'")
started = time.time()
try:
    url = f"http://localhost:{os.environ.get('PORT', '8080')}/{os.environ['MCP_TOKEN']}/rebuild"
    with urllib.request.urlopen(urllib.request.Request(url, method="POST"), timeout=3500) as r:
        print(f"rebuild: status {r.status} after {time.time() - started:.0f}s")
except Exception as e:  # its text can hold the URL
    print(f"rebuild: failed after {time.time() - started:.0f}s ({type(e).__name__}{' ' + str(e.code) if hasattr(e, 'code') else ''})")
with sqlite3.connect(state, timeout=60) as db:
    rows = dict(db.execute("SELECT tbl, inputs FROM built WHERE tbl IN ('compacted', 'merge_peak', 'build_peak')"))
at, _, peak = rows.get("merge_peak", ":").partition(":")
print(f"merge: {'done' if 'compacted' in rows else 'NOT recorded as done'}, at {time.strftime('%H:%M:%S UTC', time.gmtime(float(at))) if at else '?'}, peak {peak or '?'} MB; build peak {rows.get('build_peak', '?')} MB")
