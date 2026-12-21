"""Compare the query server on scriptorium (data-next) with the one on Fly: build status and row counts per table.

Runs on the Actions runner with MCP_TOKEN set. The job log is public, so it prints only table names, counts and the
next server's status, never rows.
"""

import json
import os
import urllib.request

TOKEN = os.environ["MCP_TOKEN"]
LIVE = "https://data.carrick.eu"
NEXT = os.environ.get("NEXT_URL", "https://data-next.carrick.eu")
COUNTS = """
SELECT s.schema_name || '.' || t.table_name AS name, ts.record_count AS n
FROM __ducklake_metadata_personal.ducklake_table t
JOIN __ducklake_metadata_personal.ducklake_schema s USING (schema_id)
JOIN __ducklake_metadata_personal.ducklake_table_stats ts USING (table_id)
WHERE t.end_snapshot IS NULL AND s.end_snapshot IS NULL
"""


def request(url: str, body: bytes | None = None) -> object:
    req = urllib.request.Request(url, data=body, headers={"Authorization": f"Bearer {TOKEN}"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        return json.load(resp)


def counts(base: str) -> dict[str, int]:
    rows = request(f"{base}/sql", COUNTS.encode())
    assert isinstance(rows, list)
    return {row["name"]: int(row["n"] or 0) for row in rows}


def scalar(base: str, sql: str) -> object:
    try:
        rows = request(f"{base}/sql", sql.encode())
    except Exception as e:  # noqa: BLE001
        return f"error {type(e).__name__}"
    assert isinstance(rows, list)
    return next(iter(rows[0].values())) if rows else None


INGESTED = "SELECT tbl, count(*) AS n, count(DISTINCT filename) AS d FROM staging._ingested GROUP BY tbl"


def ingested(base: str) -> dict[str, tuple[int, int]]:
    rows = request(f"{base}/sql", INGESTED.encode())
    assert isinstance(rows, list)
    return {row["tbl"]: (int(row["n"]), int(row["d"])) for row in rows}


def main() -> None:
    status = request(f"{NEXT}/{TOKEN}/status")
    assert isinstance(status, dict)
    for key in ("catalog", "last_success", "last_exit", "building_seconds", "up_seconds"):
        print(f"next {key}: {status.get(key)}")
    print(f"next failures: {len(status.get('failures', []))}")
    for line in status.get("failures", []):
        print(f"  {line.split(':')[0]}")
    # Table stats overcount on a lake whose small files were merged, so a table whose stats differ is counted exactly.
    live, nxt = counts(LIVE), counts(NEXT)
    detail = bool(os.environ.get("DETAIL"))
    same = 0
    for name in sorted(live.keys() | nxt.keys()):
        a, b = live.get(name), nxt.get(name)
        if a != b and a is not None and b is not None and name != "staging._ingested":
            a, b = scalar(LIVE, f"SELECT count(*) FROM {name}"), scalar(NEXT, f"SELECT count(*) FROM {name}")
        if a == b:
            same += 1
            continue
        line = f"differs: {name}: live {a}, next {b}"
        if detail and isinstance(b, int) and b < 3_000_000:
            line += f", next distinct {scalar(NEXT, f'SELECT count(*) FROM (SELECT DISTINCT * FROM {name})')}"
        print(line)
    print(f"{same} of {len(live)} live tables hold as many rows on next")
    if detail:
        a, b = ingested(LIVE), ingested(NEXT)
        for tbl in sorted(a.keys() | b.keys()):
            if a.get(tbl) != b.get(tbl):
                print(f"ingested {tbl}: live (rows, files) {a.get(tbl)}, next {b.get(tbl)}")


main()
