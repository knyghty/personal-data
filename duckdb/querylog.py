"""A permanent log of the queries the server answers, to find common ones worth a table, view or index.

Each MCP tool call and /sql query becomes one JSON object in its own file under logs/queries/YYYY/MM/DD/ in the
bucket: Sentry keeps logs for only 30 days, the bucket keeps them for good. Each entry also goes to Sentry Logs
(when SENTRY_DSN is set), to search the recent ones there. The connector can read the archive:

    SELECT * FROM read_json('s3://<bucket>/logs/queries/**/*.json')

The write runs on a thread of its own after the answer, so a slow or failed write never slows or fails a query.
"""

import json
import os
import sys
import threading
import uuid
from datetime import UTC, datetime

import duckdb
import sentry_sdk

import sync
import telemetry

PREFIX = os.environ.get("QUERY_LOG_PREFIX", f"s3://{sync.BUCKET}/logs/queries/")
SQL_CHARS = 20_000  # the SQL kept per entry; longer text is cut and `sql_cut` set

_con: duckdb.DuckDBPyConnection | None = None
_lock = threading.Lock()


def _connection() -> duckdb.DuckDBPyConnection:
    global _con
    if _con is None:
        _con = duckdb.connect()
        if PREFIX.startswith("s3://"):
            sync.use_bucket(_con)
    return _con


def _write(path: str, entry: dict) -> None:
    try:
        with _lock:
            if not path.startswith("s3://"):
                os.makedirs(os.path.dirname(path), exist_ok=True)
            _connection().execute(
                f"COPY (SELECT unnest(?::JSON[]) AS entry) TO '{path}' (FORMAT csv, HEADER false, QUOTE '', ESCAPE '')",
                [[json.dumps(entry, ensure_ascii=False)]],
            )
    except Exception as e:  # noqa: BLE001 - a lost log entry must never surface as a failed query
        sentry_sdk.capture_exception(e)
        print(f"query log: {e}", file=sys.stderr, flush=True)


def record(
    tool: str,
    started: datetime,
    duration_ms: float,
    sql: str | None = None,
    rows: int | None = None,
    error: str | None = None,
    **extra,
) -> None:
    """Log one call: `tool` is query, tables or http_sql; `rows` is how many the query returned (before max_rows)."""
    entry = {
        "at": started.isoformat(),
        "tool": tool,
        "sql": sql[:SQL_CHARS] if sql is not None else None,
        "sql_cut": sql is not None and len(sql) > SQL_CHARS,
        "duration_ms": round(duration_ms, 1),
        "rows": rows,
        "error": error,
        "release": telemetry.release(),
        **extra,
    }
    attributes = {f"query.{k}": v for k, v in entry.items() if v is not None and k not in ("at", "sql")}
    if sql is not None:
        attributes["db.query.text"] = sql[:SQL_CHARS]
    (sentry_sdk.logger.error if error else sentry_sdk.logger.info)(
        "{tool} took {duration_ms} ms", tool=tool, duration_ms=entry["duration_ms"], attributes=attributes
    )
    name = f"{started:%Y/%m/%d/%H%M%S}-{uuid.uuid4().hex[:8]}.json"
    threading.Thread(target=_write, args=(PREFIX + name, entry), name="query-log").start()


def now() -> datetime:
    return datetime.now(UTC)
