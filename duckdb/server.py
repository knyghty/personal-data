# /// script
# requires-python = ">=3.12"
# dependencies = ["duckdb==2.0.1", "httpx==0.28.1", "mcp==2.3.0", "numpy==2.5.5", "openpyxl==3.1.5", "pypdf[crypto]==6.21.4", "pytz==2026.5", "sentry-sdk==2.77.0", "uvicorn==0.37.0", "webauthn==3.0.1"]
# ///
"""Serve the DuckLake tables as a remote MCP server and update them as raw files arrive.

Every route sits under /<MCP_TOKEN>/, so the URL is the credential:
- /<token>/mcp: MCP over stateless streamable HTTP, tools `tables` and `query`.
- POST /<token>/ingest: the collector names the files it stored in the bucket. Download them into the local
  copy of raw/ and run build.py in the background; answer 202 at once.
- POST /<token>/rebuild: list the bucket for missing files, then run build.py, and answer when it is done.
- GET /<token>/status: whether the catalog is readable, the last successful build and the running one, and how
  long the machine has been up and what last kept it awake, as JSON.
- POST /sql: one read-only query (the body) as JSON rows, with `Authorization: Bearer <MCP_TOKEN>`.
- /map: a map behind a passkey login; see web.py.

With SENTRY_DSN set, tool calls, builds and each wake are traced in Sentry; see telemetry.py. Every tool call and
/sql query is logged for good to logs/queries/ in the bucket, and for 30 days to Sentry Logs; see querylog.py.

With IDLE_SECONDS=0 the process stays up. Otherwise it exits after IDLE_SECONDS without a person's requests (MCP tool
calls, web pages) or builds, which stops the machine; the next request starts it again. Machine traffic (ingest, status, /sql, health) keeps it up only
MACHINE_IDLE_SECONDS, so the hourly ingest wake ends soon after its build.
"""

import time

STARTED = time.time()  # before the imports, which are a good part of a cold start

import asyncio
import contextlib
import hashlib
import os
import re
import subprocess
import sys
import threading
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import telemetry

# Before Starlette is imported, so its integration traces every request.
telemetry.init("query-server")

import duckdb
import httpx
import jwt
import sentry_sdk
import uvicorn
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response
from starlette.routing import Mount, Route

import querylog
import sync
import web

TOKEN = os.environ["MCP_TOKEN"]
# A replaced token keeps working until every client has the new URL; then MCP_TOKEN_PREVIOUS is removed.
TOKENS = [TOKEN, *filter(None, os.environ.get("MCP_TOKEN_PREVIOUS", "").split(","))]
CATALOG = os.environ.get("LAKE_CATALOG", "/data/lake.sqlite")
LAKE_DATA = os.environ.get("LAKE_DATA", f"s3://{sync.BUCKET}/lake/")
ROOT = sync.ROOT
REPO = os.environ.get("GITHUB_REPO", "knyghty/personal-data")
BRANCH = os.environ.get("GITHUB_BRANCH", "main")
IDLE_SECONDS = int(os.environ.get("IDLE_SECONDS", "300"))
# Idle time after requests from other machines: the collector's hourly ingest and status check, Home Assistant's /sql
# poll. Each hourly wake used to stay up IDLE_SECONDS after its build, about half the machine's daily uptime.
MACHINE_IDLE_SECONDS = int(os.environ.get("MACHINE_IDLE_SECONDS", "30"))
RECONCILE_SECONDS = 24 * 3600
BUILD_TIMEOUT = int(os.environ.get("BUILD_TIMEOUT", "3600"))
BUILT = os.path.join(ROOT, ".built")  # its mtime is when a build last succeeded
FAILURES = os.path.join(ROOT, ".build_failures")  # the statements the last finished build failed, one per line
QUERY_TIMEOUT = 120
MAX_CHARS = 60_000
SQL_MAX_ROWS = 100_000

mcp = MCPServer(
    "personal-data",
    instructions=(
        "The user's personal data: Withings (body, sleep, heart, activity), Apple Health, Home Assistant, weather "
        "and air quality, bunq and ING banking, DEGIRO and Interactive Brokers investments, the mortgage, tax returns and other documents (full text in "
        "document_page), Albert Heijn receipts, Steam and GitHub activity. Call `tables` first to see what exists, then "
        "`query` with DuckDB SQL. Timestamps are TIMESTAMPTZ in UTC; the user lives in Europe/Amsterdam, so use "
        "AT TIME ZONE 'Europe/Amsterdam' for local days and hours. Aggregate in SQL rather than fetching raw rows. "
        "The raw JSON the tables come from can be read with read_json('raw/<source>/<type>/**/*.json') when a "
        "table lacks a field. "
        "Column names come from each source, so take them from `tables` rather than guessing: a row's time is "
        "usually `ts`, a local date `day`, a span `start_ts`/`end_ts`. Write AS before every alias: without it, keywords "
        "such as rows, first, last, day, days, out and at are syntax errors (double-quote them elsewhere). Queries share 1 GB of memory: "
        "filter and aggregate big tables (apple_sample, withings_intraday, dns_query, knmi_10min) instead of "
        "SELECT *."
    ),
)


catalog_generation = 0  # bumped after every build, so the next query attaches the catalog again
_shared: tuple[int, duckdb.DuckDBPyConnection] | None = None
_shared_lock = threading.Lock()


def connect() -> duckdb.DuckDBPyConnection:
    """A cursor of its own for one query, on a database shared by all queries with the catalog attached read-only.

    Attaching reads every table version in the catalog and took about 3 seconds, so it happens once per build rather
    than once per query: after each build the next query attaches the catalog afresh, and queries still running keep
    the database they started on. The configuration is locked once, at the attach, so queries cannot change it.
    """
    global _shared
    # Relative paths such as raw/... are checked against allowed_directories from the working directory.
    if os.getcwd() != ROOT and os.path.isdir(ROOT):
        os.chdir(ROOT)
    with _shared_lock:
        if _shared is None or _shared[0] != catalog_generation:
            generation = catalog_generation
            with sentry_sdk.start_span(op="db.connect", name="attach catalog"):
                _shared = (generation, _attach())
        db = _shared[1]
    cur = db.cursor()
    cur.execute("USE personal")  # the default database is per cursor
    return cur


def _attach() -> duckdb.DuckDBPyConnection:
    # All queries share one memory limit, so several heavy queries at once cannot exhaust the machine.
    con = duckdb.connect(
        ":memory:",
        config={
            "memory_limit": os.environ.get("DUCKDB_MEMORY_LIMIT", "1GB"),
            "threads": os.environ.get("DUCKDB_THREADS", "2"),
            "file_search_path": ROOT,
            # Extensions from a read-only directory, as the Nix package ships them, instead of downloading them.
            **(
                {"extension_directory": os.environ["DUCKDB_EXTENSION_DIRECTORY"]}
                if "DUCKDB_EXTENSION_DIRECTORY" in os.environ
                else {}
            ),
        },
    )
    try:
        # The bucket's secret, for the lake's data and the query log (querylog.py) in it.
        sync.use_bucket(con)
        con.execute(f"ATTACH 'ducklake:sqlite:{CATALOG}' AS personal (READ_ONLY)")
        # Files outside raw/ and the lake stay unreadable, and queries cannot change the settings back.
        # Loaded before the configuration is locked, so queries can call read_xlsx on a workbook in raw/.
        con.execute("LOAD excel")
        # And httpfs, so queries can read the query log in the bucket; the lake loads it only when it reads data.
        if not sync.LOCAL:
            con.execute("LOAD httpfs")
        # The query log too (querylog.py), so the connector can find common queries.
        con.execute(f"SET allowed_directories = ['{ROOT}/raw/', '{LAKE_DATA}', '{CATALOG}', '{querylog.PREFIX}']")
        con.execute("SET GLOBAL TimeZone = 'UTC'; SET enable_external_access = false; SET lock_configuration = true")
    except BaseException:
        con.close()  # an attached catalog stays locked until its connection closes
        raise
    return con


@mcp.tool()
def tables() -> str:
    """List every table with its description and columns, and when the data was last built."""
    started, t0 = querylog.now(), time.monotonic()
    with sentry_sdk.start_span(op=telemetry.TOOL_OP, name="tables"), connect() as con, sentry_sdk.start_span(
        op="db.query", name="list tables"
    ):
        built = con.execute("SELECT max(built_at) FROM build_info").fetchall()[0][0]
        rows = con.execute(
            """
            SELECT t.table_name, coalesce(t.comment, ''), t.estimated_size,
                   string_agg(c.column_name || ' ' || lower(c.data_type), ', ' ORDER BY c.column_index)
            FROM duckdb_tables() t JOIN duckdb_columns() c USING (database_name, schema_name, table_name)
            WHERE t.database_name = 'personal' AND t.schema_name = 'main'
            GROUP BY ALL ORDER BY 1
            """
        ).fetchall()
    lines = [f"Built at {built} UTC.", ""]
    for name, comment, size, columns in rows:
        lines.append(f"{name} (~{size} rows){': ' + comment if comment else ''}\n  {columns}")
    querylog.record("tables", started, (time.monotonic() - t0) * 1000, rows=len(rows))
    return "\n".join(lines)


@mcp.tool()
def query(sql: str, max_rows: int = 200) -> str:
    """Run one read-only DuckDB SQL query and return the result as tab-separated text.

    Returns at most `max_rows` rows (and about 60,000 characters); say so and aggregate instead of
    raising it when you need many rows. Queries are cancelled after two minutes. Take column names from
    `tables`, and write AS before every alias: `count(*) AS days`, since a bare keyword alias is a syntax error.
    """
    with sentry_sdk.start_span(op=telemetry.TOOL_OP, name="query") as span:
        span.set_data("db.query.text", sql[:2000])
        span.set_data("max_rows", max_rows)
        started, t0, stats = querylog.now(), time.monotonic(), {}
        try:
            return run_query(sql, max_rows, span, stats)
        except Exception as e:
            stats.setdefault("error", repr(e)[:2000])
            raise
        finally:
            querylog.record("query", started, (time.monotonic() - t0) * 1000, sql=sql, max_rows=max_rows, **stats)


def run_query(sql: str, max_rows: int, span, stats: dict) -> str:
    """Run `sql`; put what the query log keeps (rows, chars, error, truncated) in `stats`."""
    with connect() as con:
        timer = threading.Timer(QUERY_TIMEOUT, con.interrupt)
        timer.start()
        try:
            with sentry_sdk.start_span(op="db.query", name="execute"):
                cur = con.execute(sql)
                if cur.description is None:
                    stats["rows"] = 0
                    return "OK"
                header = "\t".join(d[0] for d in cur.description)
                rows = cur.fetchmany(max_rows + 1)
        except duckdb.Error as e:
            span.set_status("internal_error")
            span.set_data("error", str(e)[:500])
            stats["error"] = str(e)[:2000]
            return f"Error: {e}"
        finally:
            timer.cancel()
    out = [header] + ["\t".join("" if v is None else str(v) for v in row) for row in rows[:max_rows]]
    text = "\n".join(out)
    span.set_data("rows", len(rows))
    span.set_data("chars", len(text))
    span.set_data("server_peak_mb", telemetry.peak_mb())
    # rows is what came back, up to max_rows + 1: more than max_rows means the answer was cut.
    stats.update(rows=len(rows), chars=len(text), truncated=len(rows) > max_rows or len(text) > MAX_CHARS)
    if len(text) > MAX_CHARS:
        text = text[:MAX_CHARS] + "\n… output cut at 60,000 characters"
    elif len(rows) > max_rows:
        text += f"\n… more than {max_rows} rows; only the first {max_rows} shown"
    return text


build_lock = threading.Lock()
build_started: float | None = None
last_exit: int | None = None
pending: set[str] = set()
pending_lock = threading.Lock()
work = threading.Event()
started = time.monotonic()
# A start counts as machine activity: a person's first tool call or page view then counts in full.
last_request = started - IDLE_SECONDS  # a person's last request: an MCP tool call or a web page
last_machine = started  # the last request from another machine, or the start
last_path = "none"


def fetch_sql() -> None:
    """Fetch tables.sql and the files it reads into ROOT/duckdb from the branch, so a push changes the tables
    without a deploy. A failed fetch keeps the last copy, or the one bundled in the image."""
    here = os.path.dirname(os.path.abspath(__file__))
    os.makedirs(os.path.join(ROOT, "duckdb"), exist_ok=True)
    for name in ("tables.sql", "watchlist.json"):
        path = os.path.join(ROOT, "duckdb", name)
        try:
            r = httpx.get(
                f"https://api.github.com/repos/{REPO}/contents/duckdb/{name}?ref={BRANCH}",
                headers={"Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}", "Accept": "application/vnd.github.raw"},
                timeout=30,
            )
            r.raise_for_status()
            # An unchanged file keeps its time: build.py rebuilds the tables that read a file with a new one, and
            # watched_offer alone took 18 of a build's 45 seconds.
            if os.path.exists(path):
                with open(path) as f:
                    if f.read() == r.text:
                        continue
            with open(path + ".tmp", "w") as f:
                f.write(r.text)
            os.replace(path + ".tmp", path)
        except (httpx.HTTPError, KeyError, OSError) as e:
            print(f"{name}: keeping the last copy: {e}", file=sys.stderr, flush=True)
            if not os.path.exists(path):
                with open(os.path.join(here, name)) as src, open(path, "w") as dst:
                    dst.write(src.read())


def fingerprint() -> str:
    """What the tables are built from besides raw/: the statements, the files they read and the build code."""
    h = hashlib.sha256()
    for path in (
        os.path.join(ROOT, "duckdb", "tables.sql"),
        os.path.join(ROOT, "duckdb", "watchlist.json"),
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "build.py"),
    ):
        try:
            with open(path, "rb") as f:
                h.update(f.read())
        except OSError:
            h.update(b"missing")
    return h.hexdigest()


def up_to_date(downloaded: int, stamp: str) -> bool:
    """Whether the last build succeeded on these same files and statements, less than a day ago.

    Most wakes are a query, and the catch-up build they start used to take 1.5 minutes or more (24 seconds just to
    attach the catalog) to rebuild nothing, keeping the machine up for that long. Tables that read the date, such as
    day, already change only when their files do; the daily merge of small files waits for the next real build.
    """
    if downloaded or not os.path.exists(BUILT) or time.time() - os.path.getmtime(BUILT) > RECONCILE_SECONDS:
        return False
    with open(BUILT) as f:
        return f.read().strip() == stamp


def build_sync(paths: list[str], reconcile: bool = False, force: bool = False) -> tuple[int, str]:
    """Download `paths`, list the bucket when asked or once a day, then run build.py from ROOT unless nothing it
    reads changed since the last successful build, or `force`."""
    global build_started, last_exit, catalog_generation
    with build_lock, sentry_sdk.start_transaction(op="build", name="ingest and build") as txn:
        txn.set_data("paths", len(paths))
        if sync.LOCAL:
            # The collector wrote the files here already: they count as arrived. The first build after a start always
            # runs, for files whose ingest call came while the server was down.
            got = len(paths) + reconcile
        else:
            with sentry_sdk.start_span(op="sync.download", name="download ingested files"):
                con = sync.connect()
                got = sync.download(con, sync.keys(paths))
            marker = os.path.join(ROOT, ".reconciled")
            due = not os.path.exists(marker) or time.time() - os.path.getmtime(marker) > RECONCILE_SECONDS
            if reconcile or due:
                with sentry_sdk.start_span(op="sync.reconcile", name="list the bucket for missing files"):
                    got += sync.reconcile(con)
                with open(marker, "w"):
                    pass
            con.close()
        txn.set_data("downloaded", got)
        print(f"sync: {got} files downloaded", file=sys.stderr, flush=True)
        # The build's output goes straight to the machine's log, so a build that is killed still shows how far it got.
        with sentry_sdk.start_span(op="http.client", name="fetch tables.sql"):
            fetch_sql()
        stamp = fingerprint()
        if not force and up_to_date(got, stamp):
            txn.set_data("skipped", True)
            print("build: skipped, nothing changed since the last build", file=sys.stderr, flush=True)
            return 0, "ok, nothing changed\n"
        env = {
            **os.environ,
            "TABLES_SQL": os.path.join(ROOT, "duckdb", "tables.sql"),
            "LAKE_CATALOG": CATALOG,
            "LAKE_DATA": LAKE_DATA,
            "BUILD_FAILURES": FAILURES,
            # build.py continues this trace, so its tables show under this build.
            "SENTRY_TRACE": sentry_sdk.get_traceparent() or "",
            "SENTRY_BAGGAGE": sentry_sdk.get_baggage() or "",
        }
        build = os.path.join(os.path.dirname(os.path.abspath(__file__)), "build.py")
        if os.path.exists(BUILT):
            # Until this build succeeds, the next one must run, even after a crash or a deploy cuts it short (its
            # files are downloaded by then). The time of the last success stays for /status.
            succeeded = os.path.getmtime(BUILT)
            with open(BUILT, "w"):
                pass
            os.utime(BUILT, (succeeded, succeeded))
        build_started = time.time()
        try:
            # At a lower priority, so a query that woke the machine is not slowed down by the catch-up build.
            command = ["nice", "-n", "10", sys.executable, build]
            code = subprocess.run(command, cwd=ROOT, env=env, timeout=BUILD_TIMEOUT).returncode
        except subprocess.TimeoutExpired:
            # A stuck build would keep the machine running and the tables stale; the next ingest starts a new one.
            print(f"build: killed after {BUILD_TIMEOUT}s", file=sys.stderr, flush=True)
            code = -1
        finally:
            build_started = None
            catalog_generation += 1  # a failed build may still have committed some tables
        last_exit = code
        txn.set_status("ok" if code == 0 else "internal_error")
        if code == 0:
            with open(BUILT, "w") as f:
                f.write(stamp)
    return code, "build failed, see the log\n" if code else "ok\n"


def worker() -> None:
    """Build whenever ingest calls queued files; calls that arrive during a build share the next one.

    The first build after a start looks for files whose ingest call came while the server was down.
    """
    first = True
    while True:
        work.wait()
        work.clear()
        with pending_lock:
            paths = sorted(pending)
            pending.clear()
        try:
            build_sync(paths, reconcile=first)
            first = False
        except Exception as e:  # noqa: BLE001 - keep the worker alive; the next ingest retries
            print(f"ingest: {e}", file=sys.stderr, flush=True)


def busy() -> bool:
    return build_lock.locked() or work.is_set() or bool(pending)


def sql_rows(sql: str) -> list[dict]:
    with connect() as con:
        timer = threading.Timer(QUERY_TIMEOUT, con.interrupt)
        timer.start()
        try:
            cur = con.execute(sql)
            if cur.description is None:
                return []
            cols = [d[0] for d in cur.description]
            rows = cur.fetchmany(SQL_MAX_ROWS)
        finally:
            timer.cancel()
    return [{c: web.plain(v) for c, v in zip(cols, row)} for row in rows]


async def sql(request: Request) -> Response:
    """One read-only query from the body (plain SQL) as JSON rows. Bearer MCP_TOKEN."""
    if request.headers.get("authorization") not in {f"Bearer {t}" for t in TOKENS}:
        return PlainTextResponse("unauthorized\n", status_code=401)
    text = (await request.body()).decode()
    started, t0 = querylog.now(), time.monotonic()
    try:
        rows = await asyncio.to_thread(sql_rows, text)
    except duckdb.Error as e:
        querylog.record("http_sql", started, (time.monotonic() - t0) * 1000, sql=text, error=str(e)[:2000])
        return JSONResponse({"error": str(e)}, status_code=400)
    querylog.record("http_sql", started, (time.monotonic() - t0) * 1000, sql=text, rows=len(rows))
    return JSONResponse(rows)


MEMTEST_REQUEST = os.path.join(ROOT, "memtest-request")  # personal-data-memtest.path starts the test when it appears
MEMTEST_LOG = os.path.join(ROOT, "memtest.log")
MEMTEST_ISSUER = os.environ.get("MEMTEST_ISSUER", "https://token.actions.githubusercontent.com")
MEMTEST_JWKS = jwt.PyJWKClient(os.environ.get("MEMTEST_JWKS_URL", f"{MEMTEST_ISSUER}/.well-known/jwks"))
MEMTEST_WORKFLOW = "knyghty/personal-data/.github/workflows/memtest.yml@"


def memtest_caller(authorization: str | None) -> bool:
    """Whether the bearer is an OIDC token GitHub gave this repo's memtest workflow for this audience."""
    if not authorization or not authorization.startswith("Bearer "):
        return False
    token = authorization.removeprefix("Bearer ")
    try:
        claims = jwt.decode(
            token,
            MEMTEST_JWKS.get_signing_key_from_jwt(token).key,
            algorithms=["RS256"],
            audience="personal-data-memtest",
            issuer=MEMTEST_ISSUER,
        )
    except jwt.PyJWTError:
        return False
    return claims.get("repository") == "knyghty/personal-data" and str(claims.get("workflow_ref", "")).startswith(
        MEMTEST_WORKFLOW
    )


async def memtest(request: Request) -> PlainTextResponse:
    """POST: ask the host for a memtest with the body's NAME=value settings (see memtest.py); GET: its output so far,
    which ends with `memtest done`. Only the memtest workflow can call it, with the OIDC token GitHub gives its run."""
    if not await asyncio.to_thread(memtest_caller, request.headers.get("authorization")):
        return PlainTextResponse("unauthorized\n", status_code=401)
    if request.method == "GET":
        try:
            with open(MEMTEST_LOG) as f:
                return PlainTextResponse(f.read())
        except FileNotFoundError:
            return PlainTextResponse("")
    settings = (await request.body()).decode().strip()
    if not re.fullmatch(r"(?:(?:DUCKDB_[A-Z_]+|REF|COMPARE)=[A-Za-z0-9.]+(?: |$))*", settings):
        return PlainTextResponse("settings must be NAME=value pairs: DUCKDB_*, REF or COMPARE\n", status_code=400)
    if os.path.exists(MEMTEST_REQUEST):
        return PlainTextResponse("a memtest is already waiting\n", status_code=409)
    with contextlib.suppress(FileNotFoundError):
        os.remove(MEMTEST_LOG)
    with open(MEMTEST_REQUEST + ".tmp", "w") as f:
        f.write(settings + "\n")
    os.replace(MEMTEST_REQUEST + ".tmp", MEMTEST_REQUEST)
    return PlainTextResponse("requested\n", status_code=202)


async def rebuild(request: Request) -> PlainTextResponse:
    code, log = await asyncio.to_thread(build_sync, [], True, True)
    return PlainTextResponse(log, status_code=500 if code else 200)


def catalog_check() -> str:
    with connect() as con:
        con.execute("SELECT max(built_at) FROM build_info").fetchall()
    return "ok"


async def status(request: Request) -> JSONResponse:
    """Whether queries can read the catalog, when a build last succeeded, how long the current one has run, and how
    long the process has been up with the request that last counted as activity.

    The collector's `query_server` job checks this every hour and fails when the tables are stuck or the machine
    has not stopped for hours."""
    try:
        catalog = await asyncio.wait_for(asyncio.to_thread(catalog_check), timeout=30)
    except TimeoutError:
        catalog = "no answer within 30s"
    except duckdb.Error as e:
        catalog = str(e).splitlines()[0]
    succeeded = os.path.getmtime(BUILT) if os.path.exists(BUILT) else None
    try:
        with open(FAILURES) as f:
            failures = [line.rstrip("\n") for line in f if line.strip()]
    except OSError:
        failures = []
    building = build_started
    now = time.monotonic()
    return JSONResponse(
        {
            "catalog": catalog,
            "last_success": succeeded and time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(succeeded)),
            "last_exit": last_exit,
            "failures": failures,
            "building_seconds": building and round(time.time() - building),
            "up_seconds": round(now - started),
            "busy": busy(),
            "last_request": last_path,
            "idle_seconds": round(now - last_request),
            "machine_idle_seconds": round(now - last_machine),
        }
    )


async def ingest(request: Request) -> Response:
    """Queue the files the collector stored, as `{"message": ..., "paths": [...]}`, and build in the background."""
    body = await request.json()
    paths = [p for p in body.get("paths", []) if isinstance(p, str)]
    with pending_lock:
        pending.update(paths)
    work.set()
    print(f"ingest: {len(paths)} files: {body.get('message', '')}", file=sys.stderr, flush=True)
    return PlainTextResponse("queued\n", status_code=202)


# Paths other machines call. Their requests keep the server up for MACHINE_IDLE_SECONDS, not IDLE_SECONDS.
MACHINE_PATHS = {f"/{t}/{p}" for t in TOKENS for p in ("ingest", "status", "rebuild")} | {"/sql", "/health", "/memtest"}
MCP_METHOD = re.compile(rb'"method"\s*:\s*"([^"]+)"')


class Activity:
    """Remember when the last request came in, for the idle exit.

    On the MCP endpoint only tool calls count: connected clients ping and list tools all day, which would keep the
    machine running for nothing. Requests from other machines (MACHINE_PATHS) count only for MACHINE_IDLE_SECONDS.
    """

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        global last_request, last_machine, last_path
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path = scope["path"]
        for t in TOKENS:
            path = path.replace(t, "<token>")
        name = f"{scope['method']} {path}"
        if scope["path"] in MACHINE_PATHS:
            last_machine, last_path = time.monotonic(), name
            await self.app(scope, receive, send)
            last_machine = time.monotonic()
            return
        if not scope["path"].endswith("/mcp"):
            last_request, last_path = time.monotonic(), name
            await self.app(scope, receive, send)
            last_request = time.monotonic()
            return
        called = False

        async def peek():
            global last_request, last_path
            nonlocal called
            message = await receive()
            if m := MCP_METHOD.search(message.get("body", b"")):
                method = m.group(1).decode()
                if method == "tools/call":
                    called = True
                    last_request, last_path = time.monotonic(), f"{name} {method}"
            return message

        await self.app(scope, peek, send)
        if called:
            last_request = time.monotonic()


def idle() -> bool:
    """Whether nobody has asked for anything for IDLE_SECONDS and no machine for MACHINE_IDLE_SECONDS."""
    now = time.monotonic()
    return now - last_request > IDLE_SECONDS and now - last_machine > MACHINE_IDLE_SECONDS


server: uvicorn.Server | None = None


def watchdog() -> None:
    """Exit once the server has been idle for IDLE_SECONDS, so the machine stops; requests start it again."""
    awake = time.monotonic()
    while True:
        time.sleep(15)
        if server and not busy() and idle():
            print("idle, exiting", file=sys.stderr, flush=True)
            server.should_exit = True
            return
        # Say what keeps the machine running, so a machine that never stops shows why in the log.
        if time.monotonic() - awake > IDLE_SECONDS:
            awake = time.monotonic()
            print(
                f"awake: busy={busy()}, last request {last_path} {time.monotonic() - last_request:.0f}s ago",
                file=sys.stderr,
                flush=True,
            )


def report_start() -> None:
    """Send how long the wake took, from the machine's boot to the server being ready, as one transaction."""
    ready = time.time()
    try:
        boot, process = telemetry.boot_time(), telemetry.process_start()
    except OSError:  # not Linux
        return
    at = lambda t: datetime.fromtimestamp(t, UTC)  # noqa: E731
    txn = sentry_sdk.start_transaction(op="server.start", name="cold start", start_timestamp=at(boot))
    for op, name, start, end in (
        ("vm.boot", "machine boot to process start", boot, process),
        ("python.start", "interpreter start", process, STARTED),
        ("python.import", "imports and init", STARTED, IMPORTED),
        ("app.start", "app startup", IMPORTED, ready),
    ):
        txn.start_child(op=op, name=name, start_timestamp=at(start)).finish(end_timestamp=at(end))
    txn.finish(end_timestamp=at(ready))
    print(f"started: boot to ready {ready - boot:.1f}s, imports {IMPORTED - STARTED:.1f}s", file=sys.stderr, flush=True)


@asynccontextmanager
async def lifespan(app: Starlette):
    report_start()
    threading.Thread(target=worker, daemon=True).start()
    if IDLE_SECONDS:  # 0 keeps the server up, as on a host of its own
        threading.Thread(target=watchdog, daemon=True).start()
    # Catch up on files that arrived while the machine was stopped or restarting.
    work.set()
    async with mcp.session_manager.run():
        yield


def token_routes(token: str) -> list[Route]:
    """The machine routes under one token."""
    return [
        Route(f"/{token}/rebuild", rebuild, methods=["POST"]),
        Route(f"/{token}/ingest", ingest, methods=["POST"]),
        Route(f"/{token}/status", status),
    ]


mcp_app = mcp.streamable_http_app(
    stateless_http=True,
    json_response=True,
    # The secret path is the credential; the Host check is for servers bound to localhost.
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)
app = Starlette(
    routes=[
        Route("/health", lambda request: PlainTextResponse("ok")),
        *(r for t in TOKENS for r in token_routes(t)),
        Route("/sql", sql, methods=["POST"]),
        Route("/memtest", memtest, methods=["GET", "POST"]),
        *web.auth_routes(TOKEN),
        *(r for t in TOKENS[1:] for r in web.token_routes(t)),
        *web.map_routes(connect),
        *(Mount(f"/{t}", app=mcp_app) for t in TOKENS),  # serves /<token>/mcp
    ],
    lifespan=lifespan,
)
IMPORTED = time.time()

if __name__ == "__main__":
    config = uvicorn.Config(
        Activity(app),
        host=os.environ.get("HOST", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8080")),
        log_level="warning",
        # After the idle exit the listener is closed but the machine still counts as started, so the proxy neither
        # reaches it nor starts it: waiting out open connections left /mcp refused for 90 seconds.
        timeout_graceful_shutdown=5,
    )
    server = uvicorn.Server(config)
    server.run()
