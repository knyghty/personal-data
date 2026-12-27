# /// script
# requires-python = ">=3.12"
# dependencies = ["duckdb==2.0.1", "numpy==2.5.5", "openpyxl==3.1.5", "pypdf[crypto]==6.1.1", "sentry-sdk==2.77.0"]
# ///
"""Build the tables in DuckLake from raw/ with the statements in tables.sql.

Run from the directory that holds raw/. LAKE_CATALOG is the SQLite catalog file and LAKE_DATA the directory or
s3:// prefix for the Parquet files; readers see each table change as one snapshot, never a half-built table.

A statement marked `-- incremental: <glob> ...` reads `$files`, batches of files it has not read before, and appends
to its table; it starts over when the query changes, while a changed glob list only reads the new files. A second
marker says what a row does when its key is already in the table: with `-- merge: <column>, ...` it replaces the old
row, with `-- first: <column>, ...` it is dropped, and with `-- replace: <column>, ...` a batch first deletes every row
that has one of its keys (`-- replace: filename`: a file's rows replace the rows read from it before). With one of
those three, a file whose size or time changed is read again; without, a file is read once. A table
marked `-- partition: <expr>, ...` is created empty, partitioned by those expressions, and then filled.
`-- option: <name> <value>` sets a DuckLake option on the table, such as target_file_size, when an incremental table is
created and before the daily merge.
Every other table is rebuilt only when its statement changed, the files its globs match changed, or a table it
reads was rebuilt in this run. A statement that reads no files and no tables runs every time.

A failed statement is printed and skipped; the exit status is 1 if any failed for a reason other than a source
without files or a table missing because of one. Those failures, one `<table>: <error>` line each, are written to
BUILD_FAILURES when it is set, so the query server can say which tables are broken.
"""

import glob
import hashlib
import os
import re
import sqlite3
import sys
import time
from contextlib import closing

import duckdb
import sentry_sdk

import telemetry
from sync import use_bucket

SQL =os.environ.get("TABLES_SQL", os.path.join(os.path.dirname(os.path.abspath(__file__)), "tables.sql"))
CATALOG = os.environ.get("LAKE_CATALOG", "lake.sqlite")
DATA = os.environ.get("LAKE_DATA", "lake/")
# What each table was last built from, in a plain SQLite file beside the catalog: kept in the lake, every record was
# two more snapshots, and each snapshot makes the next catalog read slower.
STATE = os.environ.get("BUILD_STATE", os.path.join(os.path.dirname(os.path.abspath(CATALOG)), "build_state.sqlite"))
BATCH_BYTES = 64 << 20
# The daily merge of small files rewrites whole tables and can need more memory than building them: it gets its own
# limit (DUCKDB_COMPACT_MEMORY_LIMIT, else the build's), and with COMPACT_HOUR_UTC set it runs in the first build from
# that hour on each day, so the day's largest use of memory comes at a known time.
COMPACT_MEMORY_LIMIT = os.environ.get("DUCKDB_COMPACT_MEMORY_LIMIT")
COMPACT_HOUR = os.environ.get("COMPACT_HOUR_UTC")
COMPACT_MAX_FILE_SIZE = os.environ.get("COMPACT_MAX_FILE_SIZE")  # bytes
# A statement that holds at least this much memory is printed with its peak, however quick it was.
PRINT_PEAK_MB = int(os.environ.get("BUILD_PRINT_PEAK_MB", "300"))
MARKER = re.compile(r"^-- incremental: (.+)$", re.M)
PARTITION = re.compile(r"^-- partition: (.+)$", re.M)
MERGE = re.compile(r"^-- merge: (.+)$", re.M)
FIRST = re.compile(r"^-- first: (.+)$", re.M)
REPLACE = re.compile(r"^-- replace: (.+)$", re.M)
OPTION = re.compile(r"^-- option: (\w+) (\S+)$", re.M)
CREATE = re.compile(r"CREATE OR REPLACE TABLE (\S+) AS\s+(.*)", re.S)
COMMENT = re.compile(r"^COMMENT ON TABLE (\S+) IS", re.M)
GLOB = re.compile(r"'((?:raw|duckdb)/[^']+)'")
VARIABLE = re.compile(r"^SET VARIABLE (\w+)", re.M)
MACRO = re.compile(r"^CREATE OR REPLACE MACRO (\w+)", re.M)


def statements(sql: str) -> list[str]:
    return [s.strip() for s in re.split(r";\s*$", sql, flags=re.M) if s.strip()]


# Part of every table's key: changing it rebuilds every table, incremental ones from all their files, as after a
# change to every statement. 2026-12-03: a full rebuild under the 1 GB build limit; 2026-12-03b: again, to measure
# the build after reading the big Withings and DNS files with read_raw.
EPOCH = "2026-12-03b"


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def key_of(text: str) -> str:
    """A table's key: its statement's digest, and the epoch."""
    return digest(EPOCH + text)


# Raw JSON shrinks about 11 times in zstd or gzip (9.15 GB to 0.6 to 0.86 GB, measured 2026-12-19); a batch counts a
# compressed file at 15 times its size, so it holds about as much JSON as a batch of plain files.
COMPRESSED = 15


def unpacked_size(f: str) -> int:
    """About how many bytes of JSON `f` holds: its size, or more for a compressed file."""
    size = os.path.getsize(f)
    return size * COMPRESSED if f.endswith((".zst", ".gz")) else size


def batches(files: list[str]):
    batch, size = [], 0
    for f in files:
        if batch and size + unpacked_size(f) > BATCH_BYTES:
            yield batch
            batch, size = [], 0
        batch.append(f)
        size += unpacked_size(f)
    if batch:
        yield batch


def sql_list(files: list[str]) -> str:
    return "[" + ", ".join("'" + f.replace("'", "''") + "'" for f in files) + "]"


def uses(stmt: str, name: str) -> bool:
    """Whether `stmt` reads the variable (`getvariable('<name>')`) or calls the macro (`<name>(`)."""
    return f"getvariable('{name}')" in stmt or bool(re.search(rf"(?<![\w.]){name}\(", stmt))


def globs(stmt: str, names: dict[str, list[str]]) -> list[str]:
    """The globs `stmt` names, directly or through a variable or macro it uses."""
    found = GLOB.findall(stmt)
    for name, patterns in names.items():
        if uses(stmt, name):
            found += patterns
    return sorted(set(found))


def inputs(patterns: list[str]) -> str:
    """Count, total size and newest change of the files each glob matches."""
    parts = []
    for pattern in patterns:
        stats = [os.stat(f) for f in glob.glob(pattern, recursive=True)]
        newest = max((s.st_mtime_ns for s in stats), default=0)
        parts.append(f"{pattern}:{len(stats)}:{sum(s.st_size for s in stats)}:{newest}")
    return digest("\n".join(parts))


def reads(stmt: str, tables: list[str]) -> list[str]:
    """The tables built earlier in this file that `stmt` names outside strings and comments."""
    # One pass, so an apostrophe in a comment does not open a string and a -- in a string does not open a comment.
    code = re.sub(r"--[^\n]*|'(?:[^']|'')*'", lambda m: "''" if m.group(0).startswith("'") else "", stmt)
    return [t for t in tables if re.search(rf"(?<![\w.]){re.escape(t)}(?![\w(])", code)]


def pdf_pages(path: str) -> list[str]:
    """The text of each page of the PDF at `path`, for tables.sql. An unreadable file has no pages."""
    try:
        from pypdf import PdfReader  # here, so a build that reads no PDF does not hold the library in memory

        return [page.extract_text() or "" for page in PdfReader(path).pages]
    except Exception as e:  # a damaged or password-protected file must not fail the build
        print(f"pdf_pages: {path}: {e}", file=sys.stderr)
        return []


def xlsx_pages(path: str) -> list[str]:
    """One page per sheet of the workbook at `path`, for tables.sql: the sheet's name on the first line, then its
    non-empty rows with cells separated by tabs. Formulas give the value Excel last saved, not the formula. An
    unreadable file has no pages."""
    try:
        from openpyxl import load_workbook  # here, like PdfReader

        book = load_workbook(path, read_only=True, data_only=True)
    except Exception as e:  # a damaged or encrypted file must not fail the build
        print(f"xlsx_pages: {path}: {e}", file=sys.stderr)
        return []
    pages = []
    with closing(book):
        for sheet in book.worksheets:
            lines = [sheet.title]
            for row in sheet.iter_rows(values_only=True):
                cells = ["" if v is None else str(v) for v in row]
                while cells and not cells[-1]:
                    cells.pop()
                if cells:
                    lines.append("\t".join(cells))
            pages.append("\n".join(lines))
    return pages


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    # Extensions from a read-only directory, as the Nix package ships them, instead of downloading them.
    if directory := os.environ.get("DUCKDB_EXTENSION_DIRECTORY"):
        con.execute(f"SET extension_directory = '{directory}'")
    # DuckDB needs numpy to call a Python function from SQL.
    for function in (pdf_pages, xlsx_pages):
        con.create_function(
            function.__name__, function, [duckdb.sqltype("VARCHAR")], duckdb.list_type(duckdb.sqltype("VARCHAR"))
        )
    # read_json can type a timestamp with an offset as one without; cast to TIMESTAMPTZ, that is then read as UTC.
    con.execute("SET TimeZone = 'UTC'")
    # The build reads each table's Parquet files from the bucket once; caching them only takes the memory it needs.
    con.execute("SET enable_external_file_cache = false")
    # CREATE TABLE AS keeps every row in its input order unless told otherwise, which holds far more in memory on the
    # big tables (ha_history, dns_query). Tables that need an order say ORDER BY, which still holds.
    con.execute("SET preserve_insertion_order = false")
    # Home, for km_from_home in tables.sql, from the environment so it stays out of the code.
    # Without them, distances from home are NULL.
    for name in ("HOME_LAT", "HOME_LON"):
        if value := os.environ.get(name):
            con.execute(f"SET VARIABLE {name.lower()} = {float(value)}")
    # The build may use more than the queries the server answers meanwhile: DUCKDB_BUILD_* wins over DUCKDB_*.
    for key in ("memory_limit", "threads"):
        if value := os.environ.get("DUCKDB_BUILD_" + key.upper()) or os.environ.get("DUCKDB_" + key.upper()):
            con.execute(f"SET {key} = '{value}'")
    if DATA.startswith("s3://"):
        use_bucket(con)
    # In WAL mode readers never block the build's commits, and the build never blocks readers. In the default rollback
    # mode one reader that never finishes stalls every build and, through the build's pending write, every query.
    with closing(sqlite3.connect(CATALOG, timeout=60)) as db:
        db.execute("PRAGMA journal_mode = WAL")
    # No data inlining: small inserts would go into the catalog, and DuckLake 1.5.6 cannot read JSON[] columns back
    # from there ("Failed to read inlined data ... Malformed JSON").
    # The catalog stays in DuckLake format 1.0, which DuckDB 1.5 can read too, so an upgrade to 2.0 can be undone.
    con.execute(
        f"ATTACH 'ducklake:sqlite:{CATALOG}' AS lake "
        f"(DATA_PATH '{DATA}', DATA_INLINING_ROW_LIMIT 0, DUCKLAKE_VERSION '1.0'); USE lake"
    )
    con.execute("CREATE SCHEMA IF NOT EXISTS staging")
    con.execute("CREATE TABLE IF NOT EXISTS staging._ingested (tbl VARCHAR, digest VARCHAR, filename VARCHAR)")
    con.execute("CREATE TABLE IF NOT EXISTS staging._built (tbl VARCHAR, digest VARCHAR, inputs VARCHAR)")
    # A partitioned table whose fill failed leaves its __new work table behind.
    for schema, table in con.execute(
        "SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = 'lake' AND table_name LIKE '%\\_\\_new' ESCAPE '\\'"
    ).fetchall():
        con.execute(f"DROP TABLE {schema}.{table}")
    return con


class State:
    """The build records: `tbl -> (digest, inputs)`, written at once, outside the lake."""

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self.db = sqlite3.connect(STATE, timeout=60, isolation_level=None)
        self.db.execute("CREATE TABLE IF NOT EXISTS built (tbl TEXT PRIMARY KEY, digest TEXT, inputs TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS read (tbl TEXT, filename TEXT, stamp TEXT, PRIMARY KEY (tbl, filename))")
        if not self.db.execute("SELECT count(*) FROM built").fetchone()[0]:
            # First run: take over the records the lake kept.
            rows = con.execute("SELECT tbl, digest, inputs FROM staging._built").fetchall()
            self.db.executemany("INSERT OR REPLACE INTO built VALUES (?, ?, ?)", rows)

    def all(self) -> dict[str, tuple[str, str]]:
        return {r[0]: (r[1], r[2]) for r in self.db.execute("SELECT tbl, digest, inputs FROM built")}

    def get(self, tbl: str) -> tuple[str, str] | None:
        row = self.db.execute("SELECT digest, inputs FROM built WHERE tbl = ?", [tbl]).fetchone()
        return (row[0], row[1]) if row else None

    def set(self, tbl: str, digest: str, inputs: str) -> None:
        self.db.execute("INSERT OR REPLACE INTO built VALUES (?, ?, ?)", [tbl, digest, inputs])

    def forget(self, tbl: str) -> None:
        self.db.execute("DELETE FROM built WHERE tbl = ?", [tbl])

    def stamps(self, tbl: str) -> dict[str, str]:
        """The size and time each file had when the incremental table `tbl` read it."""
        return dict(self.db.execute("SELECT filename, stamp FROM read WHERE tbl = ?", [tbl]))

    def stamp(self, tbl: str, files: dict[str, str]) -> None:
        self.db.executemany("INSERT OR REPLACE INTO read VALUES (?, ?, ?)", [[tbl, f, s] for f, s in files.items()])

    def unstamp(self, tbl: str) -> None:
        self.db.execute("DELETE FROM read WHERE tbl = ?", [tbl])


def existing(con: duckdb.DuckDBPyConnection) -> set[str]:
    """Every table in the lake, by name and by schema.name."""
    rows = con.execute(
        "SELECT table_name, schema_name || '.' || table_name FROM duckdb_tables() WHERE database_name = 'lake'"
    ).fetchall()
    return {name for row in rows for name in row}


def exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    found = con.execute(
        "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake' AND "
        "(table_name = ? OR schema_name || '.' || table_name = ?)",
        [name, name],
    ).fetchall()
    return found[0][0] > 0


def create(con: duckdb.DuckDBPyConnection, stmt: str, name: str, body: str) -> None:
    """Replace the table; with a partition marker, create it empty and partitioned first, then fill it."""
    if not (m := PARTITION.search(stmt)):
        con.execute(stmt)
        return
    work = name + "__new"
    con.execute(f"DROP TABLE IF EXISTS {work}")
    con.execute(f"CREATE TABLE {work} AS SELECT * FROM ({body}) LIMIT 0")
    con.execute(f"ALTER TABLE {work} SET PARTITIONED BY ({m.group(1)})")
    con.execute(f"INSERT INTO {work} {body}")
    con.begin()
    con.execute(f"DROP TABLE IF EXISTS {name}")
    con.execute(f"ALTER TABLE {work} RENAME TO {name.split('.')[-1]}")
    con.commit()


def set_options(con: duckdb.DuckDBPyConnection, name: str, pairs: list[tuple[str, str]]) -> None:
    """Set DuckLake options on a table that is committed."""
    schema, table = name.split(".") if "." in name else ("main", name)
    for key, value in pairs:
        con.execute(f"CALL lake.set_option('{key}', '{value}', schema => '{schema}', table_name => '{table}')")


def stamp_of(path: str) -> str:
    stat = os.stat(path)
    return f"{stat.st_size}:{stat.st_mtime_ns}"


def columns(marker: re.Pattern[str], stmt: str) -> list[str]:
    return [k.strip() for k in m.group(1).split(",")] if (m := marker.search(stmt)) else []


def incremental(con: duckdb.DuckDBPyConnection, state: State, stmt: str, patterns: list[str]) -> bool:
    """Add the files not read before, and with a key marker the files that changed. Returns whether the table changed."""
    if not (m := CREATE.search(stmt)):
        raise ValueError(f"incremental statement is not CREATE OR REPLACE TABLE ... AS: {stmt[:60]}")
    name, body = m.groups()
    merge, first, replace = columns(MERGE, stmt), columns(FIRST, stmt), columns(REPLACE, stmt)
    # The server fetches tables.sql from main before a deploy brings the build.py that knows `first` and `replace`;
    # that build appends such a table's rows without their rule. With the rule in the key, this build starts it over.
    key = key_of(m.group(0) + "".join(f"\n{rule}: {keys}" for rule, keys in (("first", first), ("replace", replace)) if keys))
    stale = con.execute(
        "SELECT count(*) FROM staging._ingested WHERE tbl = ? AND digest <> ?", [name, key]
    ).fetchall()[0][0]
    if stale:
        con.execute(f"DROP TABLE IF EXISTS {name}")
        con.execute("DELETE FROM staging._ingested WHERE tbl = ?", [name])
    seen = {r[0] for r in con.execute("SELECT filename FROM staging._ingested WHERE tbl = ?", [name]).fetchall()}
    if not seen:
        con.execute(f"DROP TABLE IF EXISTS {name}")  # built in full before, or never
        state.unstamp(name)
    found = {f for p in patterns for f in glob.glob(p, recursive=True)}
    changed: set[str] = set()
    if merge or first or replace:
        # Reading a file again is safe with a key, and a source that writes a file again under the same name (a
        # Withings day) would otherwise keep its first version for good.
        stamps = state.stamps(name)
        changed = {f for f in found & seen if f in stamps and stamps[f] != stamp_of(f)}
        # Files read before stamps were kept count as read in their present state.
        state.stamp(name, {f: stamp_of(f) for f in found & seen if f not in stamps})
    files = sorted((found - seen) | changed)
    for batch in batches(files):
        query = body.replace("$files", sql_list(batch))
        read = {f: stamp_of(f) for f in batch}
        if not exists(con, name):
            partitioned = PARTITION.search(stmt)
            con.execute(f"CREATE TABLE {name} AS SELECT * FROM ({query}) LIMIT 0")
            if partitioned:
                con.execute(f"ALTER TABLE {name} SET PARTITIONED BY ({partitioned.group(1)})")
            set_options(con, name, OPTION.findall(stmt))
        if replace:
            # Held in a temporary table, so the files are parsed once for the delete and the insert.
            con.execute(f"CREATE OR REPLACE TEMP TABLE batch__ AS {query}")
        con.begin()
        if merge:
            # Later files win: a row whose key is already in the table replaces it.
            on = " AND ".join(f"t.{k} IS NOT DISTINCT FROM s.{k}" for k in merge)
            con.execute(
                f"MERGE INTO {name} AS t USING ({query}) AS s ON {on} "
                "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
            )
        elif first:
            # Earlier files win: a row whose key is already in the table is dropped.
            on = " AND ".join(f"t.{k} IS NOT DISTINCT FROM s.{k}" for k in first)
            con.execute(
                f"INSERT INTO {name} BY NAME SELECT * FROM ({query}) AS s "
                f"WHERE NOT EXISTS (SELECT 1 FROM {name} AS t WHERE {on})"
            )
        elif replace:
            keys = ", ".join(replace)
            con.execute(f"DELETE FROM {name} WHERE ({keys}) IN (SELECT DISTINCT {keys} FROM batch__)")
            con.execute(f"INSERT INTO {name} BY NAME SELECT * FROM batch__")
        else:
            con.execute(f"INSERT INTO {name} BY NAME {query}")
        if fresh := [[name, key, f] for f in batch if f not in changed]:
            con.executemany("INSERT INTO staging._ingested VALUES (?, ?, ?)", fresh)
        con.commit()
        state.stamp(name, read)
        if replace:
            con.execute("DROP TABLE batch__")
    print(f"{name}: {len(files)} new files", file=sys.stderr)
    return bool(files or stale)


def main() -> int:
    """Build every table, as one Sentry transaction in the server's build trace when it passes SENTRY_TRACE."""
    telemetry.init("build")
    headers = {"sentry-trace": os.environ.get("SENTRY_TRACE", ""), "baggage": os.environ.get("SENTRY_BAGGAGE", "")}
    txn = sentry_sdk.continue_trace(headers, op="build.tables", name="build.py")
    with sentry_sdk.start_transaction(txn):
        code, peak = build()
        txn.set_status("ok" if code == 0 else "internal_error")
        # To size the machine: the build holds the most memory of anything on it.
        txn.set_data("peak_rss_mb", peak)
    return code


def build() -> tuple[int, int]:
    """Returns the exit status and the build's peak memory in MB."""
    with sentry_sdk.start_span(op="db.connect", name="attach catalog"):
        con = connect()
    state = State(con)
    built = state.all()
    # For build_info: what the build before this one and the last daily merge held at their peak, to size the machine.
    previous, merged = state.get("build_peak"), state.get("merge_peak")
    con.execute(f"SET VARIABLE previous_build_peak_mb = {int(previous[1]) if previous else 'NULL'}")
    merge_at, merge_peak = merged[1].split(":") if merged else ("NULL", "NULL")
    con.execute(f"SET VARIABLE last_merge_at = {merge_at}; SET VARIABLE last_merge_peak_mb = {merge_peak}")
    # Asking the catalog whether a table exists after a commit reloads the whole catalog, about 25 seconds each time:
    # read the tables once and keep the set up to date instead.
    present = existing(con)
    tables: list[str] = []
    names: dict[str, list[str]] = {}  # variables and macros, with the globs they read
    definitions: dict[str, str] = {}  # their statements, with those of the variables and macros they use
    rebuilt: set[str] = set()
    failed: list[str] = []
    options: dict[str, list[tuple[str, str]]] = {}  # DuckLake options of tables, from `-- option:` lines
    with open(SQL) as f:
        sql = f.read()
    # Each statement's own peak, with the peak reset before it (Linux): the table that needs the memory shows as itself
    # rather than as every table after it.
    peak = telemetry.peak_mb()
    for stmt in statements(sql):
        started = time.monotonic()
        telemetry.reset_peak()
        create_m, comment_m = CREATE.search(stmt), COMMENT.search(stmt)
        name = create_m.group(1) if create_m else comment_m.group(1) if comment_m else None
        # One span per table statement; comments, macros and variables are too quick to be worth one.
        span = sentry_sdk.start_span(op="build.table", name=name) if create_m and name else None
        was_rebuilt, was_failed = name in rebuilt, len(failed)
        ordered = False
        record = None
        try:
            # Macros live in this session only, so they never add a snapshot to the catalog.
            text = stmt.replace("CREATE OR REPLACE MACRO", "CREATE OR REPLACE TEMP MACRO")
            # row_number() OVER () numbers rows in the order the files hold them (macrofactor), which needs the order kept.
            ordered = "row_number() OVER ()" in stmt
            if ordered:
                con.execute("SET preserve_insertion_order = true")
            if (m := MARKER.search(stmt)) and name:
                if incremental(con, state, text, m.group(1).split()):
                    rebuilt.add(name)
            elif create_m and name:
                patterns = globs(stmt, names)
                # A changed macro or variable changes the key of every table that uses it.
                used = "".join(text for n, text in definitions.items() if uses(stmt, n))
                key, seen = key_of(stmt + used), inputs(patterns)
                deps = reads(stmt, tables)
                static = not patterns and not deps
                # A table built by two statements, the second reading the first, keeps a record per statement.
                record = f"{name}#{tables.count(name)}"
                if static or built.get(record) != (key, seen) or rebuilt & set(deps) or name not in present:
                    create(con, text, name, create_m.group(2))
                    present.add(name)
                    state.set(record, key, seen)
                    rebuilt.add(name)
            elif comment_m and name:
                key = key_of(stmt)
                if name in rebuilt or built.get("comment:" + name, (None,))[0] != key:
                    con.execute(text)
                    state.set("comment:" + name, key, "")
            else:
                if v := VARIABLE.search(stmt) or MACRO.search(stmt):
                    names[v.group(1)] = globs(stmt, names)
                    definitions[v.group(1)] = stmt + "".join(
                        text for n, text in definitions.items() if uses(stmt, n)
                    )
                con.execute(text)
        except duckdb.Error as e:
            try:
                con.rollback()
            except duckdb.Error:
                pass  # no transaction was open
            # A source without files yet fails its table, and then the tables and comments built on it.
            line = f"{name or stmt[:60]}: {str(e).splitlines()[0]}"
            if "No files found" not in str(e) and "does not exist" not in str(e):
                failed.append(line)
            # Without its record the table is built again by the next build, and stays listed as failed until it
            # succeeds. With the record kept, a table whose files had not changed was skipped from then on: it stayed
            # stale and the next build's list of failures no longer named it (apple_heart_rate, 2026-12-10 to 12-20).
            if record:
                state.forget(record)
            print(line, file=sys.stderr)
            # The machine's log is the only other place the error shows; on the span it can be read in Sentry.
            if span:
                span.set_data("error", str(e)[:1000])
        if ordered:
            con.execute("SET preserve_insertion_order = false")
        if create_m and name:
            tables.append(name)
            if found := OPTION.findall(stmt):
                options[name] = found
        stmt_peak = telemetry.peak_since_reset_mb()
        peak = max(peak, stmt_peak)
        if span:
            span.set_data("rebuilt", name in rebuilt and not was_rebuilt)
            span.set_data("incremental", bool(MARKER.search(stmt)))
            span.set_data("peak_mb", stmt_peak)
            if len(failed) > was_failed:
                span.set_status("internal_error")
            span.finish()
        if (took := time.monotonic() - started) > 5 or stmt_peak >= PRINT_PEAK_MB:
            print(f"  {took:.0f}s, peak {stmt_peak} MB: {name or stmt.splitlines()[-1][:80]}", file=sys.stderr, flush=True)
    print(f"rebuilt {len(rebuilt)} of {len(tables)} tables: {', '.join(sorted(rebuilt))}", file=sys.stderr)
    write_failures(failed)
    telemetry.reset_peak()
    compact_started = time.monotonic()
    with sentry_sdk.start_span(op="build.compact", name="compact") as span:
        if error := compact(con, state, options):
            failed.append(error)
            print(error, file=sys.stderr)
            span.set_status("internal_error")
            write_failures(failed)
    con.close()
    compact_peak = telemetry.peak_since_reset_mb()
    print(f"compacted in {time.monotonic() - compact_started:.0f}s, peak {compact_peak} MB", file=sys.stderr)
    peak = max(peak, compact_peak)
    print(f"build peak {peak} MB", file=sys.stderr)
    state.set("build_peak", "", str(peak))
    return (1 if failed else 0), peak


def write_failures(failed: list[str]) -> None:
    if path := os.environ.get("BUILD_FAILURES"):
        with open(path + ".tmp", "w") as f:
            f.write("".join(line + "\n" for line in failed))
        os.replace(path + ".tmp", path)


def merge_due(last: float | None, now: float) -> bool:
    """Whether the daily merge should run: a day after the last one, or with COMPACT_HOUR_UTC set, when the last one
    was before the most recent start of that hour."""
    if last is None:
        return True
    if not COMPACT_HOUR:
        return now - last >= 86400
    start = now - (now - int(COMPACT_HOUR) * 3600) % 86400
    return last < start


def compact(con: duckdb.DuckDBPyConnection, state: State, options: dict[str, list[tuple[str, str]]]) -> str | None:
    """After every build, expire snapshots older than an hour; once a day, also merge small files and delete the
    files nothing lists. Returns the error of a merge that failed, as a line for the build's failures.

    Every rebuilt table and every incremental batch adds a snapshot, a table version and files, and reading the
    catalog after a commit or on ATTACH gets slower with each one: a day's 20,000 snapshots made a rebuilt table
    cost about 25 seconds of catalog reads, and a week of them made ATTACH take 30 seconds and an expiry 90 minutes.
    An hour's worth expires in seconds.
    """
    con.execute("CALL ducklake_expire_snapshots('lake', older_than => now() - INTERVAL 1 HOUR)")
    con.execute("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)")
    last = state.get("compacted")
    if not merge_due(float(last[1]) if last else None, time.time()):
        return None
    limit = con.execute("SELECT current_setting('memory_limit')").fetchall()[0][0]
    tables = con.execute(
        "SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = 'lake' ORDER BY ALL"
    ).fetchall()
    # Files this large already are left alone: merging them into files of DuckLake's target size (512 MB) only
    # rewrites data that is fine as it is, and holds the most memory of anything in the build.
    size = f", max_file_size => {int(COMPACT_MAX_FILE_SIZE)}" if COMPACT_MAX_FILE_SIZE else ""
    errors = []
    merge_peak = 0
    # Again every day, for a table made before its `-- option:` lines were written.
    for name, pairs in options.items():
        try:
            set_options(con, name, pairs)
        except duckdb.Error as e:
            errors.append(f"{name}: options: {str(e).splitlines()[0]}")
    try:
        if COMPACT_MEMORY_LIMIT:
            con.execute(f"SET memory_limit = '{COMPACT_MEMORY_LIMIT}'")
        # A table at a time, so one that fails does not keep the others from merging, and its peak is its own.
        for schema, table in tables:
            started = time.monotonic()
            telemetry.reset_peak()
            try:
                con.execute(f"CALL ducklake_merge_adjacent_files('lake', '{table}', schema => '{schema}'{size})")
            except duckdb.Error as e:
                errors.append(f"{schema}.{table}: {str(e).splitlines()[0]}")
            took, table_peak = time.monotonic() - started, telemetry.peak_since_reset_mb()
            merge_peak = max(merge_peak, table_peak)
            if took > 5 or table_peak >= PRINT_PEAK_MB:
                print(f"  {took:.0f}s, peak {table_peak} MB: merge {schema}.{table}", file=sys.stderr, flush=True)
        # A build killed before its commit leaves files that no snapshot lists. Only one build runs at a time.
        con.execute("CALL ducklake_delete_orphaned_files('lake', older_than => now() - INTERVAL 1 DAY)")
    except duckdb.Error as e:
        errors.append(str(e).splitlines()[0])
    finally:
        con.execute(f"SET memory_limit = '{limit}'")
    state.set("merge_peak", "", f"{time.time():.0f}:{merge_peak}")
    if errors:
        # Not recorded as done, so the next build tries again.
        return f"compact: {'; '.join(errors)}"
    state.set("compacted", "", str(time.time()))
    return None


if __name__ == "__main__":
    sys.exit(main())
