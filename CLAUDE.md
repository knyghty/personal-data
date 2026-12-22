# personal-data

A Rust collector (`collector/`) stores every source's replies as files under `raw/<source>/<kind>/YYYY/MM/DD/`; the
query server (`duckdb/`) builds DuckLake tables from them with `duckdb/tables.sql`, run by `duckdb/build.py`, and
serves them over MCP. README.md describes the rest.

## Memory: a table must not cost more as its source grows

The build runs in 512 MB (`DUCKDB_BUILD_MEMORY_LIMIT`, one thread) and has to keep fitting for years. A statement that
reads a whole directory (`read_json('raw/x/y/**/*.json*')`) parses every file ever stored on every build, so its memory
and time grow with each file the collector adds until the table fails. CI (`duckdb/check_tables.py`) therefore fails
for any table that reads a whole source unless it is listed in `duckdb/whole_tables.txt`.

When you add a source or a table:

1. Make the table incremental unless the source is tiny for good (a hand-dropped export, a list of a few rows): put
   `-- incremental: raw/<source>/<kind>/**/*.json*` above the `CREATE OR REPLACE TABLE` and read `$files` in place of
   the glob. build.py then reads only files it has not read, in 64 MB batches, and appends the rows.
2. Say what a row does when its key is already there, with one more marker line:
   - `-- merge: <key columns>`: the later file's row replaces it (re-fetched windows, corrections).
   - `-- first: <key columns>`: the row is dropped (first copy wins; with every column as the key this is
     `SELECT DISTINCT` across files).
   - `-- replace: <columns>`: the batch first deletes every row with one of its key values (a push that replaces a
     whole window; `-- replace: filename` for a source that writes a file again under the same name).
   - none: every file is read once and appended. Only for files that never overlap.
   The statement still has to dedupe within its own batch (`QUALIFY`, `DISTINCT`): the marker only settles a batch
   against the table.
3. If the rule is not "a later file wins" or "the first file wins" (a forecast that beats an archive, events and
   removals, sums over overlapping files), read the files once into a `staging.<name>` table (incremental, one row
   per parsed row, with `filename` or `fetched_at`), and build the real table from that with plain SQL. See
   `staging.weather_hour_file` and `staging.calendar_item`.
4. "A later file wins" is only true if file names sort in fetch order. The collector names files by fetch time
   unless a source says otherwise; a source named by data period (a backfill) needs a staging table or a check.
5. Name the fields: `read_json($files, columns = {...})`, or `read_raw($files)` with a typed `json_transform` for
   files over a few MB. One batch alone cannot infer the type of a field that is missing or null in all its files,
   and read_json holds buffers of twice the largest object for every file it reads.
6. Use shapes that can spill to disk. Newest row per key over a big table:
   `QUALIFY key IS DISTINCT FROM lag(key) OVER (ORDER BY key, filename DESC)`. Not `arg_max(struct, ...)`,
   `DISTINCT ON` or `row_number() OVER (PARTITION BY key ...)` over millions of keys: their per-key state stays in
   memory. Unnest in the select list, not with a lateral join, so no row carries a whole file.
7. Only if the source stays under about 30 MB in all and 1.5 MB of new files a fortnight may the table read it whole:
   add it to `duckdb/whole_tables.txt` under a line that says why.

Before merging a change to `tables.sql` or `build.py`, dispatch the `memtest` workflow on the branch (`ref` defaults
to the dispatched commit, `compare` is on): scriptorium rebuilds every table into a scratch lake with that commit at
the production limits, and the job prints each statement's peak memory and every table that failed, and names the
tables whose rows differ from the live ones. No statement should peak far above the others (about 450 MB is normal,
the limit plus Python), and a changed table should hold the same rows unless the change meant otherwise. The job log
is public: it prints table names, row counts and peaks, never data.

`python duckdb/test_build.py` tests the incremental modes; `python duckdb/check_tables.py` is the CI check.
