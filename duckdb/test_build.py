"""Tests of build.py's incremental tables, on a plain DuckDB database in place of the lake.

Run with `python test_build.py` from duckdb/ (needs duckdb, numpy and sentry-sdk).
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

import duckdb

import build

READ = "read_json($files, columns = {k: 'INTEGER', v: 'VARCHAR'}, filename = true)"


class Incremental(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.dir.name)
        os.makedirs("raw/s/k")
        build.STATE = os.path.join(self.dir.name, "state.sqlite")
        self.con = duckdb.connect()
        self.con.execute("ATTACH ':memory:' AS lake; USE lake; CREATE SCHEMA staging")
        self.con.execute("CREATE TABLE staging._ingested (tbl VARCHAR, digest VARCHAR, filename VARCHAR)")
        self.con.execute("CREATE TABLE staging._built (tbl VARCHAR, digest VARCHAR, inputs VARCHAR)")
        self.state = build.State(self.con)
        self.time = 1_700_000_000

    def write(self, name: str, rows: list[tuple[int, str]]) -> None:
        path = f"raw/s/k/{name}.json"
        with open(path, "w") as f:
            f.write("\n".join(json.dumps({"k": k, "v": v}) for k, v in rows))
        self.time += 1  # a rewrite of the same size still changes the file's time
        os.utime(path, (self.time, self.time))

    def run_table(self, marker: str, select: str = "SELECT k, v") -> list[tuple]:
        stmt = f"-- incremental: raw/s/k/*.json\n{marker}\nCREATE OR REPLACE TABLE t AS\n{select} FROM {READ}"
        build.incremental(self.con, self.state, stmt, ["raw/s/k/*.json"])
        return self.con.execute("SELECT k, v FROM t ORDER BY ALL").fetchall()

    def test_append_reads_a_file_once(self) -> None:
        self.write("1", [(1, "a")])
        self.assertEqual(self.run_table(""), [(1, "a")])
        self.write("1", [(1, "b")])
        self.write("2", [(2, "c")])
        self.assertEqual(self.run_table(""), [(1, "a"), (2, "c")])

    def test_merge_later_file_wins_and_changed_file_is_read_again(self) -> None:
        self.write("1", [(1, "a"), (2, "a")])
        self.assertEqual(self.run_table("-- merge: k"), [(1, "a"), (2, "a")])
        self.write("2", [(2, "b"), (3, "b")])
        self.assertEqual(self.run_table("-- merge: k"), [(1, "a"), (2, "b"), (3, "b")])
        self.write("1", [(1, "c")])
        self.assertEqual(self.run_table("-- merge: k"), [(1, "c"), (2, "b"), (3, "b")])
        self.assertEqual(self.run_table("-- merge: k"), [(1, "c"), (2, "b"), (3, "b")])

    def test_first_keeps_the_earlier_row(self) -> None:
        self.write("1", [(1, "a")])
        self.assertEqual(self.run_table("-- first: k"), [(1, "a")])
        self.write("2", [(1, "b"), (2, "b")])
        self.assertEqual(self.run_table("-- first: k"), [(1, "a"), (2, "b")])

    def test_first_on_every_column_is_distinct(self) -> None:
        self.write("1", [(1, "a"), (1, None)])
        self.write("2", [(1, "a"), (1, None), (1, "b")])
        self.assertEqual(self.run_table("-- first: k, v", "SELECT DISTINCT k, v"), [(1, "a"), (1, "b"), (1, None)])

    def test_replace_by_filename_follows_a_rewritten_file(self) -> None:
        self.write("1", [(1, "a"), (2, "a")])
        self.write("2", [(2, "a")])
        marker, select = "-- replace: filename", "SELECT k, v, filename"
        self.assertEqual(self.run_table(marker, select), [(1, "a"), (2, "a"), (2, "a")])
        self.write("1", [(1, "b")])
        self.assertEqual(self.run_table(marker, select), [(1, "b"), (2, "a")])

    def test_replace_by_key_deletes_every_row_of_the_key(self) -> None:
        self.write("1", [(1, "a"), (1, "b"), (2, "a")])
        self.assertEqual(self.run_table("-- replace: k"), [(1, "a"), (1, "b"), (2, "a")])
        self.write("2", [(1, "c")])
        self.assertEqual(self.run_table("-- replace: k"), [(1, "c"), (2, "a")])

    def test_files_read_before_stamps_were_kept_are_not_read_again(self) -> None:
        self.write("1", [(1, "a")])
        self.assertEqual(self.run_table("-- merge: k"), [(1, "a")])
        self.state.unstamp("t")
        self.con.execute("UPDATE t SET v = 'kept'")
        self.assertEqual(self.run_table("-- merge: k"), [(1, "kept")])
        self.write("1", [(1, "b")])
        self.assertEqual(self.run_table("-- merge: k"), [(1, "b")])


class Memtest(unittest.TestCase):
    def test_a_source_without_files_is_not_a_failure(self) -> None:
        """memtest.py passes `failed:` only for what build.py counts as failed; the workflow fails on that word."""
        with tempfile.TemporaryDirectory() as d:
            shutil.copy(os.path.join(os.path.dirname(os.path.abspath(__file__)), "memtest.py"), d)
            lines = [
                'empty: IO Error: No files found that match the pattern "raw/empty/kind/**/*.json*"',
                "on_empty: Catalog Error: Table with name empty does not exist!",
                "broken: Conversion Error: Could not convert string 'x' to INT32",
                "  7s, peak 300 MB: fine",
            ]
            with open(os.path.join(d, "build.py"), "w") as f:
                f.write(f"import sys\nprint({chr(10).join(lines)!r}, file=sys.stderr)\n")
            env = {k: v for k, v in os.environ.items() if k not in ("MEMTEST_REQUEST", "MEMTEST_LOG", "REF", "COMPARE")}
            env.update(MEMTEST_DIR=os.path.join(d, "scratch"), RAW_ROOT=d)
            out = subprocess.run(
                [sys.executable, os.path.join(d, "memtest.py")], env=env, capture_output=True, text=True, check=True
            ).stdout.splitlines()
        self.assertIn("skipped: empty (IO Error)", out)
        self.assertIn("skipped: on_empty (Catalog Error)", out)
        self.assertEqual([line for line in out if line.startswith("failed: ")], ["failed: broken (Conversion Error)"])
        self.assertIn("  7s, peak 300 MB: fine", out)
        self.assertIn("build exit 0 after 0s", out)


if __name__ == "__main__":
    unittest.main()
