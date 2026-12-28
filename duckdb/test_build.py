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


class MediaLog(unittest.TestCase):
    """The statements of tables.sql that build media_play and add its unscrobbled plays to music_play."""

    def setUp(self) -> None:
        with open(os.path.join(os.path.dirname(os.path.abspath(build.__file__)), "tables.sql")) as f:
            statements = build.statements(f.read())
        self.media_play = next(s for s in statements if "CREATE OR REPLACE TABLE media_play AS" in s)
        self.name_key = next(s for s in statements if "CREATE OR REPLACE MACRO name_key" in s)
        self.music_play = [s for s in statements if "CREATE OR REPLACE TABLE music_play AS" in s][-1]
        self.con = duckdb.connect()
        self.con.execute("SET TimeZone = 'UTC'")
        self.con.execute(
            "CREATE TABLE media_now_playing (device_uuid VARCHAR, device VARCHAR, platform VARCHAR, ts TIMESTAMPTZ, "
            "state INTEGER, title VARCHAR, artist VARCHAR, album VARCHAR, duration_s DOUBLE, media_type VARCHAR, "
            "app VARCHAR, output VARCHAR)"
        )
        self.con.execute(
            "CREATE TABLE music_play (ts TIMESTAMPTZ, artist VARCHAR, album VARCHAR, track VARCHAR, source VARCHAR)"
        )

    def event(self, platform: str, time: str, state: int, title: str, duration: int) -> None:
        self.con.execute(
            "INSERT INTO media_now_playing VALUES ($1, $1, $1, $2, $3, $4, 'R.E.M.', NULL, $5, 'Music', "
            "'com.apple.Music', NULL)",
            [platform, f"2026-12-16 {time}+00", state, title, duration],
        )

    def scrobble(self, time: str, title: str) -> None:
        self.con.execute("INSERT INTO music_play VALUES ($1, 'R.E.M.', NULL, $2, 'lastfm')", [f"2026-{time}+00", title])

    def added(self) -> list[tuple]:
        for stmt in (self.media_play, self.name_key, self.music_play, self.music_play):  # twice: no row is added again
            self.con.execute(stmt)
        return self.con.execute(
            "SELECT strftime(ts, '%H:%M:%S'), track FROM music_play WHERE source = 'media_log' ORDER BY ts"
        ).fetchall()

    def test_time_goes_to_the_track_that_played(self) -> None:
        self.event("macos", "13:52:16", 1, "Nightswimming", 257)
        self.event("macos", "13:56:35", 1, "Find the River", 232)
        self.event("macos", "13:56:35", 3, "Nightswimming", 257)
        self.event("macos", "13:57:43", 2, "Find the River", 232)
        self.event("macos", "15:00:00", 2, "Drive", 271)  # a pause alone is not a play
        self.assertEqual(self.added(), [("13:52:16", "Nightswimming"), ("13:56:35", "Find the River")])
        played = self.con.execute("SELECT title, played_s FROM media_play ORDER BY start_ts").fetchall()
        self.assertEqual(played, [("Nightswimming", 257), ("Find the River", 68), ("Drive", 0)])

    def test_watch_copy_counts_once_and_scrobbles_match(self) -> None:
        for platform, start, end in (("ios", "10:00:00", "10:04:00"), ("watchos", "10:01:00", "10:05:00")):
            self.event(platform, start, 1, "Drive (Remastered)", 240)
            self.event(platform, end, 3, "Drive (Remastered)", 240)
        self.event("ios", "11:00:00", 1, "Ignoreland", 240)
        self.event("ios", "11:04:00", 1, "Try Not To Breathe", 240)
        self.event("ios", "11:08:00", 1, "Star Me Kitten", 240)
        self.event("ios", "11:08:20", 3, "Star Me Kitten", 240)  # too short to count
        self.scrobble("12-16 11:15:00", "Ignoreland (2017 Remaster)")
        self.scrobble("12-16 20:30:00", "Try Not to Breathe")
        self.assertEqual(self.added(), [("10:00:00", "Drive (Remastered)")])

    def test_a_scrobble_matches_one_play(self) -> None:
        for start, end in (("10:00:00", "10:04:00"), ("10:10:00", "10:14:00")):
            self.event("macos", start, 1, "Drive", 240)
            self.event("macos", end, 3, "Drive", 240)
            self.event("macos", end, 1, "Interlude", 20)
        self.scrobble("12-16 10:10:01", "Drive")
        self.assertEqual(self.added(), [("10:00:00", "Drive")])


if __name__ == "__main__":
    unittest.main()
