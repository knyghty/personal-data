"""Check that tables.sql keeps the build's memory from growing with the data. Run by CI: `python check_tables.py`.

A table that reads a source's files must read only the new ones (`-- incremental:`, see build.py and CLAUDE.md), or
be listed in whole_tables.txt as small enough to read whole on every build. No third way: a statement that reads a
whole directory costs more memory with every file the collector adds, until it runs the build out of memory.
"""

import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CREATE = re.compile(r"CREATE OR REPLACE TABLE (\S+) AS\s+(.*)", re.S)
GLOB = re.compile(r"'(raw/[^']+)'")
NAMED = re.compile(r"^(?:SET VARIABLE|CREATE OR REPLACE MACRO) (\w+)", re.M)
MARKER = re.compile(r"^-- incremental: (.+)$", re.M)
KEYED = re.compile(r"^-- (merge|first|replace): (.+)$", re.M)
# Incremental tables that let read_json work out the types, from before this check: every file of theirs has every
# field. Changing the statement would rebuild the table from all its files.
INFERRED = {"ha_history"}


def uses(stmt: str, name: str) -> bool:
    return f"getvariable('{name}')" in stmt or bool(re.search(rf"(?<![\w.]){name}\(", stmt))


def check(sql: str, whole: set[str]) -> list[str]:
    errors = []
    named: dict[str, bool] = {}  # variables and macros: whether they read raw files
    reading = set()
    created: set[str] = set()
    incremental: set[str] = set()
    for stmt in (s.strip() for s in re.split(r";\s*$", sql, flags=re.M) if s.strip()):
        code = "\n".join(line for line in stmt.splitlines() if not line.lstrip().startswith("--"))
        direct = bool(GLOB.search(code)) or any(reads and uses(code, name) for name, reads in named.items())
        create = CREATE.search(stmt)
        if not create:
            if m := NAMED.search(stmt):
                named[m.group(1)] = direct
            continue
        name = create.group(1)
        # A second statement for the same table replaces what the first built, which an incremental table cannot take:
        # its next batch meets the other statement's columns (wifi_network, 2026-12-20).
        if name in created and (name in incremental or MARKER.search(stmt)):
            errors.append(f"{name}: built by two statements, one of them incremental")
        created.add(name)
        if marker := MARKER.search(stmt):
            incremental.add(name)
            if "$files" not in code:
                errors.append(f"{name}: marked incremental but does not read $files")
            if GLOB.search(code):
                errors.append(f"{name}: marked incremental but also reads a whole directory")
            if len(KEYED.findall(stmt)) > 1:
                errors.append(f"{name}: more than one of merge, first and replace")
            # One batch alone cannot tell the type of a field that is missing or null in all of its files.
            for m in re.finditer(r"read_json\(\$files", code):
                call = code[m.start() : m.start() + 400]
                if "columns" not in call and "format = 'unstructured'" not in call and name not in INFERRED:
                    errors.append(f"{name}: read_json($files) without columns = {{...}}: name the fields, or use read_text")
            for pattern in marker.group(1).split():
                if not pattern.startswith("raw/"):
                    errors.append(f"{name}: incremental glob {pattern} is not under raw/")
        elif direct:
            reading.add(name)
            if name not in whole:
                errors.append(
                    f"{name}: reads a whole source on every build. Make it `-- incremental:` (CLAUDE.md, 'Memory'), "
                    "or, if the source stays small, add it to duckdb/whole_tables.txt with the reason."
                )
    errors += [f"{name}: in whole_tables.txt but no longer reads a whole source; remove the line" for name in sorted(whole - reading)]
    return errors


def main() -> int:
    with open(os.path.join(HERE, "tables.sql")) as f:
        sql = f.read()
    with open(os.path.join(HERE, "whole_tables.txt")) as f:
        whole = {line.split()[0] for line in f if line.strip() and not line.startswith("#")}
    errors = check(sql, whole)
    for error in errors:
        print(error, file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
