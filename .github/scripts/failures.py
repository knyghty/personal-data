# Run on the query server through `fly-ops failures`: the tables the last finished build failed, by name and kind of
# error only, because the job log is public and an error's text can quote data.
import os, re

path = os.path.join(os.environ.get("DATA_ROOT", "/data"), ".build_failures")
lines = open(path).read().splitlines() if os.path.exists(path) else []
for line in lines:
    m = re.match(r"^([\w.]+): ((?:[A-Za-z]+ )*Error|[A-Za-z]+Exception)?(?:.*?(Out of Memory|does not exist|No files found|Conflict|constraint|Binder|Conversion|Invalid Input))?", line)
    print(f"failed: {m.group(1)} ({m.group(2) or 'error'}{', ' + m.group(3) if m.group(3) else ''})" if m else "failed: (unnamed statement)")
print(f"{len(lines)} failed")
