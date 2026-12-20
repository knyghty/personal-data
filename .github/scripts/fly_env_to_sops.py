"""Turn the environments of the two Fly apps into infra's secrets/scriptorium.personal-data.yaml, unencrypted.

Three dotenv blocks: the collector's, the query server's, and the bucket's keys for the import until the cutover.

Reads two files of `env -0` output (collector, query server) and writes YAML with one dotenv block per service.
Leaves out what Fly or the image sets and what the NixOS module sets itself, so the host's settings win. Prints only
the names it kept, never a value.
"""

import re
import sys
import tomllib

RUNTIME = re.compile(
    r"^(FLY_.*|AWS_.*|BUCKET_NAME|PRIMARY_REGION|PATH|HOME|HOSTNAME|TERM|PWD|OLDPWD|SHLVL|_|LANG|LC_.*|PYTHON.*|GPG_KEY"
    r"|UV_.*|SSL_CERT_.*|SHELL|USER|LOGNAME|MAIL|SSH_.*|DEBIAN_FRONTEND|FLY_METRICS_TOKEN|INGEST_URL)$"
)


def parse(path: str) -> dict[str, str]:
    with open(path, "rb") as f:
        entries = [e.decode() for e in f.read().split(b"\0") if e]
    return dict(e.split("=", 1) for e in entries if "=" in e)


def plain(fly_toml: str) -> set[str]:
    with open(fly_toml, "rb") as f:
        return set(tomllib.load(f).get("env", {}))


def block(env: dict[str, str], skip: set[str], name: str, keep_runtime: bool = False) -> str:
    lines = []
    for key in sorted(env):
        if (RUNTIME.match(key) and not keep_runtime) or key in skip:
            continue
        value = env[key]
        if "\n" in value:
            sys.exit(f"{name}: {key} holds a newline, which an environment file cannot")
        escaped = value.replace("\\", "\\\\").replace('"', '\\"')
        lines.append(f'{key}="{escaped}"')
        print(f"{name}: {key}", file=sys.stderr)
    return "\n".join(lines) + "\n"


def main() -> None:
    collector_env, query_env, out = sys.argv[1:4]
    collector, query = parse(collector_env), parse(query_env)
    token = query["MCP_TOKEN"]
    collector_block = block(collector, plain("collector/fly.toml"), "collector")
    # The collector tells the query server on the same host about new files.
    collector_block += f'INGEST_URL="http://127.0.0.1:8082/{token}/ingest"\n'
    query_block = block(query, plain("duckdb/fly.toml"), "query")
    # The bucket's keys, for copying it to the host until the cutover.
    bucket = {k: v for k, v in collector.items() if k.startswith("AWS_") or k == "BUCKET_NAME"}
    import_block = block(bucket, set(), "import", keep_runtime=True)

    def literal(text: str) -> str:
        return "|\n" + "".join(f"  {line}\n" for line in text.splitlines())

    with open(out, "w") as f:
        f.write(f"personal_data_collector_env: {literal(collector_block)}")
        f.write(f"personal_data_query_env: {literal(query_block)}")
        f.write(f"personal_data_import_env: {literal(import_block)}")


if __name__ == "__main__":
    main()
