self:
let
  # Signs GitHub-like OIDC tokens for POST /memtest with a key whose JWKS the test serves to the query server.
  oidc = builtins.toFile "oidc.py" ''
    import json, sys, time
    import jwt
    from cryptography.hazmat.primitives.asymmetric import rsa
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key()))
    with open("/run/memtest-jwks/jwks.json", "w") as f:
        json.dump({"keys": [dict(jwk, kid="test", use="sig", alg="RS256")]}, f)
    claims = dict(iss="https://oidc.test", aud="personal-data-memtest", exp=int(time.time()) + 3600,
                  repository="knyghty/personal-data",
                  workflow_ref="knyghty/personal-data/.github/workflows/memtest.yml@refs/heads/main")
    for name, extra in (("good", {}), ("other", {"workflow_ref": "knyghty/personal-data/.github/workflows/x.yml@x"})):
        with open(f"/run/memtest-{name}", "w") as f:
            f.write(jwt.encode(dict(claims, **extra), key, algorithm="RS256", headers={"kid": "test"}))
  '';
  # Stands in for the fixer routine's fire endpoint: appends each request's body to /run/fired.
  fire = builtins.toFile "fire.py" ''
    from http.server import BaseHTTPRequestHandler, HTTPServer
    class Fire(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            with open("/run/fired", "ab") as f:
                f.write(body + b"\n")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"claude_code_session_url": "test"}')
    HTTPServer(("127.0.0.1", 8091), Fire).serve_forever()
  '';
in
{
  name = "personal-data";

  nodes.machine =
    { pkgs, ... }:
    {
      imports = [ self.nixosModules.default ];
      virtualisation.memorySize = 2048;
      environment.systemPackages = [
        pkgs.zstd
        pkgs.jq
      ];
      services.personal-data = {
        enable = true;
        query.environmentFile = "${pkgs.writeText "query.env" ''
          MCP_TOKEN=test-token
          SESSION_SECRET=test-session
        ''}";
        # A new token overrides it, and the old one keeps working until it is dropped.
        query.extraEnvironmentFiles = [
          "${pkgs.writeText "query-token.env" ''
            MCP_TOKEN=new-token
            MCP_TOKEN_PREVIOUS=test-token
          ''}"
        ];
        query.settings = {
          MEMTEST_ISSUER = "https://oidc.test";
          MEMTEST_JWKS_URL = "http://127.0.0.1:8090/jwks.json";
        };
        # A local directory stands in for the bucket.
        import = {
          enable = true;
          environmentFile = "${pkgs.writeText "import.env" ''
            RCLONE_CONFIG_TIGRIS_TYPE=local
            BUCKET_NAME=/srv/bucket
            AWS_ACCESS_KEY_ID=unused
            AWS_SECRET_ACCESS_KEY=unused
            AWS_ENDPOINT_URL_S3=http://unused
          ''}";
        };
        # A local repository stands in for B2.
        backup = {
          enable = true;
          environmentFile = "${pkgs.writeText "backup.env" ''
            RESTIC_REPOSITORY=/srv/restic
            RESTIC_PASSWORD=test-password
          ''}";
        };
        collector = {
          enable = true;
          environmentFile = "${pkgs.writeText "collector.env" ''
            ADMIN_SECRET=test-admin
            INGEST_URL=http://127.0.0.1:8082/test-token/ingest
            ROUTINE_FIRE_URL=http://127.0.0.1:8091/fire
            ROUTINE_TOKEN=test-routine
          ''}";
        };
      };
      services.caddy.globalConfig = "local_certs";
      networking.hosts."127.0.0.1" = [
        "data.carrick.eu"
        "collector.carrick.eu"
      ];
    };

  testScript = ''
    import json

    machine.wait_for_unit("personal-data-query.service")
    machine.wait_for_unit("caddy.service")
    machine.wait_for_open_port(8082)
    machine.wait_for_open_port(443)

    machine.succeed("curl -fsSk https://data.carrick.eu/health | grep -x ok")
    # Without its state the collector stays down.
    machine.fail("systemctl is-active personal-data-collector.service")

    # A failed unit starts the fixer routine; with the collector down, directly, at most once an hour per unit.
    python = "${self.packages.x86_64-linux.query-env}/bin/python"
    machine.succeed(f"systemd-run --unit fake-routine {python} ${fire}")
    machine.wait_for_open_port(8091)
    machine.fail("systemctl start personal-data-hourly.service")
    machine.wait_until_succeeds("grep -q 'Systemd: personal-data-hourly.service failed' /run/fired")
    fired = json.loads(machine.succeed("head -n 1 /run/fired"))
    assert "exit status 7" in fired["text"] and "collector did not answer" in fired["text"], fired
    notifier = "personal-data-unit-failed@personal-data-hourly.service.service"
    machine.wait_until_succeeds(f"systemctl show -P ActiveState {notifier} | grep -qx inactive")
    machine.fail("systemctl start personal-data-hourly.service")
    machine.wait_until_succeeds(f"journalctl -u {notifier} | grep -q 'within the hour'")
    assert machine.succeed("wc -l < /run/fired").strip() == "1"

    # The query server reads the collector's raw/ through its own query/raw.
    machine.succeed("sudo -u personal-data-query ls /var/lib/personal-data/query/raw/")
    machine.fail("sudo -u personal-data-query ls /var/lib/personal-data/collector/")

    # A build from an empty raw/ attaches the lake with the packaged extensions and writes build_info; the
    # tables that need source files fail, so the rebuild may answer 500. The catalog check reads build_info.
    code = machine.succeed(
        "curl -sS -o /dev/null -w '%{http_code}' -X POST --max-time 600 http://127.0.0.1:8082/test-token/rebuild"
    )
    assert code in ("200", "500"), code
    status = json.loads(machine.succeed("curl -fsS http://127.0.0.1:8082/test-token/status"))
    assert status["catalog"] == "ok", status
    machine.succeed("curl -fsS -o /dev/null http://127.0.0.1:8082/new-token/status")
    machine.fail("curl -fsS -o /dev/null http://127.0.0.1:8082/other-token/status")

    # POST /memtest, from the memtest workflow's OIDC token only, has the host rebuild every table into a scratch
    # lake and serves the filtered output.
    machine.succeed(f"mkdir /run/memtest-jwks && {python} ${oidc}")
    machine.succeed(f"systemd-run --unit memtest-jwks {python} -m http.server -b 127.0.0.1 -d /run/memtest-jwks 8090")
    machine.wait_for_open_port(8090)
    memtest = "curl -sS -o /dev/null -w '%{{http_code}}' -H \"Authorization: Bearer $(cat /run/memtest-{})\" {} http://127.0.0.1:8082/memtest"
    assert machine.succeed(memtest.format("other", "-d DUCKDB_BUILD_THREADS=1")) == "401"
    assert machine.succeed(memtest.format("good", "-d LAKE_CATALOG=x")) == "400"
    assert machine.succeed(memtest.format("good", "-d DUCKDB_BUILD_THREADS=1")) == "202"
    get = "curl -fsS -H \"Authorization: Bearer $(cat /run/memtest-good)\" http://127.0.0.1:8082/memtest"
    machine.wait_until_succeeds(f"{get} | grep -x 'memtest done'", timeout=600)
    output = machine.succeed(get)
    assert "build exit" in output and "'DUCKDB_BUILD_THREADS': '1'" in output, output
    machine.succeed("test ! -e /var/lib/personal-data/query/memtest-request")
    machine.succeed("test ! -e /var/lib/personal-data/query/memtest")

    # The import turns the bucket's .json.gz into raw/ .json.zst the query server can read, and keeps the
    # query log the server's own.
    machine.succeed(
        "mkdir -p /srv/bucket/raw/test/kind/2026/12/20 /srv/bucket/logs/queries/2026/12/20 /srv/bucket/cutover"
        " && echo '{}' | gzip > /srv/bucket/raw/test/kind/2026/12/20/one.json.gz"
        " && echo '{}' > /srv/bucket/logs/queries/2026/12/20/entry.json"
    )
    machine.succeed("systemctl start personal-data-import.service")
    zst = "/var/lib/personal-data/raw/test/kind/2026/12/20/one.json.zst"
    machine.succeed(f"test $(stat -c %U {zst}) = personal-data-collector")
    machine.succeed("sudo -u personal-data-query cat /var/lib/personal-data/query/raw/test/kind/2026/12/20/one.json.zst > /dev/null")
    # A file written again under the same name replaces the copy.
    machine.succeed(
        "echo '[]' | gzip > /srv/bucket/raw/test/kind/2026/12/20/one.json.gz"
        " && touch -d tomorrow /srv/bucket/raw/test/kind/2026/12/20/one.json.gz"
    )
    machine.succeed("systemctl start personal-data-import.service")
    machine.succeed(f"zstd -dc {zst} | grep -qx '\\[\\]'")
    machine.succeed("test $(stat -c %U /var/lib/personal-data/query/logs/queries/2026/12/20) = personal-data-query")
    machine.succeed("sudo -u personal-data-query touch /var/lib/personal-data/query/logs/queries/2026/12/20/new")

    # The cutover's state and passkeys are installed once, and the collector starts.
    machine.succeed(
        "mkdir -p /srv/bucket/cutover"
        " && echo '{\"from\": \"fly\"}' > /srv/bucket/cutover/state.json"
        " && echo '[]' > /srv/bucket/cutover/passkeys.json"
    )
    machine.succeed("systemctl start personal-data-import.service")
    machine.wait_for_unit("personal-data-collector.service")
    machine.wait_for_open_port(8081)
    machine.succeed("curl -fsSk https://collector.carrick.eu/health | grep -x ok")
    # The collector's own files go through incoming/ into raw/, a rename inside its sandbox.
    machine.succeed(
        "curl -fsS -X PUT -H 'Authorization: Bearer test-admin' --data-binary '{}'"
        " http://127.0.0.1:8081/admin/raw/test/kind/2026/12/21/put.json"
    )
    machine.succeed("sudo -u personal-data-query zstd -dc /var/lib/personal-data/query/raw/test/kind/2026/12/21/put.json.zst | grep -qx '{}'")
    machine.succeed("test $(stat -c %U /var/lib/personal-data/query/passkeys.json) = personal-data-query")
    machine.succeed("echo '{\"from\": \"later\"}' > /srv/bucket/cutover/state.json")
    machine.succeed("systemctl start personal-data-import.service")
    machine.fail("grep -q later /var/lib/personal-data/collector/state.json")

    # The backup holds raw/ and the collector's state, and a restore gives them back.
    machine.succeed("systemctl start restic-backups-personal-data.service")
    machine.succeed("test -e /var/lib/personal-data-backup/last-success")
    machine.succeed("restic-personal-data snapshots | grep personal-data >/dev/null")
    machine.succeed(
        "restic-personal-data restore latest --target /tmp/restore"
        f" && cmp {zst} /tmp/restore{zst}"
        " && cmp /var/lib/personal-data/collector/state.json /tmp/restore/var/lib/personal-data/collector/state.json"
        " && cmp /var/lib/personal-data/query/passkeys.json /tmp/restore/var/lib/personal-data/query/passkeys.json"
    )
    machine.fail("test -e /tmp/restore/var/lib/personal-data/query/lake.sqlite")
    # The daily drill restores a day of raw/ and finds every file the same.
    machine.succeed("systemctl start personal-data-restore-drill.service")
    machine.succeed(
        "sudo -u personal-data-query sh -c 'cat /var/lib/personal-data/query/raw/backup/drill/*/*/*/*.json'"
        " | jq -e '.ok and .files_same > 0 and .files_missing == 0 and .state_ok'"
    )
    machine.succeed("systemctl list-timers | grep personal-data-restore-drill")

    # Nothing listens beyond Caddy.
    for port in (8081, 8082):
        machine.fail(f"ss -ltnH 'sport = :{port}' | grep -v 127.0.0.1 | grep -q .")

    machine.succeed("systemctl list-timers | grep personal-data-hourly")

    # With the collector up, a failure goes through its /admin/fixer, which adds its own state.
    machine.succeed("systemctl start personal-data-unit-failed@personal-data-test.service.service")
    fired = json.loads(machine.succeed("tail -n 1 /run/fired"))
    assert "Systemd: personal-data-test.service failed" in fired["text"] and "Collector state" in fired["text"], fired
  '';
}
