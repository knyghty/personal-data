self: {
  name = "personal-data";

  nodes.machine =
    { pkgs, ... }:
    {
      imports = [ self.nixosModules.default ];
      virtualisation.memorySize = 2048;
      services.personal-data = {
        enable = true;
        query.environmentFile = "${pkgs.writeText "query.env" ''
          MCP_TOKEN=test-token
          SESSION_SECRET=test-session
        ''}";
        collector = {
          enable = true;
          environmentFile = "${pkgs.writeText "collector.env" ''
            ADMIN_SECRET=test-admin
            INGEST_URL=http://127.0.0.1:8082/test-token/ingest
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
    machine.wait_for_unit("personal-data-query.service")
    machine.wait_for_unit("personal-data-collector.service")
    machine.wait_for_unit("caddy.service")
    machine.wait_for_open_port(8082)
    machine.wait_for_open_port(8081)
    machine.wait_for_open_port(443)

    machine.succeed("curl -fsSk https://data.carrick.eu/health | grep -x ok")
    machine.succeed("curl -fsSk https://collector.carrick.eu/health | grep -x ok")

    # The query server reads the collector's raw/ through its own query/raw.
    machine.succeed("sudo -u personal-data-query ls /var/lib/personal-data/query/raw/")
    machine.fail("sudo -u personal-data-query ls /var/lib/personal-data/collector/")

    # A build from an empty raw/ attaches the lake with the packaged extensions and answers.
    machine.succeed("curl -fsS -X POST --max-time 600 http://127.0.0.1:8082/test-token/rebuild")
    status = machine.succeed("curl -fsS http://127.0.0.1:8082/test-token/status")
    assert "catalog" in status, status

    # Nothing listens beyond Caddy.
    for port in (8081, 8082):
        machine.fail(f"ss -ltnH 'sport = :{port}' | grep -v 127.0.0.1 | grep -q .")

    machine.succeed("systemctl list-timers | grep personal-data-hourly")
  '';
}
