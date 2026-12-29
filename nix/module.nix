self:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.personal-data;
  inherit (pkgs.stdenv.hostPlatform) system;
  inherit (self.packages.${system}) collector query;
  release = self.shortRev or self.dirtyShortRev or "unknown";
  dir = cfg.stateDir;
  importScript = pkgs.writeShellApplication {
    name = "personal-data-import";
    runtimeInputs = with pkgs; [
      bash
      getent
      rclone
      gzip
      zstd
      findutils
      coreutils
      curl
      util-linux
      systemd
    ];
    text = builtins.readFile ./import.sh;
  };
  drillScript = pkgs.writeShellApplication {
    name = "personal-data-restore-drill";
    runtimeInputs = with pkgs; [
      restic
      jq
      findutils
      coreutils
      diffutils
      gnugrep
      gawk
    ];
    text = builtins.readFile ./restore-drill.sh;
  };

  unitFailedScript = pkgs.writeShellApplication {
    name = "personal-data-unit-failed";
    runtimeInputs = with pkgs; [
      coreutils
      curl
      findutils
      jq
      systemd
    ];
    text = builtins.readFile ./unit-failed.sh;
  };
  # Every unit of the pipeline hands its failure to the fixer routine (unit-failed.sh). It needs the collector's
  # secrets, so only where the collector runs.
  onFailure = lib.optional cfg.collector.enable "personal-data-unit-failed@%n.service";

  hardening = {
    NoNewPrivileges = true;
    ProtectSystem = "strict";
    ProtectHome = true;
    PrivateTmp = true;
    PrivateDevices = true;
    ProtectClock = true;
    ProtectHostname = true;
    ProtectKernelLogs = true;
    ProtectKernelModules = true;
    ProtectKernelTunables = true;
    ProtectControlGroups = true;
    ProtectProc = "invisible";
    RestrictAddressFamilies = [
      "AF_INET"
      "AF_INET6"
      "AF_UNIX"
    ];
    RestrictNamespaces = true;
    RestrictRealtime = true;
    RestrictSUIDSGID = true;
    LockPersonality = true;
    CapabilityBoundingSet = "";
    SystemCallArchitectures = "native";
    UMask = "0027";
    Restart = "on-failure";
    RestartSec = 5;
  };

  queryEnvironment = {
    RAW_LOCAL = "1";
    RAW_ROOT = "${dir}/query";
    LAKE_CATALOG = "${dir}/query/lake.sqlite";
    LAKE_DATA = "${dir}/query/lake/";
    QUERY_LOG_PREFIX = "${dir}/query/logs/queries/";
    PASSKEYS_PATH = "${dir}/query/passkeys.json";
    PUBLIC_HOSTS = lib.concatStringsSep "," cfg.query.hosts;
    IDLE_SECONDS = "0";
    HOST = "127.0.0.1";
    PORT = toString cfg.query.port;
    HOME = "${dir}/query";
    RELEASE = release;
    MALLOC_ARENA_MAX = "2";
    # Queries share 1 GB. A build has its own 512 MB on one thread: with what Python and the catalog hold
    # besides, it stays under about 850 MB, and a table that runs out of memory needs a rewrite that sorts or
    # reads file by file, not a higher limit (CLAUDE.md). The daily merge of small files runs at COMPACT_HOUR_UTC.
    DUCKDB_MEMORY_LIMIT = "1GB";
    DUCKDB_THREADS = "2";
    DUCKDB_BUILD_MEMORY_LIMIT = "512MB";
    DUCKDB_BUILD_THREADS = "1";
    DUCKDB_COMPACT_MEMORY_LIMIT = "512MB";
    COMPACT_HOUR_UTC = "20";
    SENTRY_AGENT_HINTS = "0";
  }
  // cfg.query.settings;

  secretFile =
    file:
    lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = "An environment file with the ${file} secrets, as sops-nix writes it.";
    };
  settings = lib.mkOption {
    type = lib.types.attrsOf lib.types.str;
    default = { };
    description = "More environment variables, for settings that are not secret.";
  };
in
{
  options.services.personal-data = {
    enable = lib.mkEnableOption "the personal-data query server";

    stateDir = lib.mkOption {
      type = lib.types.str;
      default = "/var/lib/personal-data";
      readOnly = true;
      description = "Holds raw/ (the collector's files), collector/ (its state) and query/ (the lake and logs).";
    };

    query = {
      hosts = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ "data.carrick.eu" ];
        description = "Hostnames Caddy serves the query server on; the first is the public one.";
      };
      port = lib.mkOption {
        type = lib.types.port;
        default = 8082;
      };
      environmentFile = secretFile "query server's MCP_TOKEN, GITHUB_TOKEN, SESSION_SECRET and SENTRY_DSN";
      extraEnvironmentFiles = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = "More environment files, read after environmentFile, so they override it (a new MCP_TOKEN and MCP_TOKEN_PREVIOUS).";
      };
      inherit settings;
    };

    import = {
      enable = lib.mkEnableOption "copying the Tigris bucket's raw files here every 15 minutes, until the cutover";
      environmentFile = secretFile "bucket's (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_ENDPOINT_URL_S3, BUCKET_NAME)";
    };

    backup = {
      enable = lib.mkEnableOption "an hourly restic backup of raw/, the collector's state, the passkeys and the query log";
      environmentFile = secretFile "restic repository's (RESTIC_REPOSITORY, RESTIC_PASSWORD and, for B2, B2_ACCOUNT_ID and B2_ACCOUNT_KEY)";
    };

    collector = {
      enable = lib.mkEnableOption "the collector and its hourly run";
      host = lib.mkOption {
        type = lib.types.str;
        default = "collector.carrick.eu";
      };
      port = lib.mkOption {
        type = lib.types.port;
        default = 8081;
      };
      environmentFile = secretFile "collector's (ADMIN_SECRET, INGEST_URL, the API keys)";
      extraEnvironmentFiles = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = "More environment files, read after environmentFile, so they override it (INGEST_URL with a new token).";
      };
      inherit settings;
    };
  };

  config = lib.mkIf cfg.enable {
    users = {
      groups.personal-data = { };
      groups.personal-data-query = { };
      users.personal-data-collector = {
        isSystemUser = true;
        group = "personal-data";
      };
      users.personal-data-query = {
        isSystemUser = true;
        group = "personal-data-query";
        extraGroups = [ "personal-data" ];
      };
    };

    # raw/ belongs to the collector and is readable by its group; the query server reads it through query/raw.
    systemd.tmpfiles.rules = [
      "d ${dir} 0755 root root -"
      "d ${dir}/raw 0750 personal-data-collector personal-data -"
      "d ${dir}/incoming 0700 personal-data-collector personal-data -"
      "d ${dir}/collector 0700 personal-data-collector personal-data -"
      "d ${dir}/query 0750 personal-data-query personal-data-query -"
      "L+ ${dir}/query/raw - - - - ${dir}/raw"
    ];

    systemd.services.personal-data-query = {
      description = "personal-data query server";
      inherit onFailure;
      wantedBy = [ "multi-user.target" ];
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      environment = queryEnvironment;
      serviceConfig = hardening // {
        ExecStart = lib.getExe query;
        EnvironmentFile =
          lib.optional (cfg.query.environmentFile != null) cfg.query.environmentFile
          ++ cfg.query.extraEnvironmentFiles;
        User = "personal-data-query";
        Group = "personal-data-query";
        SupplementaryGroups = [ "personal-data" ];
        WorkingDirectory = "${dir}/query";
        ReadWritePaths = [ "${dir}/query" ];
        # The build peaks at about 0.85 GB, the server at 0.2 GB and one big query at 1 GB.
        MemoryHigh = "1800M";
        MemoryMax = "2100M";
        CPUWeight = 50;
        TimeoutStopSec = "2min";
      };
    };

    # POST /memtest on the query server drops memtest-request; this rebuilds every table into a scratch lake with the
    # request's settings and writes the per-table peaks to memtest.log, which GET /memtest serves (CLAUDE.md).
    systemd.paths.personal-data-memtest = {
      wantedBy = [ "paths.target" ];
      pathConfig.PathExists = "${dir}/query/memtest-request";
    };
    systemd.services.personal-data-memtest = {
      description = "personal-data memory test of a full rebuild";
      restartIfChanged = false;
      environment = queryEnvironment // {
        MEMTEST_DIR = "${dir}/query/memtest";
        MEMTEST_REQUEST = "${dir}/query/memtest-request";
        MEMTEST_LOG = "${dir}/query/memtest.log";
        GITHUB_REPO = "knyghty/personal-data";
      };
      serviceConfig = hardening // {
        Type = "oneshot";
        Restart = "no";
        ExecStart = "${query}/bin/personal-data-memtest";
        User = "personal-data-query";
        Group = "personal-data-query";
        SupplementaryGroups = [ "personal-data" ];
        WorkingDirectory = "${dir}/query";
        ReadWritePaths = [ "${dir}/query" ];
        Nice = 10;
        IOSchedulingClass = "idle";
        MemoryMax = "1500M";
        TimeoutStartSec = "45min";
      };
    };

    systemd.services.personal-data-collector = lib.mkIf cfg.collector.enable {
      description = "personal-data collector";
      inherit onFailure;
      wantedBy = [ "multi-user.target" ];
      after = [
        "network-online.target"
        "personal-data-query.service"
      ];
      wants = [ "network-online.target" ];
      # Its tokens and cursors are in state.json: without it the collector would start over from nothing. The
      # import installs it at the cutover; a new host gets it from a backup.
      unitConfig.ConditionPathExists = "${dir}/collector/state.json";
      environment = {
        RAW_ROOT = dir;
        STATE_PATH = "${dir}/collector/state.json";
        LISTEN = "127.0.0.1:${toString cfg.collector.port}";
        PUBLIC_URL = "https://${cfg.collector.host}";
        RELEASE = release;
        RUST_LOG = "info";
        GITHUB_REPO = "knyghty/personal-data";
        GITHUB_BRANCH = "main";
        GITHUB_USER = "knyghty";
        HA_BACKFILL_DAYS = "10";
        HA_STATS_BACKFILL_DAYS = "365";
        LASTFM_USER = "knyghty";
        LISTENBRAINZ_USER = "wynn373";
        IBKR_FLEX_QUERY_ID = "1733199";
      }
      // cfg.collector.settings;
      serviceConfig = hardening // {
        ExecStart = lib.getExe collector;
        EnvironmentFile =
          lib.optional (cfg.collector.environmentFile != null) cfg.collector.environmentFile
          ++ cfg.collector.extraEnvironmentFiles;
        User = "personal-data-collector";
        Group = "personal-data";
        # One mount, not one each for raw/, incoming/ and collector/: a rename from incoming/ into raw/ fails
        # across two mounts. File modes keep the collector out of the rest.
        ReadWritePaths = [ dir ];
        MemoryMax = "400M";
        # A run in progress finishes its uploads first.
        TimeoutStopSec = "5min";
      };
    };

    # Until the cutover the bucket is the source of truth: copy what is new, as the collector would write it here.
    systemd.services.personal-data-import = lib.mkIf cfg.import.enable {
      description = "Copy personal-data's raw files from the Tigris bucket";
      inherit onFailure;
      # A run takes minutes; started by a deploy it held the activation past deploy-rs's confirmation timeout. The
      # timer starts the new script within 15 minutes.
      restartIfChanged = false;
      after = [
        "network-online.target"
        "personal-data-query.service"
      ];
      wants = [ "network-online.target" ];
      environment = {
        STATE_DIR = dir;
        QUERY_PORT = toString cfg.query.port;
      };
      script = lib.getExe importScript;
      serviceConfig = {
        Type = "oneshot";
        EnvironmentFile = lib.filter (file: file != null) [
          cfg.import.environmentFile
          cfg.query.environmentFile
        ];
        Nice = 10;
        IOSchedulingClass = "idle";
        MemoryMax = "512M";
        PrivateTmp = true;
        ProtectSystem = "strict";
        ProtectHome = true;
        ReadWritePaths = [ dir ];
        NoNewPrivileges = true;
      };
    };
    systemd.timers.personal-data-import = lib.mkIf cfg.import.enable {
      wantedBy = [ "timers.target" ];
      timerConfig = {
        OnBootSec = "2min";
        OnUnitInactiveSec = "15min";
      };
    };

    # Everything that can't be made again. The lake is left out: build.py makes it again from raw/.
    services.restic.backups.personal-data = lib.mkIf cfg.backup.enable {
      initialize = true;
      inherit (cfg.backup) environmentFile;
      paths = [
        "${dir}/raw"
        "${dir}/collector"
        "${dir}/query/passkeys.json"
        "${dir}/query/logs"
      ];
      pruneOpts = [
        "--keep-hourly 48"
        "--keep-daily 14"
        "--keep-weekly 8"
        "--keep-monthly 24"
      ];
      checkOpts = [ "--read-data-subset=2%" ];
      # Clear of the hourly run at :23 and its build.
      timerConfig = {
        OnCalendar = "*:50";
        Persistent = true;
        RandomizedDelaySec = "2min";
      };
    };
    systemd.services.restic-backups-personal-data = lib.mkIf cfg.backup.enable {
      inherit onFailure;
      restartIfChanged = false;
      serviceConfig = {
        Nice = 10;
        IOSchedulingClass = "idle";
        MemoryMax = "768M";
        StateDirectory = "personal-data-backup";
        # When the last backup succeeded, for monitoring.
        ExecStartPost = "${lib.getExe' pkgs.coreutils "touch"} /var/lib/personal-data-backup/last-success";
      };
    };

    # Each day, a real restore from the repository of one day of raw/ and the state, compared with the live files.
    # The result lands in raw/backup/drill/ for the query server.
    systemd.services.personal-data-restore-drill = lib.mkIf cfg.backup.enable {
      description = "personal-data restore drill";
      inherit onFailure;
      # A backup first, so the drill always has a fresh snapshot to restore, even right after a deploy.
      wants = [ "restic-backups-personal-data.service" ];
      after = [ "restic-backups-personal-data.service" ];
      restartIfChanged = false;
      environment = {
        DIR = dir;
        RESTIC_CACHE_DIR = "/var/cache/personal-data-drill";
      };
      serviceConfig = {
        Type = "oneshot";
        EnvironmentFile = cfg.backup.environmentFile;
        ExecStart = lib.getExe drillScript;
        CacheDirectory = "personal-data-drill";
        Nice = 10;
        IOSchedulingClass = "idle";
        MemoryMax = "768M";
      };
    };
    systemd.timers.personal-data-restore-drill = lib.mkIf cfg.backup.enable {
      wantedBy = [ "timers.target" ];
      # After the :50 backup, clear of the next hourly run.
      timerConfig = {
        OnCalendar = "*-*-* 23:05:00 UTC";
        # And 20 minutes after each deploy that changes it.
        OnActiveSec = "20min";
        Persistent = true;
      };
    };

    # Start the hourly run at :23.
    systemd.services.personal-data-hourly = lib.mkIf cfg.collector.enable {
      description = "personal-data hourly run";
      inherit onFailure;
      after = [ "personal-data-collector.service" ];
      requires = [ "personal-data-collector.service" ];
      path = [ pkgs.curl ];
      script = ''
        curl -fsS --max-time 3000 -X POST -H "Authorization: Bearer $ADMIN_SECRET" \
          http://127.0.0.1:${toString cfg.collector.port}/admin/run
      '';
      serviceConfig = hardening // {
        Type = "oneshot";
        DynamicUser = true;
        EnvironmentFile = lib.optional (
          cfg.collector.environmentFile != null
        ) cfg.collector.environmentFile;
        Restart = "no";
      };
    };
    # OnFailure= of the units above: personal-data-unit-failed@<unit>.service.
    systemd.services."personal-data-unit-failed@" = lib.mkIf cfg.collector.enable {
      description = "Hand the failure of %i to the fixer routine";
      environment = {
        UNIT = "%i";
        COLLECTOR_PORT = toString cfg.collector.port;
      };
      serviceConfig = hardening // {
        Type = "oneshot";
        Restart = "no";
        ExecStart = lib.getExe unitFailedScript;
        # ADMIN_SECRET, ROUTINE_FIRE_URL and ROUTINE_TOKEN.
        EnvironmentFile =
          lib.optional (cfg.collector.environmentFile != null) cfg.collector.environmentFile
          ++ cfg.collector.extraEnvironmentFiles;
        DynamicUser = true;
        SupplementaryGroups = [ "systemd-journal" ];
        StateDirectory = "personal-data-unit-failed";
      };
    };
    systemd.timers.personal-data-hourly = lib.mkIf cfg.collector.enable {
      wantedBy = [ "timers.target" ];
      timerConfig.OnCalendar = "*:23";
    };

    services.caddy = {
      enable = true;
      virtualHosts = {
        ${lib.concatStringsSep ", " cfg.query.hosts}.extraConfig = ''
          reverse_proxy 127.0.0.1:${toString cfg.query.port}
        '';
      }
      // lib.optionalAttrs cfg.collector.enable {
        ${cfg.collector.host}.extraConfig = ''
          reverse_proxy 127.0.0.1:${toString cfg.collector.port}
        '';
      };
    };

    networking.firewall.allowedTCPPorts = [
      80
      443
    ];
  };
}
