{
  lib,
  stdenv,
  fetchurl,
  runCommand,
  gzip,
}:
let
  version = "v1.5.6";
  platform =
    {
      x86_64-linux = "linux_amd64";
      aarch64-linux = "linux_arm64";
    }
    .${stdenv.hostPlatform.system};
  hashes = {
    linux_amd64 = {
      ducklake = "sha256-ONoJxqiUn/Qf3XEdZ31dh38k2T/KXTPhVZDwRqhtEhQ=";
      sqlite_scanner = "sha256-7ceeKSsGkYf53JW/pzX75Xhxjgsd9x1PnOLKZxtt1Rs=";
      excel = "sha256-eiV8SLlxQVrB5qQp3R/vMfWipggM4h8geqSUanU8sPM=";
    };
    linux_arm64 = {
      ducklake = "sha256-KtwirUOQRLoRrJamZSn4rlCRsmAbCiRu6vKfuj2uREI=";
      sqlite_scanner = "sha256-9q/evsRJUhxorcFwGdVckxefoKS38NZVtTyqEjZu8P4=";
      excel = "sha256-eBL/bh1zrFL7vFGI0DncTOssRJCUZtZAXFq7KCoX8LI=";
    };
  };
  fetch =
    name:
    fetchurl {
      url = "https://extensions.duckdb.org/${version}/${platform}/${name}.duckdb_extension.gz";
      hash = hashes.${platform}.${name};
    };
  names = builtins.attrNames hashes.${platform};
in
runCommand "duckdb-extensions-${version}" { nativeBuildInputs = [ gzip ]; } ''
  dir=$out/${version}/${platform}
  mkdir -p $dir
  ${lib.concatMapStrings (name: ''
    gunzip -c ${fetch name} > $dir/${name}.duckdb_extension
  '') names}
''
