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
      ducklake = lib.fakeHash;
      sqlite_scanner = lib.fakeHash;
      excel = lib.fakeHash;
    };
    linux_arm64 = {
      ducklake = lib.fakeHash;
      sqlite_scanner = lib.fakeHash;
      excel = lib.fakeHash;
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
