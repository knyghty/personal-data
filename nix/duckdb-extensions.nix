{
  lib,
  stdenv,
  fetchurl,
  runCommand,
  gzip,
}:
let
  version = "v2.0.1";
  platform =
    {
      x86_64-linux = "linux_amd64";
      aarch64-linux = "linux_arm64";
    }
    .${stdenv.hostPlatform.system};
  hashes = {
    linux_amd64 = {
      ducklake = "sha256-PI1LFUUn79LM8H4vApQAPPz9cIdUO6Zn+q/ZrkHD9wQ=";
      sqlite_scanner = "sha256-IPQT4WxjD8IMMxeHe6vNQ6/68MgNaAj5aRnync2SSjw=";
      excel = "sha256-1FBt+z5zdiWiboyD2maRaAHD+WJynPdzbtC1YD/1KD0=";
    };
    linux_arm64 = {
      ducklake = "sha256-7jlMRJ3mb3KrW0Ez3aOQ8+bWVRGkrP9tXKH495exQ6I=";
      sqlite_scanner = "sha256-L538a9tdREwN3deaBp4365s/MAcRmvB9hNdPnzO5Bc4=";
      excel = "sha256-s1a+davhBz8JHZ+VrJRGFe2UKZJhhxEVXEFTtn0RonU=";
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
