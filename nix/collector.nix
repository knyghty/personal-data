{
  lib,
  rustPlatform,
  pkg-config,
  zstd,
}:
rustPlatform.buildRustPackage {
  pname = "personal-data-collector";
  version = "0.1.0";
  src = lib.fileset.toSource {
    root = ../collector;
    fileset = lib.fileset.unions [
      ../collector/Cargo.toml
      ../collector/Cargo.lock
      ../collector/src
    ];
  };
  cargoLock.lockFile = ../collector/Cargo.lock;
  nativeBuildInputs = [ pkg-config ];
  buildInputs = [ zstd ];
  # CI runs the tests with cargo; some bind ports and time out in the sandbox.
  doCheck = false;
  meta.mainProgram = "collector";
}
