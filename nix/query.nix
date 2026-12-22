{
  lib,
  runCommand,
  makeWrapper,
  venv,
  extensions,
}:
let
  src = lib.fileset.toSource {
    root = ../duckdb;
    fileset = lib.fileset.fileFilter (
      file:
      lib.any file.hasExt [
        "py"
        "html"
        "sql"
        "json"
        "txt"
      ]
    ) ../duckdb;
  };
in
runCommand "personal-data-query"
  {
    nativeBuildInputs = [ makeWrapper ];
    meta.mainProgram = "personal-data-query";
  }
  ''
    mkdir -p $out/bin $out/share
    cp -r ${src} $out/share/personal-data-query
    makeWrapper ${venv}/bin/python $out/bin/personal-data-query \
      --add-flags $out/share/personal-data-query/server.py \
      --set-default DUCKDB_EXTENSION_DIRECTORY ${extensions}
    makeWrapper ${venv}/bin/python $out/bin/personal-data-memtest \
      --add-flags $out/share/personal-data-query/memtest.py \
      --set-default DUCKDB_EXTENSION_DIRECTORY ${extensions}
  ''
