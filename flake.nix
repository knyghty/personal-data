{
  description = "Personal data: the collector and the query server, as packages and a NixOS module";

  inputs = {
    nixpkgs.url = "https://channels.nixos.org/nixos-26.11/nixexprs.tar.xz";
    pyproject-nix = {
      url = "git+https://github.com/pyproject-nix/pyproject.nix?shallow=1";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    uv2nix = {
      url = "git+https://github.com/pyproject-nix/uv2nix?shallow=1";
      inputs.pyproject-nix.follows = "pyproject-nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    pyproject-build-systems = {
      url = "git+https://github.com/pyproject-nix/build-system-pkgs?shallow=1";
      inputs.pyproject-nix.follows = "pyproject-nix";
      inputs.uv2nix.follows = "uv2nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      pyproject-nix,
      uv2nix,
      pyproject-build-systems,
    }:
    let
      inherit (nixpkgs) lib;

      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forAllSystems = f: lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});

      workspace = uv2nix.lib.workspace.loadWorkspace { workspaceRoot = ./duckdb; };

      pythonSet =
        pkgs:
        (pkgs.callPackage pyproject-nix.build.packages { python = pkgs.python313; }).overrideScope (
          lib.composeManyExtensions [
            pyproject-build-systems.overlays.wheel
            (workspace.mkPyprojectOverlay { sourcePreference = "wheel"; })
          ]
        );
    in
    {
      packages = forAllSystems (
        pkgs:
        let
          venv = (pythonSet pkgs).mkVirtualEnv "personal-data-query-env" workspace.deps.default;
          extensions = pkgs.callPackage ./nix/duckdb-extensions.nix { };
        in
        {
          collector = pkgs.callPackage ./nix/collector.nix { };
          query = pkgs.callPackage ./nix/query.nix { inherit venv extensions; };
          inherit extensions;
          query-env = venv;
        }
      );

      nixosModules.default = import ./nix/module.nix self;

      lib.gatusEndpoints = import ./nix/gatus.nix;

      formatter = forAllSystems (pkgs: pkgs.nixfmt-tree);

      checks =
        lib.recursiveUpdate
          (forAllSystems (pkgs: {
            inherit (self.packages.${pkgs.stdenv.hostPlatform.system}) collector query;
          }))
          {
            x86_64-linux.module = nixpkgs.legacyPackages.x86_64-linux.testers.runNixOSTest (
              import ./nix/test.nix self
            );
          };
    };
}
