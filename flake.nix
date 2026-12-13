{
  description = "conduit";

  inputs = {
    # Pinned to the revision the parent project locks so the devshell, CI and
    # the engine build all use the same compiler (0.18.0-dev.1153). Update this
    # together with Stratagem's flake.lock.
    zig2nix.url = "github:cloudef/zig2nix/05dfeec00d7282a6a53dedede0a3cc6f0b762b60";
    zls-overlay.url = "github:zigtools/zls";
    zls-overlay.inputs.nixpkgs.follows = "zig2nix/nixpkgs";
  };

  outputs = { zig2nix, zls-overlay, ... }: let
    flake-utils = zig2nix.inputs.flake-utils;
  in (flake-utils.lib.eachDefaultSystem (system: let
    zig-bin = zig2nix.outputs.packages.${system}.zig-master;
    env = zig2nix.outputs.zig-env.${system} { zig = zig-bin; };
    zls = zls-overlay.packages.${system}.zls;
    hostPkgs = env.pkgs;
    benchmarkPython = hostPkgs.python3.withPackages (pythonPackages: [
      pythonPackages.matplotlib
      pythonPackages.pillow
    ]);

    # Hermetic test run: same suite as `nix develop -c zig build test`, but
    # built inside the Nix sandbox so `nix flake check` works without a shell.
    testCheck = hostPkgs.runCommand "conduit-test" {
      nativeBuildInputs = [ zig-bin ];
      src = ./.;
    } ''
      cp -r --no-preserve=mode $src project
      cd project
      chmod -R u+w .
      export HOME="$PWD/.home"
      export TMPDIR="$PWD/.tmp"
      export ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache"
      mkdir -p "$HOME" "$TMPDIR" "$ZIG_GLOBAL_CACHE_DIR"
      zig build test --summary all
      touch $out
    '';
  in {
    devShells = {
      default = env.mkShell {
        nativeBuildInputs = [ zig-bin zls ];
        shellHook = ''
          export ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache"
          mkdir -p "$ZIG_GLOBAL_CACHE_DIR"
        '';
      };

      # Benchmark runs and plots share a shell without adding Python to the
      # default development environment.
      benchmarks = env.mkShell {
        nativeBuildInputs = [ zig-bin benchmarkPython ];
        shellHook = ''
          export ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache"
          mkdir -p "$ZIG_GLOBAL_CACHE_DIR"
        '';
      };

      # CI only needs the compiler. Keeping zls out of this shell avoids
      # building it from source on every runner.
      ci = env.mkShell {
        nativeBuildInputs = [ zig-bin ];
        shellHook = ''
          export ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache"
          mkdir -p "$ZIG_GLOBAL_CACHE_DIR"
        '';
      };
    };

    checks = {
      test = testCheck;
    };
  }));
}
