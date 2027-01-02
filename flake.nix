{
  description = "celld";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    # V8 builds with this pin's clang, gn and rustc. It moves only when V8
    # does, so updating `nixpkgs` does not change V8's recipe or its
    # published archive.
    nixpkgs-v8.url = "github:NixOS/nixpkgs/c555305170f8bdcc9d420912c04cdf3d6d61d08c";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      nixpkgs-v8,
      rust-overlay,
    }:
    let
      systems = [ "x86_64-linux" ];
      forSystems =
        f:
        nixpkgs.lib.genAttrs systems (
          system:
          f (
            import nixpkgs {
              inherit system;
              overlays = [ rust-overlay.overlays.default ];
            }
          )
        );

      # The toolchain CI and the Dockerfile use.
      toolchain = pkgs: pkgs.rust-bin.stable."1.98.1".minimal.override {
        extensions = [
          "clippy"
          "rustfmt"
        ];
      };

      # The facet integration test bundles an example with this esbuild;
      # nixpkgs carries an older one.
      esbuild =
        pkgs:
        pkgs.stdenvNoCC.mkDerivation {
          pname = "esbuild";
          version = "0.28.2";
          src = pkgs.fetchurl {
            url = "https://registry.npmjs.org/@esbuild/linux-x64/-/linux-x64-0.28.2.tgz";
            hash = "sha256-lXO7IjOqsPnqdkfVzKlyYRPMF2jeYdZrFyZ/TbhEiPY=";
          };
          installPhase = "install -Dm755 bin/esbuild $out/bin/esbuild";
        };

      v8Env = rusty-v8: {
        RUSTY_V8_ARCHIVE = "${rusty-v8}";
        RUSTY_V8_SRC_BINDING_PATH = "${rusty-v8.binding}";
      };
    in
    {
      packages = forSystems (
        pkgs:
        let
          v8pkgs = nixpkgs-v8.legacyPackages.${pkgs.stdenv.hostPlatform.system};
          # The patched V8, built from source: long.
          rusty-v8-source = v8pkgs.callPackage ./nix/rusty-v8 {
            # rustc's own LLVM, as nixpkgs' rusty-v8 uses.
            llvmPackages = v8pkgs.rustc.llvmPackages;
          };
          # The same archive, fetched from the GitHub release
          # nix/rusty-v8/publish.sh uploaded it to.
          rusty-v8 = pkgs.callPackage ./nix/rusty-v8/prebuilt.nix {
            source = rusty-v8-source;
          };
          rustPlatform = pkgs.makeRustPlatform {
            cargo = toolchain pkgs;
            rustc = toolchain pkgs;
          };
        in
        {
          inherit rusty-v8 rusty-v8-source;
          celld = rustPlatform.buildRustPackage {
            pname = "celld";
            version = (fromTOML (builtins.readFile ./crates/celld/Cargo.toml)).package.version;
            src = pkgs.lib.fileset.toSource {
              root = ./.;
              fileset = pkgs.lib.fileset.unions [
                ./.cargo
                ./Cargo.toml
                ./Cargo.lock
                ./clippy.toml
                ./crates
              ];
            };
            cargoLock = {
              lockFile = ./Cargo.lock;
              # The moonpool crates come from one git revision (Cargo.toml).
              outputHashes."moonpool-core-0.9.0" = "sha256-E0FbYD1nRgmUK1y+yy7/ZG3qhoXucH33LPrN3glL62s=";
            };
            cargoBuildFlags = [
              "-p"
              "celld"
            ];
            env = v8Env rusty-v8;
            # nixpkgs' cargo hook points these crates at system libraries.
            # Keep the bundled builds `cargo build` and the Dockerfile ship:
            # jemalloc with celld's features, SQLite with its own options.
            preBuild = ''
              unset ZSTD_SYS_USE_PKG_CONFIG LIBSQLITE3_SYS_USE_PKG_CONFIG \
                LIBZ_SYS_STATIC JEMALLOC_OVERRIDE
            '';
            # The suites need esbuild, sqlite3 and network ports; CI runs
            # them in the dev shell (.github/workflows/nix.yml).
            doCheck = false;
            meta.mainProgram = "celld";
          };
          # The container image, as the Dockerfile's final stage makes it.
          # `nix build .#image && docker load < result`.
          image = pkgs.dockerTools.buildLayeredImage {
            name = "celld";
            tag = "latest";
            contents = [ pkgs.cacert ];
            config.Entrypoint = [
              (pkgs.lib.getExe self.packages.${pkgs.stdenv.hostPlatform.system}.celld)
            ];
          };
          default = self.packages.${pkgs.stdenv.hostPlatform.system}.celld;
        }
      );

      devShells = forSystems (pkgs: {
        default = pkgs.mkShell {
          packages = [
            (toolchain pkgs)
            (esbuild pkgs)
            pkgs.sqlite
            pkgs.pkg-config
          ];
          env = v8Env self.packages.${pkgs.stdenv.hostPlatform.system}.rusty-v8 // {
            # `features::cron_calendar` in the e2e tests shifts the nodes'
            # clock with it.
            LIBFAKETIME = "${pkgs.libfaketime}/lib/libfaketimeMT.so.1";
          };
          # Debug builds compile C at -O0, where _FORTIFY_SOURCE warns, and
          # jemalloc's configure checks compile with -Werror.
          hardeningDisable = [
            "fortify"
            "fortify3"
          ];
        };
      });
    };
}
