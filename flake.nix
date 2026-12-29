{
  description = "DBFlux - A fast, keyboard-first database client";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    crane.url = "github:ipetkov/crane";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    {
      self,
      nixpkgs,
      rust-overlay,
      crane,
      flake-utils,
      ...
    }:
    let
      releaseInfo = import ./nix/release-info.nix;

      # Systems that ship a prebuilt binary in the matching GitHub Release.
      # Other systems can still use the source build.
      prebuiltSystems = builtins.attrNames releaseInfo.artifacts;

      # Builds the DBFlux packages from a package set. The flake's own outputs
      # pass the nixpkgs pinned in flake.lock; the overlay passes the
      # consumer's package set. The glibc of that set is the one the prebuilt
      # binary is patched against and the source build links with, and it must
      # be at least as new as the glibc the system's graphics drivers
      # (/run/opengl-driver) were built with, or they fail to load at runtime.
      mkPackages =
        pkgs:
        let
          system = pkgs.stdenv.hostPlatform.system;

          rustToolchain = (rust-overlay.lib.mkRustBin { } pkgs.buildPackages).fromRustupToolchainFile ./rust-toolchain.toml;

          craneLib = (crane.mkLib pkgs).overrideToolchain rustToolchain;

          # Import default.nix with crane support
          dbflux = import ./default.nix {
            inherit pkgs craneLib;
            version = "0.14.0-dev.0";
          };

          # Source build (current behavior, compiles locally via crane).
          dbfluxSource = dbflux.buildWithCrane craneLib;

          # GPUI-free headless server binary. Its derivation needs none of the
          # display inputs the desktop build does; see nix/server.nix.
          dbfluxServer = pkgs.callPackage ./nix/server.nix {
            inherit craneLib;
            version = "0.14.0-dev.0";
            src = dbflux.fullSrc;
          };

          # The agent forwarder an SSH forced command runs. Its derivation needs
          # nothing but tokio and the linker; see nix/agent.nix.
          dbfluxAgent = pkgs.callPackage ./nix/agent.nix {
            inherit craneLib;
            version = "0.14.0-dev.0";
            src = dbflux.fullSrc;
          };

          # Prebuilt-binary build, only when an artifact exists for this system.
          hasPrebuilt = builtins.elem system prebuiltSystems;
          dbfluxBin =
            if hasPrebuilt then
              pkgs.callPackage ./nix/binary.nix { }
            else
              null;

          # Rolling nightly prebuilt — pinned on the `nightly` ref.
          # On `main` the hashes in nightly-info.nix are placeholders; always
          # consume this via `github:0xErwin1/dbflux/nightly#dbflux-nightly`.
          dbfluxNightly =
            if hasPrebuilt then
              pkgs.callPackage ./nix/binary.nix { infoFile = ./nix/nightly-info.nix; }
            else
              null;

          # Default package: prefer the prebuilt binary when available
          # (fast install for end users), fall back to the source build.
          dbfluxDefault = if hasPrebuilt then dbfluxBin else dbfluxSource;
        in
        {
          inherit
            rustToolchain
            dbflux
            dbfluxSource
            dbfluxServer
            dbfluxAgent
            hasPrebuilt
            dbfluxBin
            dbfluxNightly
            dbfluxDefault
            ;
        };

      # `services.dbflux-server` (docs/HEADLESS_SERVER.md § NixOS). Its default
      # packages are built from the host's package set, as the overlay does.
      nixosModule = import ./nix/module.nix { inherit mkPackages; };

      # Per-system outputs (packages, devShells, apps, checks).
      perSystem = flake-utils.lib.eachDefaultSystem (
        system:
        let
          pkgs = import nixpkgs { inherit system; };

          inherit (mkPackages pkgs)
            rustToolchain
            dbflux
            dbfluxSource
            dbfluxServer
            dbfluxAgent
            hasPrebuilt
            dbfluxBin
            dbfluxNightly
            dbfluxDefault
            ;

          # OpenSSL built with static libraries for portable binaries.
          # The default nixpkgs openssl only ships shared objects; this override
          # enables the static output so OPENSSL_STATIC=1 works at build time.
          opensslStatic = pkgs.openssl.override { static = true; };

          # Tools for scripts/docs_screenshots.py: a headless X server, window
          # resizing and WebP encoding. The script renders with Mesa's software
          # Vulkan driver (lavapipe). Its ICD file is exported under a name of
          # its own instead of VK_ICD_FILENAMES, so everything else run from the
          # dev shell keeps the hardware driver.
          docsScreenshotTools = pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [
            pkgs.xvfb
            pkgs.xdotool
            pkgs.libwebp
          ];
          docsScreenshotEnv = pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
            DBFLUX_DOCS_VULKAN_ICD = "${pkgs.mesa}/share/vulkan/icd.d/lvp_icd.${pkgs.stdenv.hostPlatform.uname.processor}.json";
          };
        in
        {
          # Development shell
          devShells.default = pkgs.mkShell ({
            nativeBuildInputs = dbflux.nativeBuildInputs ++ dbflux.automationNativeBuildInputs ++ [
              rustToolchain
              pkgs.rust-analyzer
              opensslStatic.dev
              # Faster, process-isolated test runner for the large workspace.
              # Run with `cargo nextest run` (doctests still need `cargo test --doc`).
              # mold is inherited from dbflux.nativeBuildInputs (see default.nix).
              pkgs.cargo-nextest
              # Detects unused dependency declarations (DEP-2 regression guard).
              pkgs.cargo-machete
            ] ++ docsScreenshotTools;

            # The UI-automation MCP server (vendor/gpui-mcp) is a workspace member,
            # so `cargo check --workspace` needs its capture libraries too.
            buildInputs = dbflux.buildInputs ++ dbflux.automationBuildInputs;

            LD_LIBRARY_PATH = dbflux.runtimeLibraryPath;
            ZSTD_SYS_USE_PKG_CONFIG = "1";

            # Link OpenSSL statically so the binary runs outside the Nix store
            # (e.g. on Arch Linux without /nix/store available at runtime).
            OPENSSL_STATIC = "1";
            OPENSSL_LIB_DIR = "${opensslStatic.out}/lib";
            OPENSSL_INCLUDE_DIR = "${opensslStatic.dev}/include";

            shellHook = ''
              echo "DBFlux development environment loaded (Nix flake)"
              echo "Run 'cargo build' to build the project"
              echo "Run 'nix build' to build the default package"
              echo "Run 'nix flake check' to run all checks"
            '';
          } // docsScreenshotEnv);

          # Packages:
          #   .default         -> prebuilt when available, source otherwise
          #   .dbflux          -> alias for .default
          #   .dbflux-bin      -> explicit prebuilt (only on supported systems)
          #   .dbflux-source   -> explicit source build
          #   .dbflux-server   -> GPUI-free headless server binary
          #   .dbflux-agent    -> agent forwarder for an SSH forced command
          #   .dbflux-nightly  -> rolling nightly prebuilt (pin to nightly ref)
          packages = {
            default = dbfluxDefault;
            dbflux = dbfluxDefault;
            dbflux-source = dbfluxSource;
            dbflux-server = dbfluxServer;
            dbflux-agent = dbfluxAgent;
          } // (if hasPrebuilt then {
            dbflux-bin = dbfluxBin;
            dbflux-nightly = dbfluxNightly;
          } else { });

          formatter = pkgs.nixpkgs-fmt;

          # The NixOS VM test of the headless module; it boots virtual machines.
          checks = pkgs.lib.optionalAttrs (system == "x86_64-linux") {
            headless-module = import ./nix/module-test.nix {
              inherit pkgs;
              module = nixosModule;
            };
          };

          # Apps
          apps = {
            default = flake-utils.lib.mkApp {
              drv = dbfluxDefault;
              exePath = "/bin/dbflux";
            };

            dbflux = flake-utils.lib.mkApp {
              drv = dbfluxDefault;
              exePath = "/bin/dbflux";
            };

            dbflux-server = flake-utils.lib.mkApp {
              drv = dbfluxServer;
              exePath = "/bin/dbflux-server";
            };

            dbflux-agent = flake-utils.lib.mkApp {
              drv = dbfluxAgent;
              exePath = "/bin/dbflux-agent";
            };
          } // (if hasPrebuilt then {
            dbflux-nightly = flake-utils.lib.mkApp {
              drv = dbfluxNightly;
              exePath = "/bin/dbflux-nightly";
            };
          } else { });
        }
      );
    in
    perSystem // {
      nixosModules = {
        default = nixosModule;
        dbflux-server = nixosModule;
      };

      # Overlay for downstream consumers:
      #
      #   nixpkgs.overlays = [ inputs.dbflux.overlays.default ];
      #   environment.systemPackages = [ pkgs.dbflux ];
      #
      # `pkgs.dbflux`         -> prebuilt binary (fast)
      # `pkgs.dbflux-source`  -> built from source via crane
      # `pkgs.dbflux-server`  -> GPUI-free headless server binary
      # `pkgs.dbflux-agent`   -> agent forwarder for an SSH forced command
      # `pkgs.dbflux-bin`     -> explicit prebuilt (only on prebuilt systems)
      # `pkgs.dbflux-nightly` -> rolling nightly prebuilt (only on prebuilt systems)
      #
      # Every package is built from the consumer's own package set, not from
      # this flake's nixpkgs, so it uses the same glibc as the rest of the
      # system, including the graphics drivers it loads at runtime.
      #
      # Which attributes exist is decided from `prev` only: deciding it from
      # `final` would make the overlay's own attribute names depend on the
      # fixpoint it is part of, which is an infinite recursion.
      overlays.default = final: prev:
        let
          system = prev.stdenv.hostPlatform.system;
          hasSystem = perSystem.packages ? ${system};
          hasPrebuilt = builtins.elem system prebuiltSystems;
          consumerPkgs = mkPackages final;
        in
        if hasSystem then
          {
            dbflux = consumerPkgs.dbfluxDefault;
            dbflux-source = consumerPkgs.dbfluxSource;
            dbflux-server = consumerPkgs.dbfluxServer;
            dbflux-agent = consumerPkgs.dbfluxAgent;
          }
          // nixpkgs.lib.optionalAttrs hasPrebuilt {
            dbflux-nightly = consumerPkgs.dbfluxNightly;
            dbflux-bin = consumerPkgs.dbfluxBin;
          }
        else
          { };
    };
}
