# Source build of `dbflux-server`, the GPUI-free headless binary.
#
# It builds only `-p dbflux_server`, whose dependency tree contains no GPUI, UI,
# display, font or Vulkan crate (`scripts/lint.py server-deps` checks that from
# the manifests). That is why this derivation takes none of the display inputs
# the desktop package needs: no wayland, X11, xcb, xkbcommon, fontconfig,
# freetype, Vulkan loader or libsecret.
{
  pkgs,
  craneLib,
  version,
  src,
}:
let
  commonArgs = {
    inherit src version;
    strictDeps = true;

    # The libraries the drivers and the storage layer link: OpenSSL for the TLS
    # drivers, zlib and zstd for compressed transfers, libssh2 for SSH tunnels,
    # and libdbus for the keyring.
    buildInputs = with pkgs; [
      openssl
      zlib
      libssh2
      zstd
      dbus
    ];

    nativeBuildInputs = with pkgs; [
      pkg-config
      cmake
      # Required by .cargo/config.toml, which links the x86_64-unknown-linux-gnu
      # target with -fuse-ld=mold.
      mold
    ];

    ZSTD_SYS_USE_PKG_CONFIG = "1";
  };

  cargoArtifacts = craneLib.buildDepsOnly (
    commonArgs
    // {
      pname = "dbflux-server-deps";
      cargoExtraArgs = "-p dbflux_server";
    }
  );
in
craneLib.buildPackage (
  commonArgs
  // {
    pname = "dbflux-server";
    inherit cargoArtifacts;
    cargoExtraArgs = "-p dbflux_server";

    # The crate's tests run in the dev shell and CI (`cargo nextest run -p
    # dbflux_server`). Running them here would also build the test targets of
    # every workspace member crane's test command selects, which is the whole
    # desktop application.
    doCheck = false;

    meta = with pkgs.lib; {
      description = "DBFlux headless server: query, run, export and MCP without the desktop application";
      homepage = "https://github.com/0xErwin1/dbflux";
      license = with licenses; [ mit asl20 ];
      platforms = platforms.linux;
      mainProgram = "dbflux-server";
    };
  }
)
