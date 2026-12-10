# Source build of `dbflux-agent`, the forced command an agent's SSH key runs.
#
# It builds only `-p dbflux_agent`, whose dependency tree is tokio and nothing
# else (`scripts/lint.py agent-deps` checks that from the manifests). That is why
# this derivation is much smaller than `nix/server.nix`: no OpenSSL, libssh2,
# zstd, dbus, font or display input, because the forwarder holds no database, no
# secret and no window.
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

    nativeBuildInputs = with pkgs; [
      pkg-config
      # Required by .cargo/config.toml, which links the x86_64-unknown-linux-gnu
      # target with -fuse-ld=mold.
      mold
    ];
  };

  cargoArtifacts = craneLib.buildDepsOnly (
    commonArgs
    // {
      pname = "dbflux-agent-deps";
      cargoExtraArgs = "-p dbflux_agent";
    }
  );
in
craneLib.buildPackage (
  commonArgs
  // {
    pname = "dbflux-agent";
    inherit cargoArtifacts;
    cargoExtraArgs = "-p dbflux_agent";

    # The crate's tests run in the dev shell and CI (`cargo nextest run -p
    # dbflux_agent`). Running them here would also build the test targets of
    # every workspace member crane's test command selects, which is the whole
    # desktop application.
    doCheck = false;

    meta = with pkgs.lib; {
      description = "DBFlux agent forwarder: the forced command an agent's SSH key runs to reach the daemon";
      homepage = "https://github.com/0xErwin1/dbflux";
      license = with licenses; [ mit asl20 ];
      platforms = platforms.linux;
      mainProgram = "dbflux-agent";
    };
  }
)
