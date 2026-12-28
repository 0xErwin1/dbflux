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
  # What AWS connections start at run time: the AWS CLI and the plugin it runs
  # for an SSM tunnel. Inputs, so an override can replace them.
  awscli2,
  ssm-session-manager-plugin,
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

    # The hardened systemd units and the example files for the daemon, under
    # lib/systemd/system and share/dbflux (docs/HEADLESS_SERVER.md §
    # Deployment). The units name the paths of the other packaging layouts
    # (`/usr/lib/dbflux`, `/usr/bin/sha256sum`, `/etc/dbflux`); here they point
    # into the store instead, and the unit's PATH is the AWS tools only. The
    # agent forwarder is another package and runs under an SSH forced command,
    # not under this unit, so it is not listed.
    postInstall = ''
      unit_dir=$out/lib/systemd/system
      share_dir=$out/share/dbflux
      install -d "$unit_dir" "$share_dir"
      for unit in dbflux-server.service dbflux-server-agent.socket dbflux-server-operator.socket; do
        install -m 0644 ${../packaging/systemd}/$unit "$unit_dir/$unit"
      done
      install -d $out/lib/tmpfiles.d
      install -m 0644 ${../packaging/systemd/dbflux-server.tmpfiles.conf} $out/lib/tmpfiles.d/dbflux-server.conf
      install -m 0644 ${../packaging/systemd/physical-tpm.conf.example} "$share_dir/physical-tpm.conf.example"
      for example in daemon.toml.example authorized_keys.agent.example authorized_keys.operator.example; do
        install -m 0644 ${../packaging/headless}/$example "$share_dir/$example"
      done
      substituteInPlace "$unit_dir/dbflux-server.service" \
        --replace-fail /usr/lib/dbflux/dbflux-server "$out/bin/dbflux-server" \
        --replace-fail /usr/bin/sha256sum ${pkgs.coreutils}/bin/sha256sum \
        --replace-fail /etc/dbflux/dbflux.sha256 "$share_dir/dbflux.sha256" \
        --replace-fail "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" "PATH=${pkgs.lib.makeBinPath [ awscli2 ssm-session-manager-plugin ]}"
    '';

    # The digest the unit checks (C11) describes the binary as it is installed.
    # crane removes the vendored-source references with `sed -i`, and the fixup
    # phase strips the binary and shrinks its rpath, both after `postInstall`, so
    # a digest taken there would fail `ExecStartPre` on every start. `postFixup`
    # runs after every hook that rewrites `$out/bin/*`, and nothing below it
    # touches the binary. The store is root-owned and read-only, so the digest
    # file is a file in this output.
    postFixup = ''
      sha256sum "$out/bin/dbflux-server" > "$out/share/dbflux/dbflux.sha256"
    '';

    meta = with pkgs.lib; {
      description = "DBFlux headless server: query, run, export and MCP without the desktop application";
      homepage = "https://github.com/0xErwin1/dbflux";
      license = with licenses; [ mit asl20 ];
      platforms = platforms.linux;
      mainProgram = "dbflux-server";
    };
  }
)
