# `services.dbflux-server`: the headless daemon on NixOS
# (docs/HEADLESS_SERVER.md § NixOS).
#
# The service, its sockets, its sandbox and the digest check are the units of the
# package (nix/server.nix). This module adds only what a host provides: the
# accounts, daemon.toml, the SSH forced commands and the passphrase credential.
{ mkPackages }:

{ config, lib, pkgs, utils, ... }:

let
  cfg = config.services.dbflux-server;
  tomlFormat = pkgs.formats.toml { };
  packages = mkPackages pkgs;

  # The options of packaging/headless/authorized_keys.*.example.
  keyOptions = "restrict,no-pty,no-port-forwarding,no-agent-forwarding,no-X11-forwarding,no-user-rc";

  forcedCommandKey = from: command: key:
    ''${keyOptions},from="${from}",command="${command}" ${lib.removeSuffix "\n" key}'';

  # The type and base64 material of a plain public key line, or null when the
  # line carries options of its own or is not a key.
  parseKey = key:
    builtins.match
      ''(ssh-ed25519|sk-ssh-ed25519@openssh\.com|ecdsa-sha2-nistp[0-9]+|sk-ecdsa-sha2-nistp256@openssh\.com|ssh-rsa) ([A-Za-z0-9+/=]+)( [^"${"\n"}]*)?''
      (lib.removeSuffix "\n" key);

  # The from= rules of scripts/setup-headless-server.sh (is_from_pattern).
  isFromPattern = from:
    from != null
    && builtins.match "[A-Za-z0-9.:*?/!,_-]+" from != null
    && (
      let
        entries = lib.splitString "," from;
        positive = lib.filter (entry: !lib.hasPrefix "!" entry) entries;
      in
      lib.all (entry: entry != "") entries
      && positive != [ ]
      && lib.all
        (entry: builtins.match "[*?.:]+" entry == null && builtins.match ".*/0+" entry == null)
        positive
    );

  fromRule = "is required and must be a specific sshd from= pattern (an address or CIDR, never one that matches everywhere): a key with no source restriction works from anywhere";

  # One entry per account that gets keys, so the checks treat them alike.
  accounts =
    [{
      user = "dbflux-operator";
      option = "services.dbflux-server.operator";
      inherit (cfg.operator) authorizedKeys from;
    }]
    ++ lib.mapAttrsToList
      (name: agent: {
        user = "dbflux-agent-${name}";
        option = "services.dbflux-server.agents.${name}";
        inherit (agent) authorizedKeys from;
      })
      cfg.agents;

  keyMaterial = account:
    lib.unique (map (key: lib.elemAt (parseKey key) 1)
      (lib.filter (key: parseKey key != null) account.authorizedKeys));

  allKeyMaterial = lib.concatMap keyMaterial accounts;

  passphraseFile = cfg.store.passphraseFile;
  usesPassphraseFile = passphraseFile != null;

  storePath = cfg.settings.store_path;
  daemonConfig = tomlFormat.generate "daemon.toml" cfg.settings;

  # NixOS keeps the uid of a user that already exists, whatever the
  # configuration says. The daemon would then take one client for another.
  checkUids = pkgs.writeShellScript "dbflux-check-uids" (
    lib.concatMapStrings
      (account: ''
        uid=$(${pkgs.coreutils}/bin/id -u ${account.user}) || exit 1
        if [ "$uid" != ${toString config.users.users.${account.user}.uid} ]; then
          echo "${account.user} has uid $uid on this host and ${toString config.users.users.${account.user}.uid} in the configuration, so the daemon would take one client for another; give both the same uid" >&2
          exit 1
        fi
      '')
      accounts
  );
in
{
  # `nixosModules.default` and `nixosModules.dbflux-server` are this one module.
  key = "dbflux#nixosModules.dbflux-server";

  options.services.dbflux-server = {
    enable = lib.mkEnableOption "the DBFlux headless daemon";

    package = lib.mkOption {
      type = lib.types.package;
      default = packages.dbfluxServer;
      defaultText = lib.literalExpression "dbflux.packages.\${system}.dbflux-server";
      description = "The dbflux-server package; its systemd units are the ones used.";
    };

    agentPackage = lib.mkOption {
      type = lib.types.package;
      default = packages.dbfluxAgent;
      defaultText = lib.literalExpression "dbflux.packages.\${system}.dbflux-agent";
      description = "The dbflux-agent package, the forced command of every SSH key.";
    };

    operator = {
      authorizedKeys = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = "Public keys of the operator, without options.";
      };

      from = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        example = "203.0.113.7";
        description = "sshd from= pattern of the operator keys: where the desktop connects from.";
      };
    };

    agents = lib.mkOption {
      default = { };
      description = ''
        The agents, by name. Each is the OS user `dbflux-agent-<name>` and the
        client id `<name>`. With none, no agent is admitted.
        Register the client id with `dbflux-server trust-client add`.
      '';
      type = lib.types.attrsOf (lib.types.submodule {
        options = {
          uid = lib.mkOption {
            type = lib.types.nullOr lib.types.int;
            default = null;
            example = 421;
            description = "uid of the agent's user, which daemon.toml maps to its client id.";
          };

          authorizedKeys = lib.mkOption {
            type = lib.types.listOf lib.types.str;
            default = [ ];
            description = "Public keys of the agent, without options.";
          };

          from = lib.mkOption {
            type = lib.types.nullOr lib.types.str;
            default = null;
            example = "198.51.100.0/24";
            description = "sshd from= pattern of the agent's keys.";
          };
        };
      });
    };

    store.passphraseFile = lib.mkOption {
      # `raw`, so that a path literal reaches the assertion that names the
      # reason instead of being copied into the Nix store.
      type = lib.types.raw;
      default = null;
      example = "/run/secrets/dbflux-store";
      description = ''
        Absolute path, as a string, of a file outside the Nix store that holds
        the passphrase of the secret store. The store is created from it on the
        first start and unlocked with it at every start. Without it the store is
        created by hand and unlocked from the desktop.
      '';
    };

    settings = lib.mkOption {
      type = tomlFormat.type;
      default = { };
      example = { egress = "strict"; telemetry = "off"; };
      description = "Keys of daemon.toml (docs/HEADLESS_SERVER.md). `egress` is required.";
    };
  };

  config = lib.mkIf cfg.enable {
    assertions =
      [
        {
          assertion = !usesPassphraseFile || (
            builtins.isString passphraseFile
            && lib.hasPrefix "/" passphraseFile
            && !lib.hasPrefix builtins.storeDir passphraseFile
          );
          message = "services.dbflux-server.store.passphraseFile must be an absolute path written as a string, outside the Nix store (for example \"/run/secrets/dbflux-store\"): a Nix path literal or a store path puts the passphrase where every user can read it.";
        }
        {
          assertion = lib.elem (cfg.settings.egress or null) [ "strict" "relaxed" ];
          message = "services.dbflux-server.settings.egress must be chosen: \"strict\" (verified TLS only, no local port) or \"relaxed\" (connections run as the profile names them).";
        }
        {
          assertion = lib.length (lib.unique allKeyMaterial) == lib.length allKeyMaterial;
          message = "services.dbflux-server: the same public key is given for two accounts; every agent and the operator need distinct keys.";
        }
      ]
      ++ map
        (name: {
          assertion = builtins.match "[a-z][a-z0-9-]{0,18}" name != null;
          message = "services.dbflux-server.agents.\"${name}\": an agent name is at most 19 lowercase letters, digits and hyphens, starting with a letter.";
        })
        (lib.attrNames cfg.agents)
      ++ lib.mapAttrsToList
        (name: agent: {
          assertion = agent.uid != null;
          message = "services.dbflux-server.agents.${name}.uid is required: daemon.toml maps the agent's uid to its client id.";
        })
        cfg.agents
      ++ lib.concatMap
        (account: [
          {
            assertion = account.authorizedKeys != [ ];
            message = "${account.option}.authorizedKeys needs at least one public key.";
          }
          {
            assertion = lib.all (key: parseKey key != null) account.authorizedKeys;
            message = "${account.option}.authorizedKeys: each entry is one plain public key line, with no options of its own.";
          }
          {
            assertion = isFromPattern account.from;
            message = "${account.option}.from ${fromRule}.";
          }
        ])
        accounts;

    services.dbflux-server.settings = {
      store_path = lib.mkDefault "/var/lib/dbflux/store.db";
      agents_group = "dbflux-agents";
      operator_group = "dbflux-operator";
      operator_uid = config.users.users.dbflux-operator.uid;
      agents = lib.mapAttrsToList (name: agent: { inherit (agent) uid; client_id = name; }) cfg.agents;
      auto_unlock = lib.mkIf usesPassphraseFile "credential-file";
    };

    users.groups = {
      dbflux = { };
      dbflux-agents = { };
      dbflux-operator = { };
    };

    # The login users keep the default home, /var/empty, which they cannot
    # write, so no account can add a key or replace its forced command. "*" is
    # an unlocked account with no password that could match.
    users.users = {
      dbflux = {
        isSystemUser = true;
        group = "dbflux";
        home = "/var/lib/dbflux";
      };

      dbflux-operator = {
        isSystemUser = true;
        uid = lib.mkDefault 420;
        group = "dbflux-operator";
        shell = pkgs.bashInteractive;
        hashedPassword = "*";
        openssh.authorizedKeys.keys = map
          (forcedCommandKey (toString cfg.operator.from)
            "${cfg.agentPackage}/bin/dbflux-agent --socket /run/dbflux/operator.sock")
          cfg.operator.authorizedKeys;
      };
    } // lib.mapAttrs'
      (name: agent: lib.nameValuePair "dbflux-agent-${name}" {
        isSystemUser = true;
        uid = agent.uid;
        group = "dbflux-agents";
        shell = pkgs.bashInteractive;
        hashedPassword = "*";
        openssh.authorizedKeys.keys = map
          (forcedCommandKey (toString agent.from) "${cfg.agentPackage}/bin/dbflux-agent")
          agent.authorizedKeys;
      })
      cfg.agents;

    environment.etc."dbflux/daemon.toml".source = daemonConfig;
    # For `store init` and `trust-client`, which are run by hand.
    environment.systemPackages = [ cfg.package ];

    systemd.packages = [ cfg.package ];
    systemd.tmpfiles.packages = [ cfg.package ];
    # `store init` and `trust-client` may run before the unit ever started.
    systemd.tmpfiles.rules = [ "d /var/lib/dbflux 0700 dbflux dbflux -" ];

    systemd.services.dbflux-server = {
      # Any setting here would add NixOS's PATH and hide the AWS tools.
      enableDefaultPath = false;
      # The daemon reads daemon.toml once, at start.
      restartTriggers = [ daemonConfig ];
      serviceConfig = lib.mkMerge [
        # The unit's sandbox leaves only its state directory writable.
        (lib.mkIf (!lib.hasPrefix "/var/lib/dbflux/" storePath) {
          ReadWritePaths = [ (dirOf storePath) ];
        })
        # Appended after the package unit's digest check.
        {
          ExecStartPre = [ "${checkUids}" ]
            ++ lib.optional usesPassphraseFile (utils.escapeSystemdExecArgs [
              "${cfg.package}/bin/dbflux-server"
              "store"
              "init"
              "--from-credential"
              "--store"
              storePath
            ]);
        }
        (lib.mkIf usesPassphraseFile {
          LoadCredential = "dbflux-store.passphrase:${toString passphraseFile}";
        })
      ];
    };

    # Without a passphrase file nothing can create the store at start, so, as the
    # setup script does, the sockets wait until it exists: they would otherwise
    # start a daemon with nothing to unlock.
    systemd.sockets = lib.genAttrs [ "dbflux-server-agent" "dbflux-server-operator" ] (_: {
      wantedBy = [ "sockets.target" ];
      unitConfig = lib.mkIf (!usesPassphraseFile) { ConditionPathExists = storePath; };
    });
  };
}
