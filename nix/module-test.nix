# NixOS VM test of `services.dbflux-server` (nix/module.nix). It needs no
# network: each host is its own SSH client, over the loopback interface.
#
#   nix build .#checks.x86_64-linux.headless-module -L
#
# The hosts run one after the other, so at most one virtual machine is up.
{ pkgs, module }:

let
  # Declared to the module; the test swaps the key material for a key it
  # generates inside the host, keeping the options and forced command.
  placeholder = name: "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIPLACEHOLDER${name}";

  # Sends a hello and `store_status` through the operator's forced command and
  # prints the reply.
  storeStatus = pkgs.writers.writePython3Bin "store-status" { flakeIgnore = [ "E501" ]; } ''
    import json
    import subprocess

    ssh = subprocess.Popen(
        [
            "${pkgs.openssh}/bin/ssh", "-F", "/dev/null", "-T",
            "-i", "/root/test-key", "-o", "BatchMode=yes",
            "-o", "StrictHostKeyChecking=no",
            "-o", "UserKnownHostsFile=/dev/null",
            "dbflux-operator@127.0.0.1",
        ],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )


    def exchange(frame):
        ssh.stdin.write(json.dumps(frame) + "\n")
        ssh.stdin.flush()
        return json.loads(ssh.stdout.readline())


    hello = exchange({
        "id": 0, "op": "hello", "protocol_version": 2,
        "client_name": "vm test", "capabilities": ["store_status"],
    })
    assert hello["type"] == "hello", hello
    print(json.dumps(exchange({
        "id": 1, "op": "store_status", "sequence": 1,
        "session_nonce": hello["session_nonce"],
    })))
    ssh.kill()
  '';

  # `store init` asks for the passphrase on a terminal, so it needs one.
  typedStoreInit = pkgs.writers.writePython3Bin "typed-store-init" { } ''
    import os
    import pty
    import sys

    pid, terminal = pty.fork()
    if pid == 0:
        os.execv("/run/current-system/sw/bin/runuser", [
            "runuser", "-u", "dbflux", "--",
            "/run/current-system/sw/bin/dbflux-server", "store", "init",
            "--store", "/var/lib/dbflux/store.db",
        ])

    output = b""
    answered = 0
    while True:
        try:
            chunk = os.read(terminal, 1024)
        except OSError:
            break
        if not chunk:
            break
        output += chunk
        if output.count(b"passphrase: ") > answered:
            answered += 1
            os.write(terminal, b"fake typed passphrase\n")
    sys.stdout.buffer.write(output)
    sys.exit(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]))
  '';

  host = extra: {
    imports = [ module extra ];

    virtualisation = {
      cores = 2;
      memorySize = 2048;
    };

    services.openssh.enable = true;
    environment.systemPackages = [ storeStatus typedStoreInit ];

    services.dbflux-server = {
      enable = true;
      operator = {
        authorizedKeys = [ (placeholder "operator") ];
        from = "127.0.0.1";
      };
      settings = {
        egress = "strict";
        telemetry = "off";
      };
    };
  };
in
pkgs.testers.runNixOSTest {
  name = "dbflux-headless-module";

  nodes = {
    # The example of the issue: an operator and a passphrase file, no agent.
    unattended = host {
      services.dbflux-server.store.passphraseFile = "/var/lib/fake-secrets/dbflux-store";

      # Stands in for sops-nix: random fake text, made on the host at its
      # first boot, so it is in no derivation.
      systemd.services.fake-passphrase = {
        wantedBy = [ "multi-user.target" ];
        before = [ "dbflux-server.service" ];
        serviceConfig.Type = "oneshot";
        serviceConfig.RemainAfterExit = true;
        script = ''
          umask 077
          mkdir -p /var/lib/fake-secrets
          [ -s /var/lib/fake-secrets/dbflux-store ] ||
            head -c 24 /dev/urandom | base64 > /var/lib/fake-secrets/dbflux-store
        '';
      };
    };

    # No passphrase file, and one agent.
    manual = host {
      services.dbflux-server.agents.claude = {
        uid = 421;
        authorizedKeys = [ (placeholder "agent") ];
        from = "127.0.0.1";
      };
    };
  };

  testScript = ''
    import json

    SOCKETS = ["dbflux-server-agent.socket", "dbflux-server-operator.socket"]
    STORE = "/var/lib/dbflux/store.db"
    SECRET = "/var/lib/fake-secrets/dbflux-store"


    def use_test_key(machine, account):
        entry = f"/etc/ssh/authorized_keys.d/{account}"
        machine.succeed(
            "test -e /root/test-key || ssh-keygen -q -t ed25519 -N ''' -C vm -f /root/test-key",
            f"sed \"s|ssh-ed25519 .*|$(cat /root/test-key.pub)|\" {entry} > /root/entry",
            f"rm {entry}",
            f"install -m 0444 /root/entry {entry}",
        )


    def status(machine):
        return json.loads(machine.succeed("timeout 60 store-status"))


    def store_identity(machine):
        return machine.succeed(f"stat -c %i {STORE}; sha256sum {STORE}")


    def wait_for_sockets(machine):
        machine.wait_for_unit("multi-user.target")
        machine.wait_for_unit("sshd.service")
        for socket in SOCKETS:
            machine.wait_for_unit(socket)


    with subtest("both sockets are up and the store is created unlocked"):
        wait_for_sockets(unattended)
        unattended.wait_for_unit("fake-passphrase.service")
        unattended.succeed("test -S /run/dbflux/agent.sock", "test -S /run/dbflux/operator.sock")
        unattended.fail(f"test -e {STORE}")
        use_test_key(unattended, "dbflux-operator")
        first = status(unattended)
        assert first["state"] == "unlocked", first
        created = store_identity(unattended)

    with subtest("the operator key runs the forwarder and nothing else"):
        output = unattended.succeed(
            "timeout 60 ssh -F /dev/null -T -i /root/test-key -o BatchMode=yes "
            "-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "
            "dbflux-operator@127.0.0.1 id </dev/null 2>&1 || true"
        )
        assert "uid=" not in output, output

    with subtest("the digest check runs before store init"):
        pre = unattended.succeed("systemctl show -p ExecStartPre dbflux-server.service")
        assert 0 <= pre.index("sha256sum") < pre.index("store init"), pre

    with subtest("the unit finds the AWS tools and only them"):
        pid = unattended.succeed("systemctl show -p MainPID --value dbflux-server.service").strip()
        path = unattended.succeed(
            f"tr '\\0' '\\n' < /proc/{pid}/environ | sed -n 's/^PATH=//p'"
        ).strip()
        assert len(path.split(":")) == 2 and "awscli2" in path, path
        unattended.succeed(f"PATH='{path}'; command -v aws && command -v session-manager-plugin")

    with subtest("a daemon restart unlocks the same store"):
        unattended.succeed("systemctl restart dbflux-server.service")
        restarted = status(unattended)
        assert restarted["state"] == "unlocked", restarted
        assert restarted["started_at_epoch_ms"] > first["started_at_epoch_ms"], restarted
        assert store_identity(unattended) == created

    with subtest("a reboot unlocks the same store"):
        unattended.shutdown()
        unattended.start()
        wait_for_sockets(unattended)
        use_test_key(unattended, "dbflux-operator")
        rebooted = status(unattended)
        assert rebooted["state"] == "unlocked", rebooted
        assert store_identity(unattended) == created

    with subtest("the passphrase is in no store path and not in the journal"):
        unattended.succeed(f"test -s {SECRET}", f"grep -qF -f {SECRET} {SECRET}")
        unattended.succeed("journalctl -u dbflux-server.service | grep 'left untouched'")
        unattended.fail(f"journalctl | grep -F -f {SECRET}")
        closure = unattended.succeed("nix-store -qR /run/current-system").split()
        assert any("dbflux-server" in path for path in closure), closure
        status_code, found = unattended.execute(
            f"grep -rlF -f {SECRET} /etc/ " + " ".join(closure)
        )
        assert status_code == 1, (status_code, found)
        unattended.shutdown()

    with subtest("without a passphrase file and without a store nothing starts"):
        manual.wait_for_unit("multi-user.target")
        manual.wait_for_unit("sshd.service")
        for unit in SOCKETS + ["dbflux-server.service"]:
            manual.fail(f"systemctl is-active {unit}")
        manual.fail(f"test -e {STORE}")
        manual.fail("systemctl show -p ExecStartPre dbflux-server.service | grep 'store init'")

    with subtest("after a typed store init the store starts locked"):
        manual.succeed("typed-store-init")
        manual.succeed("systemctl start " + " ".join(SOCKETS))
        use_test_key(manual, "dbflux-operator")
        locked = status(manual)
        assert locked["state"] == "locked", locked

    with subtest("the sockets come up by themselves once a store exists"):
        manual.shutdown()
        manual.start()
        wait_for_sockets(manual)
        use_test_key(manual, "dbflux-operator")
        locked = status(manual)
        assert locked["state"] == "locked", locked

    with subtest("an agent's client id is trusted as documented"):
        trust = (
            "runuser -u dbflux -- env XDG_DATA_HOME=/var/lib HOME=/var/lib/dbflux "
            "dbflux-server trust-client"
        )
        manual.succeed(f"{trust} add claude --name 'Claude agent'")
        assert "claude\tactive" in manual.succeed(f"{trust} list")

    with subtest("the agent key reaches the daemon"):
        use_test_key(manual, "dbflux-agent-claude")
        request = json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05", "capabilities": {},
                "clientInfo": {"name": "vm", "version": "0"},
            },
        })
        reply = manual.succeed(
            f"(echo '{request}'; sleep 5) | timeout 60 ssh -F /dev/null -T -i /root/test-key "
            "-o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "
            "dbflux-agent-claude@127.0.0.1"
        )
        assert "serverInfo" in reply, reply

    with subtest("an account whose uid is not the configured one stops the daemon"):
        manual.succeed("sed -i 's/^\\(dbflux-agent-claude:[^:]*\\):421:/\\1:431:/' /etc/passwd")
        assert manual.succeed("id -u dbflux-agent-claude").strip() == "431"
        manual.fail("systemctl restart dbflux-server.service")
        manual.succeed(
            "journalctl -u dbflux-server.service"
            " | grep 'dbflux-agent-claude has uid 431 on this host and 421 in the configuration'"
        )
  '';
}
