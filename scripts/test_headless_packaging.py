#!/usr/bin/env python3
"""Checks on the headless server's deployment files (C10', C11, C9').

The units, the daemon configuration example, the authorized_keys templates and
the setup script each repeat a value the daemon's code also fixes: a socket
group, a mode, a descriptor name. This test reads every copy and fails when
they disagree, so a unit cannot drift from what the daemon adopts. Checks that
need `systemd-analyze` or `shellcheck` skip when the tool is absent.
"""

import os
import re
import shutil
import subprocess
import tempfile
import tomllib
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SYSTEMD = ROOT / "packaging" / "systemd"
HEADLESS = ROOT / "packaging" / "headless"
SETUP_SCRIPT = ROOT / "scripts" / "setup-headless-server.sh"
LISTENER_SOURCE = ROOT / "crates" / "dbflux_ipc" / "src" / "daemon_socket" / "listener.rs"
ACTIVATION_SOURCE = ROOT / "crates" / "dbflux_ipc" / "src" / "daemon_socket" / "activation.rs"
CONFIG_SOURCE = ROOT / "crates" / "dbflux_server" / "src" / "daemon" / "config.rs"
STORE_SOURCE = ROOT / "crates" / "dbflux_server" / "src" / "store" / "mod.rs"
AGENT_SOURCE = ROOT / "crates" / "dbflux_agent" / "src" / "lib.rs"

AGENT_SOCKET = SYSTEMD / "dbflux-server-agent.socket"
OPERATOR_SOCKET = SYSTEMD / "dbflux-server-operator.socket"
SERVICE = SYSTEMD / "dbflux-server.service"
TPM_DROP_IN = SYSTEMD / "physical-tpm.conf.example"
UNIT_FILES = [AGENT_SOCKET, OPERATOR_SOCKET, SERVICE]

SECTION_PATTERN = re.compile(r"^\[(\w+)\]$")
DIRECTIVE_PATTERN = re.compile(r"^([A-Za-z]+)=(.*)$")
ROW_PATTERN = re.compile(r"\b(?:C\d+'?|S\d+|M\d+)\b")


def rust_constant(source: Path, name: str) -> str:
    text = source.read_text()
    match = re.search(rf"const {name}: [^=]+= ([^;]+);", text)
    if match is None:
        raise AssertionError(f"{name} not found in {source}")
    return match.group(1).strip()


def parse_directives(path: Path):
    """Yield (section, key, value, comment_block) for every directive.

    The comment block is the run of comment lines directly above it, or above
    the directive group it continues (a blank line ends a block).
    """
    section = None
    block = []
    for line in path.read_text().splitlines():
        stripped = line.strip()
        if not stripped:
            block = []
            continue
        if stripped.startswith("#"):
            block.append(stripped)
            continue
        found = SECTION_PATTERN.match(stripped)
        if found:
            section = found.group(1)
            block = []
            continue
        directive = DIRECTIVE_PATTERN.match(stripped)
        if directive:
            yield section, directive.group(1), directive.group(2), list(block)
            # Directives that follow without a blank line share the comment.


def unit_values(path: Path, section: str):
    """Map each key of a section to the list of its values."""
    values = {}
    for found_section, key, value, _ in parse_directives(path):
        if found_section == section:
            values.setdefault(key, []).append(value)
    return values


class SocketUnitsMatchTheDaemon(unittest.TestCase):
    """C10': directory 0711 root:root, sockets 0660 dbflux:<group>."""

    def test_directory_mode_matches_the_daemons_constant(self):
        daemon_mode = rust_constant(LISTENER_SOURCE, "SOCKET_DIRECTORY_MODE")
        self.assertEqual(daemon_mode, "0o711")
        for unit in (AGENT_SOCKET, OPERATOR_SOCKET):
            self.assertEqual(unit_values(unit, "Socket")["DirectoryMode"], ["0711"], unit.name)

    def test_socket_mode_matches_the_daemons_constant(self):
        self.assertEqual(rust_constant(LISTENER_SOURCE, "SOCKET_FILE_MODE"), "0o660")
        for unit in (AGENT_SOCKET, OPERATOR_SOCKET):
            self.assertEqual(unit_values(unit, "Socket")["SocketMode"], ["0660"], unit.name)

    def test_agent_socket_is_dbflux_owned_by_the_agents_group(self):
        socket = unit_values(AGENT_SOCKET, "Socket")
        self.assertEqual(socket["SocketUser"], ["dbflux"])
        self.assertEqual(socket["SocketGroup"], ["dbflux-agents"])
        self.assertEqual(socket["ListenStream"], ["/run/dbflux/agent.sock"])

    def test_operator_socket_is_dbflux_owned_by_the_operator_group(self):
        socket = unit_values(OPERATOR_SOCKET, "Socket")
        self.assertEqual(socket["SocketUser"], ["dbflux"])
        self.assertEqual(socket["SocketGroup"], ["dbflux-operator"])
        self.assertEqual(socket["ListenStream"], ["/run/dbflux/operator.sock"])

    def test_the_two_sockets_have_different_groups(self):
        agent = unit_values(AGENT_SOCKET, "Socket")["SocketGroup"]
        operator = unit_values(OPERATOR_SOCKET, "Socket")["SocketGroup"]
        self.assertNotEqual(agent, operator)

    def test_descriptor_names_are_the_ones_the_daemon_looks_for(self):
        agent_name = rust_constant(ACTIVATION_SOURCE, "AGENT_SOCKET_NAME").strip('"')
        operator_name = rust_constant(ACTIVATION_SOURCE, "OPERATOR_SOCKET_NAME").strip('"')
        self.assertEqual(unit_values(AGENT_SOCKET, "Socket")["FileDescriptorName"], [agent_name])
        self.assertEqual(unit_values(OPERATOR_SOCKET, "Socket")["FileDescriptorName"], [operator_name])

    def test_socket_paths_are_the_ones_the_clients_dial(self):
        self.assertEqual(rust_constant(AGENT_SOURCE, "DEFAULT_SOCKET_PATH").strip('"'), "/run/dbflux/agent.sock")
        directory = rust_constant(CONFIG_SOURCE, "DEFAULT_SOCKET_DIRECTORY").strip('"')
        self.assertEqual(directory, "/run/dbflux")

    def test_both_sockets_activate_the_one_service_without_accepting_per_connection(self):
        for unit in (AGENT_SOCKET, OPERATOR_SOCKET):
            socket = unit_values(unit, "Socket")
            self.assertEqual(socket["Service"], ["dbflux-server.service"], unit.name)
            self.assertEqual(socket["Accept"], ["no"], unit.name)

    def test_the_daemon_configuration_example_names_the_same_groups(self):
        config = tomllib.loads((HEADLESS / "daemon.toml.example").read_text())
        self.assertEqual(config["agents_group"], unit_values(AGENT_SOCKET, "Socket")["SocketGroup"][0])
        self.assertEqual(config["operator_group"], unit_values(OPERATOR_SOCKET, "Socket")["SocketGroup"][0])
        self.assertEqual(config["socket_directory"], "/run/dbflux")
        self.assertEqual(config["store_path"], rust_constant(STORE_SOURCE, "DEFAULT_STORE_PATH").strip('"'))
        self.assertNotIn("auto_unlock", config)

    def test_the_setup_script_uses_the_same_names(self):
        script = SETUP_SCRIPT.read_text()
        self.assertIn('readonly AGENTS_GROUP="dbflux-agents"', script)
        self.assertIn('readonly OPERATOR_GROUP="dbflux-operator"', script)
        self.assertIn('readonly DAEMON_USER="dbflux"', script)
        self.assertIn('OPERATOR_COMMAND="${INSTALL_DIR}/dbflux-agent --socket /run/dbflux/operator.sock"', script)


class ServiceUnitIsHardened(unittest.TestCase):
    """C4, C11, C9', C8'."""

    def setUp(self):
        self.service = unit_values(SERVICE, "Service")

    def test_required_directives_have_their_values(self):
        required = {
            "User": ["dbflux"],
            "LimitCORE": ["0"],
            "NoNewPrivileges": ["yes"],
            "ProtectSystem": ["strict"],
            "PrivateTmp": ["yes"],
            "ProtectHome": ["yes"],
            "CapabilityBoundingSet": [""],
            "MemoryDenyWriteExecute": ["yes"],
            "RestrictAddressFamilies": ["AF_UNIX AF_INET AF_INET6"],
        }
        for key, expected in required.items():
            self.assertEqual(self.service.get(key), expected, key)

    def test_the_binary_digest_is_checked_before_the_daemon_starts(self):
        pre = self.service["ExecStartPre"]
        self.assertEqual(len(pre), 1)
        self.assertIn("sha256sum --check --strict /etc/dbflux/dbflux.sha256", pre[0])
        self.assertEqual(
            self.service["ExecStart"],
            ["/usr/lib/dbflux/dbflux-server daemon --config /etc/dbflux/daemon.toml"],
        )

    def test_state_directory_is_private_to_the_daemon_user(self):
        self.assertEqual(self.service["StateDirectoryMode"], ["0700"])
        self.assertTrue(self.service["StateDirectory"][0].startswith("dbflux"))

    def test_nothing_gives_the_daemon_a_privileged_or_remapped_view(self):
        # C8': no InaccessiblePaths on the daemon unit. C2': a user namespace
        # would remap the uids SO_PEERCRED reports.
        for key in ("InaccessiblePaths", "PrivateUsers", "PrivateNetwork", "RuntimeDirectory", "AmbientCapabilities"):
            values = self.service.get(key)
            self.assertIn(values, (None, [""]), key)

    def test_the_default_unit_never_carries_the_store_passphrase(self):
        text = SERVICE.read_text()
        directives = [line for line in text.splitlines() if not line.lstrip().startswith("#")]
        joined = "\n".join(directives)
        for forbidden in ("LoadCredential", "SetCredential", "dbflux-store.passphrase"):
            self.assertNotIn(forbidden, joined)

    def test_the_physical_tpm_drop_in_uses_the_encrypted_credential_only(self):
        service = unit_values(TPM_DROP_IN, "Service")
        self.assertEqual(list(service), ["LoadCredentialEncrypted"])
        self.assertTrue(service["LoadCredentialEncrypted"][0].startswith("dbflux-store.passphrase:"))
        joined = "\n".join(
            line for line in TPM_DROP_IN.read_text().splitlines() if not line.lstrip().startswith("#")
        )
        self.assertNotIn("SetCredential", joined)
        self.assertNotRegex(joined, r"LoadCredential=")

    def test_the_credential_name_is_the_one_the_daemon_reads(self):
        name = rust_constant(STORE_SOURCE, "CREDENTIAL_NAME").strip('"')
        directive = unit_values(TPM_DROP_IN, "Service")["LoadCredentialEncrypted"][0]
        self.assertEqual(directive.split(":", 1)[0], name)


class EveryDirectiveNamesItsRow(unittest.TestCase):
    """Each Socket and Service directive carries a comment naming the C row."""

    def test_every_socket_and_service_directive_is_justified(self):
        undocumented = []
        for path in UNIT_FILES + [TPM_DROP_IN]:
            for section, key, _, block in parse_directives(path):
                if section not in ("Socket", "Service"):
                    continue
                if not ROW_PATTERN.search("\n".join(block)):
                    undocumented.append(f"{path.name}: {key}")
        self.assertEqual(undocumented, [], "directives without a comment naming a C, S or M row")


class AuthorizedKeysTemplates(unittest.TestCase):
    """C2', C4: forced command, restrict, no pty, no forwarding, from=."""

    @staticmethod
    def key_line(path: Path) -> str:
        lines = [line for line in path.read_text().splitlines() if line and not line.startswith("#")]
        assert len(lines) == 1, path
        return lines[0]

    def check_options(self, line: str):
        self.assertTrue(line.startswith("restrict,no-pty,no-port-forwarding,"))
        for option in ("no-agent-forwarding", "no-X11-forwarding", "no-user-rc"):
            self.assertIn(option, line)
        self.assertRegex(line, r'from="<[A-Z-]+>"')

    def test_agent_key_runs_the_forwarder_with_no_client_id(self):
        line = self.key_line(HEADLESS / "authorized_keys.agent.example")
        self.check_options(line)
        self.assertIn('command="/usr/lib/dbflux/dbflux-agent"', line)
        self.assertNotIn("client-id", line)

    def test_operator_key_runs_the_forwarder_against_the_operator_socket(self):
        line = self.key_line(HEADLESS / "authorized_keys.operator.example")
        self.check_options(line)
        self.assertIn('command="/usr/lib/dbflux/dbflux-agent --socket /run/dbflux/operator.sock"', line)

    def test_setup_script_writes_the_same_options(self):
        script = SETUP_SCRIPT.read_text()
        options = re.search(r'readonly KEY_OPTIONS="([^"]+)"', script).group(1)
        for name in ("agent", "operator"):
            line = self.key_line(HEADLESS / f"authorized_keys.{name}.example")
            self.assertTrue(line.startswith(options + ",from="), name)


class SetupScript(unittest.TestCase):
    def run_script(self, *arguments, as_root=False):
        command = ["bash", str(SETUP_SCRIPT), *arguments]
        if as_root:
            unshare = shutil.which("unshare")
            if unshare is None:
                self.skipTest("unshare is not available to simulate uid 0 without privileges")
            command = [unshare, "--user", "--map-root-user", *command]
        return subprocess.run(command, capture_output=True, text=True, timeout=60)

    def test_refuses_to_run_as_a_non_root_user(self):
        if os.geteuid() == 0:
            self.skipTest("the test runner is root")
        result = self.run_script("--server-binary", "/nonexistent")
        self.assertEqual(result.returncode, 1)
        self.assertIn("must run as root", result.stderr)

    def test_help_does_not_need_root(self):
        if os.geteuid() == 0:
            self.skipTest("the test runner is root")
        result = self.run_script("--help")
        self.assertEqual(result.returncode, 0)
        self.assertIn("run as root", result.stdout)

    def test_missing_binary_is_refused_before_anything_changes(self):
        result = self.run_script(as_root=True)
        if result.returncode != 1 and "unshare" in result.stderr:
            self.skipTest("user namespaces are not available")
        self.assertEqual(result.returncode, 1)
        self.assertIn("--server-binary is required", result.stderr)

    def test_a_key_without_a_source_restriction_is_refused(self):
        with tempfile.TemporaryDirectory() as scratch:
            server = Path(scratch, "dbflux-server")
            agent = Path(scratch, "dbflux-agent")
            server.write_bytes(b"server")
            agent.write_bytes(b"agent")
            key = Path(scratch, "operator.pub")
            key.write_text("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIExample operator@example\n")
            digest = "0" * 64
            result = self.run_script(
                "--server-binary", str(server), "--server-sha256", digest,
                "--agent-binary", str(agent), "--agent-sha256", digest,
                "--operator-key", str(key),
                as_root=True,
            )
        if "unshare" in result.stderr:
            self.skipTest("user namespaces are not available")
        self.assertEqual(result.returncode, 1)
        self.assertIn("--operator-key needs --operator-from", result.stderr)

    def test_a_wrong_digest_is_refused_before_anything_is_installed(self):
        with tempfile.TemporaryDirectory() as scratch:
            server = Path(scratch, "dbflux-server")
            agent = Path(scratch, "dbflux-agent")
            server.write_bytes(b"server")
            agent.write_bytes(b"agent")
            digest = "0" * 64
            result = self.run_script(
                "--server-binary", str(server), "--server-sha256", digest,
                "--agent-binary", str(agent), "--agent-sha256", digest,
                as_root=True,
            )
        if "unshare" in result.stderr:
            self.skipTest("user namespaces are not available")
        self.assertEqual(result.returncode, 1)
        self.assertIn("refusing to install it", result.stderr)

    def test_a_from_pattern_that_could_inject_an_option_is_refused(self):
        with tempfile.TemporaryDirectory() as scratch:
            key = Path(scratch, "agent.pub")
            key.write_text("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIExample agent@example\n")
            server = Path(scratch, "dbflux-server")
            agent = Path(scratch, "dbflux-agent")
            server.write_bytes(b"s")
            agent.write_bytes(b"a")
            digest = "0" * 64
            result = self.run_script(
                "--server-binary", str(server), "--server-sha256", digest,
                "--agent-binary", str(agent), "--agent-sha256", digest,
                "--agent", f"claude={key}", "--agent-from", '1.2.3.4",command="/bin/sh',
                as_root=True,
            )
        if "unshare" in result.stderr:
            self.skipTest("user namespaces are not available")
        self.assertEqual(result.returncode, 1)
        self.assertIn("not a plain address pattern", result.stderr)

    def test_shellcheck_is_clean(self):
        shellcheck = shutil.which("shellcheck")
        if shellcheck is None:
            self.skipTest("shellcheck is not installed")
        result = subprocess.run([shellcheck, "-x", str(SETUP_SCRIPT)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout)


class SystemdVerify(unittest.TestCase):
    def test_units_pass_systemd_analyze_verify(self):
        analyze = shutil.which("systemd-analyze")
        if analyze is None:
            self.skipTest("systemd-analyze is not installed")
        with tempfile.TemporaryDirectory() as root:
            base = Path(root)
            (base / "usr/lib/dbflux").mkdir(parents=True)
            (base / "usr/bin").mkdir(parents=True)
            (base / "etc/systemd/system").mkdir(parents=True)
            for executable in (base / "usr/lib/dbflux/dbflux-server", base / "usr/bin/sha256sum"):
                executable.write_text("")
                executable.chmod(0o755)
            (base / "etc/passwd").write_text("dbflux:x:900:900::/:/sbin/nologin\n")
            (base / "etc/group").write_text("dbflux:x:900:\ndbflux-agents:x:901:\ndbflux-operator:x:902:\n")
            installed = []
            for unit in UNIT_FILES:
                target = base / "etc/systemd/system" / unit.name
                shutil.copy(unit, target)
                installed.append(str(target))
            result = subprocess.run(
                [analyze, "verify", f"--root={base}", *installed], capture_output=True, text=True
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr.strip(), "", result.stderr)


if __name__ == "__main__":
    unittest.main()
