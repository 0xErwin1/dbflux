#!/usr/bin/env python3
"""Checks on the headless server's deployment files (C10', C11, C9').

The units, the daemon configuration example, the authorized_keys templates and
the setup script each repeat a value the daemon's code also fixes: a socket
group, a mode, a descriptor name. This test reads every copy and fails when
they disagree, so a unit cannot drift from what the daemon adopts. Checks that
need `systemd-analyze` or `shellcheck` skip when the tool is absent. The setup
script tests that run as root use a user namespace (`unshare --user
--map-root-user`); where the kernel refuses one they skip with the reason
printed, and with DBFLUX_REQUIRE_USER_NAMESPACES set (CI does) they fail
instead, so a runner that cannot run them never passes by skipping silently.
"""

import hashlib
import os
import pty
import re
import shutil
import subprocess
import sys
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
DAEMON_SOURCE = ROOT / "crates" / "dbflux_server" / "src" / "daemon" / "mod.rs"
SSM_TRANSPORT_SOURCE = ROOT / "crates" / "dbflux_server" / "src" / "daemon" / "transport" / "ssm" / "mod.rs"
NIX_SERVER = ROOT / "nix" / "server.nix"
WORKFLOW = ROOT / ".github" / "workflows" / "headless-packaging.yml"
DOCUMENTATION = ROOT / "docs" / "HEADLESS_SERVER.md"
THIS_TEST = Path(__file__).resolve()

AGENT_SOCKET = SYSTEMD / "dbflux-server-agent.socket"
OPERATOR_SOCKET = SYSTEMD / "dbflux-server-operator.socket"
SERVICE = SYSTEMD / "dbflux-server.service"
TPM_DROP_IN = SYSTEMD / "physical-tpm.conf.example"
TMPFILES = SYSTEMD / "dbflux-server.tmpfiles.conf"
UNIT_FILES = [AGENT_SOCKET, OPERATOR_SOCKET, SERVICE]

SECTION_PATTERN = re.compile(r"^\[(\w+)\]$")
DIRECTIVE_PATTERN = re.compile(r"^([A-Za-z]+)=(.*)$")
ROW_PATTERN = re.compile(r"\b(?:C\d+'?|S\d+|M\d+)\b")

# systemd's own search path for services, which holds /usr/local/bin, where the
# AWS CLI installer and the session-manager-plugin packages put their commands.
UNIT_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"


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

    def test_the_digest_check_is_never_allowed_to_fail_silently(self):
        # A `-` prefix makes systemd ignore the exit status, so a tampered
        # binary would start anyway (C11). The other prefixes change who runs it.
        for command in self.service["ExecStartPre"]:
            self.assertTrue(command.startswith("/"), command)

    def worst_case_teardown(self):
        # The teardown waits CLIENT_SHUTDOWN_TIMEOUT once per stage and the
        # audit drain once.
        source = DAEMON_SOURCE.read_text()
        client = int(re.search(r"const CLIENT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs\((\d+)\)", source).group(1))
        drain = int(re.search(r"const AUDIT_DRAIN_TIMEOUT: Duration = Duration::from_secs\((\d+)\)", source).group(1))
        teardown = source[source.index("async fn teardown("):]
        teardown = teardown[: teardown.index("\n}\n")]
        stages = len(re.findall(r"\(CLIENT_SHUTDOWN_TIMEOUT\)", teardown))
        self.assertEqual(stages, 4, "the teardown gained or lost a bounded stage; update this test and the unit comment")
        return stages * client + drain

    def test_the_stop_timeout_covers_the_daemons_worst_case_teardown(self):
        # systemd must not kill the daemon inside that sum.
        worst_case = self.worst_case_teardown()
        timeout = self.service["TimeoutStopSec"]
        self.assertEqual(len(timeout), 1)
        seconds = int(re.fullmatch(r"(\d+)s?", timeout[0]).group(1))
        self.assertGreaterEqual(seconds, worst_case + 5, f"TimeoutStopSec={timeout[0]} is inside the {worst_case} s teardown")
        text = SERVICE.read_text()
        self.assertIn(f"{worst_case} s", text, "the unit comment must name the sum of the teardown bounds")

    def test_the_stop_timeout_also_covers_the_tunnels_grace(self):
        # The daemon ends the SSM tunnels after the teardown and waits for the
        # plugin before it kills what is left.
        source = SSM_TRANSPORT_SOURCE.read_text()
        grace = int(re.search(r"const END_GRACE: Duration = Duration::from_secs\((\d+)\)", source).group(1))
        refusal_rows = 6
        seconds = int(re.fullmatch(r"(\d+)s?", self.service["TimeoutStopSec"][0]).group(1))
        self.assertGreaterEqual(seconds, self.worst_case_teardown() + refusal_rows + grace + 5)
        self.assertIn(f"{grace} s to close", SERVICE.read_text())

    def test_stop_signals_only_the_daemon_so_it_can_end_the_plugin(self):
        # The default, control-group, sends SIGTERM to `aws` and the plugin at
        # the same moment, and the plugin then leaves its session open at AWS.
        self.assertEqual(self.service.get("KillMode"), ["mixed"])

    def test_the_search_path_holds_where_the_aws_installers_put_their_commands(self):
        environment = [value for value in self.service["Environment"] if value.startswith("PATH=")]
        self.assertEqual(environment, [f"PATH={UNIT_PATH}"])

    def test_the_aws_files_land_in_the_private_state_directory(self):
        # The AWS config and token caches are under $HOME/.aws; the daemon and
        # the CLI create them, private because of the umask.
        self.assertIn("HOME=/var/lib/dbflux", self.service["Environment"])
        self.assertIn("dbflux", self.service["StateDirectory"][0].split())
        self.assertEqual(self.service["UMask"], ["0077"])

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

    def test_the_documented_seal_command_binds_the_credential_to_pcr_7(self):
        # Without a PCR policy a TPM credential opens on any boot state, so a
        # replaced kernel or boot chain could still unseal it (C9').
        for path in (TPM_DROP_IN, DOCUMENTATION):
            text = path.read_text()
            commands = re.findall(r"systemd-creds encrypt[^\n]*(?:\\\n[^\n]*)*", text)
            self.assertTrue(commands, path.name)
            for command in commands:
                self.assertIn("--with-key=tpm2", command, path.name)
                self.assertIn("--tpm2-pcrs=7", command, path.name)

    def test_the_credential_name_is_the_one_the_daemon_reads(self):
        name = rust_constant(STORE_SOURCE, "CREDENTIAL_NAME").strip('"')
        directive = unit_values(TPM_DROP_IN, "Service")["LoadCredentialEncrypted"][0]
        self.assertEqual(directive.split(":", 1)[0], name)


class CarriedFilesDirectory(unittest.TestCase):
    """C5: TLS files a connection carries live on tmpfs, never on the disk.

    PrivateTmp=yes puts /tmp on the disk on Debian and RuntimeDirectory= is
    refused (C10'), so the files get their own directory on /run, declared for
    systemd-tmpfiles and named by the daemon's configuration.
    """

    DIRECTORY = "/run/dbflux-carried"

    def declarations(self):
        lines = [line.split() for line in TMPFILES.read_text().splitlines()]
        return [line for line in lines if line and not line[0].startswith("#")]

    def test_the_directory_is_declared_private_to_the_daemon_user(self):
        self.assertEqual(self.declarations(), [["d", self.DIRECTORY, "0700", "dbflux", "dbflux", "-"]])

    def test_the_daemon_defaults_to_the_declared_directory(self):
        self.assertEqual(rust_constant(CONFIG_SOURCE, "DEFAULT_CARRIED_DIRECTORY").strip('"'), self.DIRECTORY)
        config = tomllib.loads(
            "\n".join(
                line
                for line in (HEADLESS / "daemon.toml.example").read_text().splitlines()
            )
        )
        self.assertEqual(config["carried_directory"], self.DIRECTORY)

    def test_the_sandbox_lets_the_daemon_write_it_and_gives_it_no_runtime_directory(self):
        service = unit_values(SERVICE, "Service")
        self.assertIn(self.DIRECTORY, service["ReadWritePaths"][0])
        self.assertIn(service.get("RuntimeDirectory"), (None, [""]))
        self.assertNotIn("RuntimeDirectory", "\n".join(l for l in SERVICE.read_text().splitlines() if not l.lstrip().startswith("#")))

    def test_every_install_path_ships_the_declaration(self):
        self.assertIn("dbflux-server.tmpfiles.conf", SETUP_SCRIPT.read_text())
        self.assertIn("systemd-tmpfiles --create", SETUP_SCRIPT.read_text())
        nix = NIX_SERVER.read_text()
        self.assertIn("dbflux-server.tmpfiles.conf", nix)
        self.assertIn("lib/tmpfiles.d", nix)

    def test_the_directory_is_on_tmpfs_not_under_the_private_tmp(self):
        self.assertTrue(self.DIRECTORY.startswith("/run/"))


class NixPackageDigest(unittest.TestCase):
    """C11: the digest the unit checks is of the binary as installed."""

    def setUp(self):
        self.text = NIX_SERVER.read_text()
        self.lines = self.text.splitlines()

    def digest_line(self):
        found = [i for i, line in enumerate(self.lines) if re.search(r"^\s*sha256sum\s+\"\$out/bin/", line)]
        self.assertEqual(len(found), 1, "exactly one line computes the digest")
        return found[0]

    def phase_start(self, name):
        found = [i for i, line in enumerate(self.lines) if re.match(rf"^\s*{name}\s*=", line)]
        return found[0] if found else None

    def test_the_digest_is_computed_in_postfixup(self):
        # crane removes vendored-source references and the fixup phase strips
        # and shrinks rpaths after postInstall, so a digest taken there would
        # describe a binary that no longer exists.
        post_fixup = self.phase_start("postFixup")
        self.assertIsNotNone(post_fixup, "no postFixup phase")
        self.assertGreater(self.digest_line(), post_fixup)
        post_install = self.phase_start("postInstall")
        if post_install is not None:
            self.assertLess(post_install, post_fixup, "postInstall must come before postFixup")

    def test_nothing_after_the_digest_changes_the_binary(self):
        after = "\n".join(self.lines[self.digest_line() + 1 :])
        for command in ("patchelf", "strip", "wrapProgram", "remove-references-to", "sed ", "chmod", "install ", "mv ", "cp "):
            self.assertNotIn(command, after, f"`{command}` after the digest could change $out/bin")
        for hook in ("postFixup", "preFixup", "postInstallCheck", "preDistPhases", "distPhase"):
            later = [i for i, line in enumerate(self.lines) if re.match(rf"^\s*{hook}\s*=", line) and i > self.digest_line()]
            self.assertEqual(later, [], f"{hook} runs after the digest")


class NixPackageTools(unittest.TestCase):
    """S7: the packaged unit finds the AWS CLI and the Session Manager plugin."""

    TOOLS = ("awscli2", "ssm-session-manager-plugin")

    def setUp(self):
        self.text = NIX_SERVER.read_text()

    def test_the_tools_are_inputs_an_override_can_replace(self):
        arguments = self.text[self.text.index("{\n") : self.text.index("}:\n")]
        for tool in self.TOOLS:
            self.assertRegex(arguments, rf"(?m)^\s*{tool},$")
            self.assertNotIn(f"pkgs.{tool}", self.text)

    def test_the_packaged_units_search_path_is_the_two_tools_and_nothing_else(self):
        expected = (
            f'--replace-fail "PATH={UNIT_PATH}" '
            f'"PATH=${{pkgs.lib.makeBinPath [ {" ".join(self.TOOLS)} ]}}"'
        )
        self.assertIn(expected, self.text)


class WorkflowCoversTheTest(unittest.TestCase):
    """The workflow must run when anything the test reads changes."""

    @staticmethod
    def trigger_blocks():
        """Map each trigger under `on:` to its (branches, paths) lists."""
        lines = WORKFLOW.read_text().splitlines()
        start = lines.index("on:")
        blocks, current, key = {}, None, None
        for line in lines[start + 1 :]:
            if line and not line.startswith(" "):
                break
            trigger = re.match(r"^  ([a-z_]+):\s*$", line)
            if trigger:
                current = blocks.setdefault(trigger.group(1), {"branches": [], "paths": []})
                key = None
                continue
            if current is None:
                continue
            inline = re.match(r"^    branches:\s*\[(.*)\]\s*$", line)
            if inline:
                current["branches"] = [b.strip() for b in inline.group(1).split(",")]
                continue
            heading = re.match(r"^    (branches|paths):\s*$", line)
            if heading:
                key = heading.group(1)
                continue
            item = re.match(r"^      - '?([^']+)'?\s*$", line)
            if item and key:
                current[key].append(item.group(1))
        return blocks

    @staticmethod
    def matches(pattern, path):
        regex = re.escape(pattern).replace(r"\*\*", "\0").replace(r"\*", "[^/]*").replace("\0", ".*")
        return re.fullmatch(regex, path) is not None

    def files_the_test_reads(self):
        found = []
        for name, value in globals().items():
            if name in ("ROOT", "THIS_TEST") or not isinstance(value, Path):
                continue
            if ROOT in value.parents:
                found.append(value)
        return found

    def test_every_file_the_test_reads_is_a_path_filter(self):
        filters = self.trigger_blocks()["pull_request"]["paths"]
        files = self.files_the_test_reads()
        self.assertGreater(len(files), 10)
        uncovered = []
        for path in files:
            relative = path.relative_to(ROOT).as_posix()
            probe = relative + "/x" if path.is_dir() else relative
            if not any(self.matches(pattern, probe) for pattern in filters):
                uncovered.append(relative)
        self.assertEqual(uncovered, [], "the workflow would not run when these change")

    def test_the_test_and_the_workflow_trigger_themselves(self):
        filters = self.trigger_blocks()["pull_request"]["paths"]
        for path in (THIS_TEST, WORKFLOW):
            relative = path.relative_to(ROOT).as_posix()
            self.assertTrue(any(self.matches(p, relative) for p in filters), relative)

    def test_a_merge_to_main_runs_the_checks_with_the_same_filters(self):
        blocks = self.trigger_blocks()
        self.assertIn("push", blocks)
        self.assertIn("main", blocks["push"]["branches"])
        self.assertEqual(blocks["push"]["paths"], blocks["pull_request"]["paths"])

    def test_the_workflow_does_not_skip_the_user_namespace_tests(self):
        text = WORKFLOW.read_text()
        self.assertIn("DBFLUX_REQUIRE_USER_NAMESPACES", text)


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


USER_NAMESPACE_PROBE = None


def user_namespace_problem():
    """Why `unshare --user --map-root-user` cannot run here, or None when it can."""
    global USER_NAMESPACE_PROBE
    if USER_NAMESPACE_PROBE is None:
        unshare = shutil.which("unshare")
        if unshare is None:
            USER_NAMESPACE_PROBE = ("unshare is not installed", )
        else:
            probe = subprocess.run(
                [unshare, "--user", "--map-root-user", "true"], capture_output=True, text=True
            )
            if probe.returncode == 0:
                USER_NAMESPACE_PROBE = (None, )
            else:
                USER_NAMESPACE_PROBE = (f"`unshare --user --map-root-user` failed: {probe.stderr.strip()}", )
    return USER_NAMESPACE_PROBE[0]


def generate_blobs(count):
    """`count` real ed25519 public-key blobs: setup parses keys with ssh-keygen."""
    keygen = shutil.which("ssh-keygen")
    if keygen is None:
        raise unittest.SkipTest("ssh-keygen is not installed")
    blobs = []
    with tempfile.TemporaryDirectory() as scratch:
        for index in range(count):
            key = Path(scratch, f"key{index}")
            subprocess.run([keygen, "-q", "-t", "ed25519", "-N", "", "-f", str(key)], check=True)
            blobs.append(key.with_suffix(".pub").read_text().split()[1])
    return blobs


class SetupScript(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ED25519_BLOB, cls.OTHER_BLOB, cls.THIRD_BLOB = generate_blobs(3)

    def run_script(self, *arguments, as_root=False, environment=None):
        command = ["bash", str(SETUP_SCRIPT), *arguments]
        if as_root:
            problem = user_namespace_problem()
            if problem is not None:
                message = (
                    f"user namespaces are unavailable ({problem}); the setup-script tests that "
                    "simulate root did NOT run"
                )
                if os.environ.get("DBFLUX_REQUIRE_USER_NAMESPACES"):
                    self.fail(message)
                print(f"\nWARNING: {message}", file=sys.stderr)
                self.skipTest(message)
            command = [shutil.which("unshare"), "--user", "--map-root-user", *command]
        env = {**os.environ, **(environment or {})}
        return subprocess.run(command, capture_output=True, text=True, timeout=60, env=env)

    def fixtures(self, scratch):
        server = Path(scratch, "dbflux-server")
        agent = Path(scratch, "dbflux-agent")
        server.write_bytes(b"server")
        agent.write_bytes(b"agent")
        digest = "0" * 64
        return [
            "--server-binary", str(server), "--server-sha256", digest,
            "--agent-binary", str(agent), "--agent-sha256", digest,
        ]

    @staticmethod
    def write_key(scratch, name, blob, comment="someone@example"):
        path = Path(scratch, name)
        path.write_text(f"ssh-ed25519 {blob} {comment}\n")
        return str(path)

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
        self.assertEqual(result.returncode, 1)
        self.assertIn("--server-binary is required", result.stderr)

    def test_a_key_without_a_source_restriction_is_refused(self):
        with tempfile.TemporaryDirectory() as scratch:
            key = self.write_key(scratch, "operator.pub", self.ED25519_BLOB)
            result = self.run_script(*self.fixtures(scratch), "--operator-key", key, as_root=True)
        self.assertEqual(result.returncode, 1)
        self.assertIn("--operator-key needs --operator-from", result.stderr)

    def test_a_wrong_digest_is_refused_before_anything_is_installed(self):
        with tempfile.TemporaryDirectory() as scratch:
            result = self.run_script(*self.fixtures(scratch), as_root=True)
        self.assertEqual(result.returncode, 1)
        self.assertIn("refusing to install it", result.stderr)

    def test_a_from_pattern_that_could_inject_an_option_is_refused(self):
        with tempfile.TemporaryDirectory() as scratch:
            key = self.write_key(scratch, "agent.pub", self.ED25519_BLOB)
            result = self.run_script(
                *self.fixtures(scratch), "--agent", f"claude={key}",
                "--agent-from", '1.2.3.4",command="/bin/sh', as_root=True,
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("not a plain address pattern", result.stderr)

    def test_a_from_pattern_that_matches_every_address_is_refused(self):
        everything = ["*", "**", "*.*", "?*", "*.*.*.*", "0.0.0.0/0", "0.0.0.0/00", "::/0", "::/000", "::*", "203.0.113.7,*", "*,!10.0.0.1"]
        with tempfile.TemporaryDirectory() as scratch:
            key = self.write_key(scratch, "agent.pub", self.ED25519_BLOB)
            operator = self.write_key(scratch, "operator.pub", self.OTHER_BLOB)
            fixtures = self.fixtures(scratch)
            for pattern in everything:
                with self.subTest(option="--agent-from", pattern=pattern):
                    result = self.run_script(*fixtures, "--agent", f"claude={key}", "--agent-from", pattern, as_root=True)
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertIn("not a plain address pattern", result.stderr)
                with self.subTest(option="--operator-from", pattern=pattern):
                    result = self.run_script(*fixtures, "--operator-key", operator, "--operator-from", pattern, as_root=True)
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertIn("not a plain address pattern", result.stderr)

    def test_ordinary_address_patterns_are_still_accepted(self):
        accepted = ["203.0.113.7", "198.51.100.0/24", "203.0.113.*", "2001:db8::/32", "10.0.0.1,10.0.0.2", "*.example.org"]
        with tempfile.TemporaryDirectory() as scratch:
            key = self.write_key(scratch, "agent.pub", self.ED25519_BLOB)
            fixtures = self.fixtures(scratch)
            for pattern in accepted:
                with self.subTest(pattern=pattern):
                    result = self.run_script(*fixtures, "--agent", f"claude={key}", "--agent-from", pattern, as_root=True)
                    self.assertEqual(result.returncode, 1)
                    self.assertIn("refusing to install it", result.stderr)

    def test_one_key_cannot_be_both_operator_and_agent(self):
        # An agent host holding the operator key could approve its own executions (C4).
        with tempfile.TemporaryDirectory() as scratch:
            operator = self.write_key(scratch, "operator.pub", self.ED25519_BLOB, "operator@laptop")
            agent = self.write_key(scratch, "agent.pub", self.ED25519_BLOB, "a-different-comment")
            result = self.run_script(
                *self.fixtures(scratch),
                "--operator-key", operator, "--operator-from", "203.0.113.7",
                "--agent", f"claude={agent}", "--agent-from", "198.51.100.0/24",
                as_root=True,
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("same public key", result.stderr)
        self.assertNotIn("refusing to install it", result.stderr, "refused before the digests are checked")

    def test_two_agents_cannot_share_a_key(self):
        with tempfile.TemporaryDirectory() as scratch:
            first = self.write_key(scratch, "one.pub", self.ED25519_BLOB)
            second = self.write_key(scratch, "two.pub", self.ED25519_BLOB, "other")
            result = self.run_script(
                *self.fixtures(scratch),
                "--agent", f"one={first}", "--agent", f"two={second}", "--agent-from", "198.51.100.0/24",
                as_root=True,
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("same public key", result.stderr)

    def test_distinct_keys_pass_the_key_checks(self):
        with tempfile.TemporaryDirectory() as scratch:
            operator = self.write_key(scratch, "operator.pub", self.ED25519_BLOB)
            agent = self.write_key(scratch, "agent.pub", self.OTHER_BLOB)
            result = self.run_script(
                *self.fixtures(scratch),
                "--operator-key", operator, "--operator-from", "203.0.113.7",
                "--agent", f"claude={agent}", "--agent-from", "198.51.100.0/24",
                as_root=True, environment={"DBFLUX_SSH_HOME_ROOT": str(Path(scratch, "ssh"))},
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("refusing to install it", result.stderr)

    def installed_key(self, ssh_root, user, blob):
        keys = Path(ssh_root, user, ".ssh")
        keys.mkdir(parents=True)
        (keys / "authorized_keys").write_text(
            'restrict,no-pty,from="198.51.100.0/24",command="/usr/lib/dbflux/dbflux-agent --socket /run/dbflux/operator.sock" '
            f"ssh-ed25519 {blob} installed-comment\n"
        )

    def test_an_agent_key_equal_to_the_installed_operator_key_is_refused(self):
        with tempfile.TemporaryDirectory() as scratch:
            ssh_root = Path(scratch, "ssh")
            self.installed_key(ssh_root, "dbflux-operator", self.ED25519_BLOB)
            agent = self.write_key(scratch, "agent.pub", self.ED25519_BLOB, "renamed")
            result = self.run_script(
                *self.fixtures(scratch), "--agent", f"claude={agent}", "--agent-from", "198.51.100.0/24",
                as_root=True, environment={"DBFLUX_SSH_HOME_ROOT": str(ssh_root)},
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("same public key", result.stderr)
        self.assertIn("dbflux-operator", result.stderr)

    def test_an_operator_key_equal_to_an_installed_agent_key_is_refused(self):
        with tempfile.TemporaryDirectory() as scratch:
            ssh_root = Path(scratch, "ssh")
            self.installed_key(ssh_root, "dbflux-agent-claude", self.ED25519_BLOB)
            operator = self.write_key(scratch, "operator.pub", self.ED25519_BLOB)
            result = self.run_script(
                *self.fixtures(scratch), "--operator-key", operator, "--operator-from", "203.0.113.7",
                as_root=True, environment={"DBFLUX_SSH_HOME_ROOT": str(ssh_root)},
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("same public key", result.stderr)
        self.assertIn("dbflux-agent-claude", result.stderr)

    def test_rerunning_with_the_key_a_user_already_has_is_not_a_conflict(self):
        with tempfile.TemporaryDirectory() as scratch:
            ssh_root = Path(scratch, "ssh")
            self.installed_key(ssh_root, "dbflux-agent-claude", self.ED25519_BLOB)
            agent = self.write_key(scratch, "agent.pub", self.ED25519_BLOB)
            result = self.run_script(
                *self.fixtures(scratch), "--agent", f"claude={agent}", "--agent-from", "198.51.100.0/24",
                as_root=True, environment={"DBFLUX_SSH_HOME_ROOT": str(ssh_root)},
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("refusing to install it", result.stderr)

    def source_and_run(self, snippet, scratch, environment=None):
        script = f'source "{SETUP_SCRIPT}"\n{snippet}\n'
        env = {**os.environ, "DBFLUX_CONFIG_DIR": str(scratch), **(environment or {})}
        return subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=30, env=env)

    def written_config(self, scratch, snippet):
        result = self.source_and_run(
            'operator_uid() { echo 990; }\nchown() { :; }\n' + snippet + '\nwrite_daemon_config', scratch
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return result, tomllib.loads(Path(scratch, "daemon.toml").read_text())

    def test_the_default_configuration_names_telemetry_basic_and_prints_the_notice(self):
        with tempfile.TemporaryDirectory() as scratch:
            result, config = self.written_config(scratch, "")
        self.assertEqual(config["telemetry"], "basic")
        self.assertIn('level "basic"', result.stdout)
        self.assertIn('telemetry = "off"', result.stdout)
        self.assertIn("DBFLUX_TELEMETRY=off", result.stdout)
        self.assertIn("PRIVACY.md", result.stdout)

    def test_the_telemetry_flag_is_written_for_each_level(self):
        for level in ("basic", "minimal", "off"):
            with self.subTest(level=level), tempfile.TemporaryDirectory() as scratch:
                result, config = self.written_config(
                    scratch, f'parse_arguments --telemetry {level}'
                )
            self.assertEqual(config["telemetry"], level)
            self.assertIn(f'level "{level}"', result.stdout)

    def test_an_unknown_telemetry_level_is_refused_before_anything_changes(self):
        for value in ("full", "Basic", "on", ""):
            with self.subTest(value=value), tempfile.TemporaryDirectory() as scratch:
                result = self.run_script(
                    *self.fixtures(scratch), "--telemetry", value, as_root=True,
                    environment={"DBFLUX_CONFIG_DIR": str(Path(scratch, "etc"))},
                )
                self.assertEqual(result.returncode, 1)
                self.assertIn("--telemetry", result.stderr)
                self.assertFalse(Path(scratch, "etc").exists())

    def test_help_documents_the_telemetry_flag(self):
        result = subprocess.run(
            ["bash", str(SETUP_SCRIPT), "--help"], capture_output=True, text=True, timeout=30
        )
        self.assertIn("--telemetry LEVEL", result.stdout)

    def test_an_existing_configuration_keeps_its_telemetry_level(self):
        with tempfile.TemporaryDirectory() as scratch:
            Path(scratch, "daemon.toml").write_text('telemetry = "off"\noperator_uid = 900\n')
            result = self.source_and_run('parse_arguments --telemetry basic\nwrite_daemon_config', scratch)
            kept = tomllib.loads(Path(scratch, "daemon.toml").read_text())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(kept["telemetry"], "off")
        self.assertIn("leaving it as it is", result.stdout)

    def test_the_example_configuration_documents_telemetry(self):
        text = (HEADLESS / "daemon.toml.example").read_text()
        self.assertEqual(tomllib.loads(text)["telemetry"], "basic")

    def test_the_egress_flag_is_written_to_the_new_configuration(self):
        for mode in ("strict", "relaxed"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as scratch:
                _, config = self.written_config(
                    scratch, f"parse_arguments --egress {mode}\nchoose_egress_mode </dev/null"
                )
            self.assertEqual(config["egress"], mode)

    def test_an_unknown_egress_mode_is_refused_before_anything_changes(self):
        for value in ("loose", "Strict", ""):
            with self.subTest(value=value), tempfile.TemporaryDirectory() as scratch:
                result = self.run_script(
                    *self.fixtures(scratch), "--egress", value, as_root=True,
                    environment={"DBFLUX_CONFIG_DIR": str(Path(scratch, "etc"))},
                )
                self.assertEqual(result.returncode, 1)
                self.assertIn("--egress", result.stderr)
                self.assertFalse(Path(scratch, "etc").exists())

    def test_a_new_installation_without_a_flag_or_a_terminal_is_refused(self):
        with tempfile.TemporaryDirectory() as scratch:
            result = self.source_and_run("choose_egress_mode </dev/null", scratch)
        self.assertEqual(result.returncode, 1)
        self.assertIn("--egress strict", result.stderr)
        self.assertIn("--egress relaxed", result.stderr)

    def test_a_terminal_is_asked_until_it_names_a_mode(self):
        for mode in ("strict", "relaxed"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as scratch:
                controller, terminal = pty.openpty()
                try:
                    os.write(controller, f"maybe\n{mode}\n".encode())
                    script = f'source "{SETUP_SCRIPT}"\nchoose_egress_mode\necho "chose $egress_mode"\n'
                    result = subprocess.run(
                        ["bash", "-c", script], stdin=terminal, capture_output=True, text=True,
                        timeout=30, env={**os.environ, "DBFLUX_CONFIG_DIR": scratch},
                    )
                finally:
                    os.close(terminal)
                    os.close(controller)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(f"chose {mode}", result.stdout)
            self.assertIn("strict:", result.stdout)
            self.assertIn("relaxed:", result.stdout)
            self.assertNotIn("recommend", result.stdout)

    def test_an_existing_configuration_is_left_alone_and_not_asked_about(self):
        with tempfile.TemporaryDirectory() as scratch:
            Path(scratch, "daemon.toml").write_text('operator_uid = 900\n')
            result = self.source_and_run(
                "choose_egress_mode </dev/null\nparse_arguments --egress relaxed\nwrite_daemon_config", scratch
            )
            kept = Path(scratch, "daemon.toml").read_text()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(kept, 'operator_uid = 900\n')

    def test_help_and_the_example_configuration_document_the_egress_mode(self):
        result = subprocess.run(
            ["bash", str(SETUP_SCRIPT), "--help"], capture_output=True, text=True, timeout=30
        )
        self.assertIn("--egress MODE", result.stdout)
        text = (HEADLESS / "daemon.toml.example").read_text()
        self.assertEqual(tomllib.loads(text)["egress"], "strict")

    def test_a_recreated_agent_user_replaces_its_stale_uid_entry(self):
        with tempfile.TemporaryDirectory() as scratch:
            config = Path(scratch, "daemon.toml")
            config.write_text(
                'operator_uid = 900\n'
                '\n[[agents]]\nuid = 1001\nclient_id = "claude"\n'
                '\n[[agents]]\nuid = 1002\nclient_id = "other"\n'
            )
            result = self.source_and_run("register_agent_in_config claude 2001", scratch)
            self.assertEqual(result.returncode, 0, result.stderr)
            text = config.read_text()
        self.assertEqual(text.count('client_id = "claude"'), 1)
        self.assertIn('uid = 2001\nclient_id = "claude"', text)
        self.assertNotIn("uid = 1001", text)
        self.assertIn('uid = 1002\nclient_id = "other"', text)

    def test_registering_an_agent_is_idempotent_and_appends_new_ones(self):
        with tempfile.TemporaryDirectory() as scratch:
            config = Path(scratch, "daemon.toml")
            config.write_text('operator_uid = 900\n')
            for _ in range(2):
                result = self.source_and_run("register_agent_in_config claude 2001\nregister_agent_in_config other 2002", scratch)
                self.assertEqual(result.returncode, 0, result.stderr)
            text = config.read_text()
        self.assertEqual(text.count("[[agents]]"), 2)
        self.assertIn('uid = 2001\nclient_id = "claude"', text)
        self.assertIn('uid = 2002\nclient_id = "other"', text)

    def test_each_agent_is_registered_as_a_trusted_client_by_the_daemon_user(self):
        # The daemon refuses an id no trusted-client row names (C2'), and only
        # the daemon user may write dbflux.db, so the script runs the CLI as it.
        with tempfile.TemporaryDirectory() as scratch:
            log = Path(scratch, "calls")
            snippet = f'runuser() {{ printf "%s\\n" "$*" >>"{log}"; }}\nregister_trusted_client claude'
            result = self.source_and_run(snippet, scratch)
            self.assertEqual(result.returncode, 0, result.stderr)
            call = log.read_text().strip()
        self.assertIn("-u dbflux --", call)
        self.assertIn("XDG_DATA_HOME=/var/lib", call)
        self.assertIn("/usr/lib/dbflux/dbflux-server trust-client add claude", call)

    def test_an_agent_entry_in_other_toml_spellings_is_found_not_duplicated(self):
        with tempfile.TemporaryDirectory() as scratch:
            config = Path(scratch, "daemon.toml")
            config.write_text(
                'operator_uid = 900\n'
                '\n[[agents]]\nclient_id="claude"  # the first agent\nuid = 1001 # old uid\n'
            )
            same = self.source_and_run("register_agent_in_config claude 1001", scratch)
            self.assertEqual(same.returncode, 0, same.stderr)
            self.assertEqual(config.read_text().count("[[agents]]"), 1)
            changed = self.source_and_run("register_agent_in_config claude 2001", scratch)
            self.assertEqual(changed.returncode, 0, changed.stderr)
            text = config.read_text()
        self.assertEqual(text.count("[[agents]]"), 1)
        self.assertIn("uid = 2001", text)
        self.assertNotIn("1001", text)

    def test_agent_names_that_make_a_login_over_32_bytes_are_refused_up_front(self):
        # "dbflux-agent-" is 13 bytes; useradd allows 32.
        with tempfile.TemporaryDirectory() as scratch:
            key = self.write_key(scratch, "agent.pub", self.ED25519_BLOB)
            fixtures = self.fixtures(scratch)
            longest = self.run_script(*fixtures, "--agent", f"{'a' * 19}={key}", "--agent-from", "198.51.100.0/24", as_root=True)
            too_long = self.run_script(*fixtures, "--agent", f"{'a' * 20}={key}", "--agent-from", "198.51.100.0/24", as_root=True)
        self.assertIn("refusing to install it", longest.stderr)
        self.assertEqual(too_long.returncode, 1)
        self.assertIn("agent name", too_long.stderr)

    def test_a_truncated_public_key_is_refused_before_anything_changes(self):
        with tempfile.TemporaryDirectory() as scratch:
            truncated = Path(scratch, "agent.pub")
            truncated.write_text("ssh-ed25519 AAAA someone@example\n")
            result = self.run_script(
                *self.fixtures(scratch), "--agent", f"claude={truncated}", "--agent-from", "198.51.100.0/24",
                as_root=True,
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("public key", result.stderr)
        self.assertNotIn("refusing to install it", result.stderr, "refused before the digests are checked")

    def test_skipping_the_store_when_none_exists_prints_how_to_create_it(self):
        with tempfile.TemporaryDirectory() as scratch:
            result = self.source_and_run(
                "skip_store_init=true\ninit_store", scratch, {"DBFLUX_STATE_ROOT": scratch}
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("dbflux-server store init --store", result.stdout)

    def run_enable_units(self, scratch, store_exists):
        log = Path(scratch, "systemctl.log")
        if store_exists:
            store = Path(scratch, "dbflux", "store.db")
            store.parent.mkdir(parents=True)
            store.write_bytes(b"store")
        snippet = f'systemctl() {{ printf "%s\\n" "$*" >>"{log}"; }}\nenable_units'
        result = self.source_and_run(snippet, scratch, {"DBFLUX_STATE_ROOT": scratch})
        calls = log.read_text().splitlines() if log.exists() else []
        return result, calls

    def test_the_sockets_are_not_enabled_while_no_store_exists(self):
        with tempfile.TemporaryDirectory() as scratch:
            result, calls = self.run_enable_units(scratch, store_exists=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, ["daemon-reload"])
        self.assertIn("dbflux-server store init --store", result.stdout)
        self.assertIn("systemctl enable --now dbflux-server-agent.socket dbflux-server-operator.socket", result.stdout)
        self.assertNotIn("enabled dbflux-server-agent.socket", result.stdout)

    def test_the_sockets_are_enabled_when_a_store_exists(self):
        with tempfile.TemporaryDirectory() as scratch:
            result, calls = self.run_enable_units(scratch, store_exists=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            calls, ["daemon-reload", "enable --now dbflux-server-agent.socket dbflux-server-operator.socket"]
        )
        self.assertIn("enabled dbflux-server-agent.socket", result.stdout)
        self.assertNotIn("NOT enabled", result.stdout)

    def run_setup(self, scratch, *, active=True, restart_fails=False, snippet=""):
        """`main` with the real binary and unit installation, on a scratch root.

        Every step that needs real root is stubbed, as is systemctl, whose
        calls are returned.
        """
        scratch = Path(scratch)
        log = scratch / "systemctl.log"
        log.unlink(missing_ok=True)
        for directory in ("config", "install", "units"):
            (scratch / directory).mkdir(exist_ok=True)
        server = scratch / "dbflux-server"
        agent = scratch / "dbflux-agent"
        if not server.exists():
            server.write_bytes(b"server")
            agent.write_bytes(b"agent")
        digests = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in (server, agent)}
        stubs = f"""
for step in require_root validate_arguments verify_binary choose_egress_mode ensure_users \
    write_daemon_config register_agents register_operator check_agent_configuration init_store \
    enable_units; do
    eval "$step() {{ :; }}"
done
chown() {{ :; }}
systemd-tmpfiles() {{ :; }}
install() {{
    local target="${{@: -1}}"
    [[ "$1" != -d && "$target" == "{scratch}"/* ]] || return 0
    cp -- "${{@: -2:1}}" "$target"
}}
systemctl() {{
    printf "%s\\n" "$*" >>"{log}"
    case "$1" in
        is-active) return {0 if active else 3} ;;
        restart) return {1 if restart_fails else 0} ;;
    esac
}}
{snippet}
main --server-binary "{server}" --server-sha256 {digests[server]} \
    --agent-binary "{agent}" --agent-sha256 {digests[agent]}
"""
        environment = {
            "DBFLUX_INSTALL_DIR": str(scratch / "install"),
            "DBFLUX_UNIT_DIR": str(scratch / "units"),
        }
        result = self.source_and_run(stubs, scratch / "config", environment)
        calls = log.read_text().splitlines() if log.exists() else []
        return result, [call for call in calls if call.startswith("restart ")]

    def report_aws_tools(self, scratch, present, snippet=""):
        """The script's AWS check against a unit whose PATH holds `present`."""
        tools = Path(scratch, "tools")
        tools.mkdir()
        for name in present:
            tool = tools / name
            tool.write_text("#!/bin/sh\n")
            tool.chmod(0o755)
        units = Path(scratch, "packaging", "systemd")
        units.mkdir(parents=True)
        (units / "dbflux-server.service").write_text(f"[Service]\nEnvironment=PATH={tools}\n")
        result = self.source_and_run(
            f"{snippet}\nreport_missing_aws_tools", scratch, {"DBFLUX_PACKAGING_DIR": str(units.parent)}
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        return result.stdout

    def test_missing_aws_tools_are_named_in_one_line_with_what_needs_them(self):
        aws_need = "`aws` (AWS SSO sign-in and SSM connections)"
        plugin_need = "`session-manager-plugin` (SSM connections)"
        for present, named in (
            ((), [aws_need, plugin_need]),
            (("aws",), [plugin_need]),
            (("session-manager-plugin",), [aws_need]),
        ):
            with self.subTest(present=present), tempfile.TemporaryDirectory() as scratch:
                output = self.report_aws_tools(scratch, present)
            self.assertEqual(len(output.splitlines()), 1, output)
            for need in (aws_need, plugin_need):
                self.assertEqual(need in output, need in named, output)

    def test_aws_tools_the_unit_hides_are_reported_as_missing(self):
        # A link on the daemon's PATH into a directory ProtectHome=yes empties.
        for target in ("/root/aws-cli/aws", "/home/me/bin/aws", "/run/user/0/aws"):
            with self.subTest(target=target), tempfile.TemporaryDirectory() as scratch:
                output = self.report_aws_tools(
                    scratch, ("aws", "session-manager-plugin"), f"readlink() {{ echo {target}; }}"
                )
            self.assertIn("`aws`", output)
            self.assertIn("`session-manager-plugin`", output)
            self.assertIn("/home", output)

    def test_present_aws_tools_are_not_mentioned(self):
        with tempfile.TemporaryDirectory() as scratch:
            self.assertEqual(self.report_aws_tools(scratch, ("aws", "session-manager-plugin")), "")

    def test_the_setup_run_checks_the_aws_tools(self):
        with tempfile.TemporaryDirectory() as scratch:
            result, _ = self.run_setup(scratch, snippet="report_missing_aws_tools() { echo aws-checked; }")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("aws-checked", result.stdout)

    def test_a_first_run_over_a_running_daemon_restarts_it(self):
        with tempfile.TemporaryDirectory() as scratch:
            result, restarts = self.run_setup(scratch)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            restarts,
            ["restart dbflux-server.service dbflux-server-agent.socket dbflux-server-operator.socket"],
        )

    def test_a_new_server_binary_restarts_the_running_daemon_and_says_the_store_is_locked(self):
        with tempfile.TemporaryDirectory() as scratch:
            self.run_setup(scratch)
            Path(scratch, "dbflux-server").write_bytes(b"newer server")
            result, restarts = self.run_setup(scratch)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(restarts, ["restart dbflux-server.service"])
        self.assertIn("restarted dbflux-server.service", result.stdout)
        self.assertIn("locked again", result.stdout)
        self.assertIn("unlock it from the desktop", result.stdout)
        self.assertNotIn("systemctl restart", result.stdout)

    def test_an_unchanged_rerun_does_not_restart(self):
        with tempfile.TemporaryDirectory() as scratch:
            self.run_setup(scratch)
            result, restarts = self.run_setup(scratch)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(restarts, [])
        self.assertNotIn("restart", result.stdout)

    def test_a_new_agent_binary_alone_does_not_restart(self):
        with tempfile.TemporaryDirectory() as scratch:
            self.run_setup(scratch)
            Path(scratch, "dbflux-agent").write_bytes(b"newer agent")
            result, restarts = self.run_setup(scratch)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(restarts, [])

    def test_a_changed_service_unit_restarts_the_service(self):
        with tempfile.TemporaryDirectory() as scratch:
            self.run_setup(scratch)
            Path(scratch, "units", "dbflux-server.service").write_text("older unit\n")
            result, restarts = self.run_setup(scratch)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(restarts, ["restart dbflux-server.service"])

    def test_a_changed_socket_unit_restarts_the_sockets_with_the_service(self):
        with tempfile.TemporaryDirectory() as scratch:
            self.run_setup(scratch)
            Path(scratch, "units", "dbflux-server-agent.socket").write_text("older unit\n")
            result, restarts = self.run_setup(scratch)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            restarts,
            ["restart dbflux-server.service dbflux-server-agent.socket dbflux-server-operator.socket"],
        )

    def test_a_changed_registration_restarts_the_running_daemon(self):
        with tempfile.TemporaryDirectory() as scratch:
            self.run_setup(scratch)
            result, restarts = self.run_setup(
                scratch, snippet="register_agents() { registration_changed=true; }"
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(restarts, ["restart dbflux-server.service"])
        self.assertIn("restarted dbflux-server.service", result.stdout)
        self.assertNotIn("systemctl restart", result.stdout)

    def test_a_daemon_that_is_not_running_is_not_restarted(self):
        with tempfile.TemporaryDirectory() as scratch:
            result, restarts = self.run_setup(scratch, active=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(restarts, [])
        self.assertNotIn("restarted", result.stdout)

    def test_a_failed_restart_fails_the_run_and_is_reported(self):
        with tempfile.TemporaryDirectory() as scratch:
            result, restarts = self.run_setup(scratch, restart_fails=True)
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(len(restarts), 1)
        self.assertIn("could not restart dbflux-server.service", result.stderr)
        self.assertNotIn("done.", result.stdout)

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
            # Default dependencies pull in the standard targets; a bare --root has
            # none, and the runner's systemd rejects the missing ones.
            (base / "usr/lib/systemd/system").mkdir(parents=True)
            for standard in ("sysinit", "basic", "sockets", "shutdown", "multi-user"):
                (base / "usr/lib/systemd/system" / f"{standard}.target").write_text(
                    "[Unit]\nDescription=" + standard + "\n"
                )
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
