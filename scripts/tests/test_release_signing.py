#!/usr/bin/env python3
"""Checks on the signed headless-server release and the setup script that verifies it.

Every key here is a throwaway generated into a temporary GNUPGHOME for the test
and deleted with it. No real signing key, secret or key material is read or
needed: the workflow's secrets are only checked by name.

The verification tests run `setup-headless-server.sh --verify-only`, which needs
no root, so they never skip for want of a user namespace. They need `gpg` and
`gpgv`; without them the tests fail rather than skip, so a runner that cannot
run them is never read as a pass.
"""

import hashlib
import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SETUP_SCRIPT = ROOT / "scripts" / "setup-headless-server.sh"
WORKFLOWS = ROOT / ".github" / "workflows"
SERVER_WORKFLOW = WORKFLOWS / "build-server.yml"
KEYS = ROOT / "packaging" / "keys"
PUBLIC_KEY = KEYS / "dbflux-release-signing.asc"

SERVER_NAME = "dbflux-server-linux-x86_64"
AGENT_NAME = "dbflux-agent-linux-x86_64"
OTHER_ARCH_NAME = "dbflux-server-linux-aarch64"


def gpg(home, *arguments, stdin=None):
    environment = {**os.environ, "GNUPGHOME": str(home)}
    return subprocess.run(
        ["gpg", "--batch", "--yes", "--pinentry-mode", "loopback", "--passphrase", "", *arguments],
        input=stdin, capture_output=True, text=True, env=environment, timeout=60, check=True,
    )


def fingerprints(home, *selector):
    output = gpg(home, "--list-keys", "--with-colons", "--with-subkey-fingerprints", *selector).stdout
    return [line.split(":")[9] for line in output.splitlines() if line.startswith("fpr:")]


class ThrowawayKey:
    """A signing key with a signing subkey, living only in its own GNUPGHOME."""

    def __init__(self, scratch, name):
        self.home = Path(scratch, f"gnupg-{name}")
        self.home.mkdir(mode=0o700)
        gpg(self.home, "--quick-generate-key", f"THROWAWAY test key {name} <{name}@invalid>", "ed25519", "cert", "never")
        self.primary = fingerprints(self.home)[0]
        gpg(self.home, "--quick-add-key", self.primary, "ed25519", "sign", "never")
        self.subkey = fingerprints(self.home)[-1]
        self.public = gpg(self.home, "--armor", "--export", self.primary).stdout

    def sign(self, target, output):
        gpg(self.home, "--local-user", f"{self.subkey}!", "--armor", "--detach-sign", "--output", str(output), str(target))

    def close(self):
        environment = {**os.environ, "GNUPGHOME": str(self.home)}
        subprocess.run(["gpgconf", "--kill", "all"], env=environment, capture_output=True, timeout=30)


class SignedReleaseVerification(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        for tool in ("gpg", "gpgv", "sha256sum"):
            if shutil.which(tool) is None:
                raise AssertionError(f"{tool} is required to run the signing tests")
        cls.scratch = tempfile.mkdtemp(prefix="dbflux-signing-test-")
        cls.key = ThrowawayKey(cls.scratch, "release")
        cls.other_key = ThrowawayKey(cls.scratch, "other")

    @classmethod
    def tearDownClass(cls):
        cls.key.close()
        cls.other_key.close()
        shutil.rmtree(cls.scratch, ignore_errors=True)

    def setUp(self):
        self.directory = Path(tempfile.mkdtemp(dir=self.scratch))
        self.release = self.directory / "release"
        self.release.mkdir()
        self.contents = {
            SERVER_NAME: b"server binary\n",
            AGENT_NAME: b"agent binary\n",
            OTHER_ARCH_NAME: b"server for the other architecture\n",
        }
        for name, data in self.contents.items():
            (self.release / name).write_bytes(data)
        self.sums = self.release / "SHA256SUMS"
        self.sums.write_text("".join(
            f"{hashlib.sha256(data).hexdigest()}  {name}\n" for name, data in sorted(self.contents.items())
        ))
        self.signature = self.release / "SHA256SUMS.asc"
        self.key.sign(self.sums, self.signature)
        self.public_key = self.directory / "public.asc"
        self.public_key.write_text(self.key.public)
        self.empty_packaging = self.directory / "packaging"
        self.empty_packaging.mkdir()

    def verify(self, *extra, environment=None, public_key=True):
        arguments = [
            "bash", str(SETUP_SCRIPT), "--verify-only",
            "--server-binary", str(self.release / SERVER_NAME),
            "--agent-binary", str(self.release / AGENT_NAME),
            "--sha256sums", str(self.sums),
        ]
        if public_key:
            arguments += ["--public-key", str(self.public_key)]
        arguments += list(extra)
        env = {**os.environ, "DBFLUX_PACKAGING_DIR": str(self.empty_packaging), **(environment or {})}
        return subprocess.run(arguments, capture_output=True, text=True, env=env, timeout=60)

    def assertRefused(self, result, message):
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("refusing", result.stderr)
        self.assertIn(message, result.stderr)
        self.assertNotIn("verified; nothing was installed", result.stdout)

    def test_a_valid_signature_and_matching_binaries_are_accepted(self):
        result = self.verify()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("both binaries match it", result.stdout)
        self.assertIn("verified; nothing was installed", result.stdout)
        self.assertEqual(result.stderr, "")

    def test_the_signature_may_be_given_explicitly(self):
        moved = self.directory / "elsewhere.sig"
        shutil.move(self.signature, moved)
        self.assertRefused(self.verify(), "no signature at")
        self.assertEqual(self.verify("--sha256sums-signature", str(moved)).returncode, 0)

    def test_a_tampered_binary_is_refused(self):
        (self.release / SERVER_NAME).write_bytes(b"server binary, modified\n")
        self.assertRefused(self.verify(), "does not match the signed SHA256SUMS")

    def test_a_tampered_agent_binary_is_refused(self):
        (self.release / AGENT_NAME).write_bytes(b"agent binary, modified\n")
        self.assertRefused(self.verify(), "does not match the signed SHA256SUMS")

    def test_a_tampered_sha256sums_is_refused(self):
        forged = hashlib.sha256(b"something else").hexdigest()
        self.sums.write_text(self.sums.read_text().replace(
            hashlib.sha256(self.contents[SERVER_NAME]).hexdigest(), forged))
        self.assertRefused(self.verify(), "signature of")

    def test_a_sha256sums_matching_the_tampered_binary_but_not_the_signature_is_refused(self):
        data = b"server binary, modified\n"
        (self.release / SERVER_NAME).write_bytes(data)
        self.sums.write_text(self.sums.read_text().replace(
            hashlib.sha256(self.contents[SERVER_NAME]).hexdigest(), hashlib.sha256(data).hexdigest()))
        self.assertRefused(self.verify(), "signature of")

    def test_a_signature_from_another_key_is_refused(self):
        self.other_key.sign(self.sums, self.signature)
        self.assertRefused(self.verify(), "signature of")

    def test_a_missing_signature_is_refused(self):
        self.signature.unlink()
        self.assertRefused(self.verify(), "no signature at")

    def test_an_empty_signature_is_refused(self):
        self.signature.write_text("")
        self.assertRefused(self.verify(), "signature of")

    def test_a_binary_the_release_does_not_list_is_refused(self):
        stranger = self.release / "dbflux-agent-from-elsewhere"
        stranger.write_bytes(b"not part of the release\n")
        result = self.verify("--agent-binary", str(stranger))
        self.assertRefused(result, "is not listed exactly once")

    def test_a_name_listed_twice_is_refused(self):
        self.sums.write_text(self.sums.read_text() + self.sums.read_text().splitlines()[0] + "\n")
        self.key.sign(self.sums, self.signature)
        self.assertRefused(self.verify(), "is not listed exactly once")

    def test_a_missing_public_key_explains_how_to_get_it(self):
        result = self.verify(public_key=False)
        self.assertEqual(result.returncode, 1)
        self.assertIn("release signing public key is not available", result.stderr)
        self.assertIn("packaging/keys/dbflux-release-signing.asc", result.stderr)
        self.assertIn("--server-sha256", result.stderr)
        self.assertIn("refusing", result.stderr)

    def test_a_file_that_is_not_a_public_key_is_refused(self):
        self.public_key.write_text("not a key\n")
        result = self.verify()
        self.assertEqual(result.returncode, 1)
        self.assertIn("is not an armored OpenPGP public key", result.stderr)

    def test_the_default_public_key_is_the_committed_one(self):
        packaging = self.directory / "packaging-with-key"
        (packaging / "keys").mkdir(parents=True)
        shutil.copy(self.public_key, packaging / "keys" / "dbflux-release-signing.asc")
        result = self.verify(environment={"DBFLUX_PACKAGING_DIR": str(packaging)}, public_key=False)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_the_pinned_fingerprint_may_be_the_subkey_or_the_primary(self):
        for fingerprint in (self.key.subkey, self.key.primary, self.key.subkey.lower()):
            result = self.verify("--signing-key-fingerprint", fingerprint)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_valid_signature_from_an_unexpected_key_is_refused_when_pinned(self):
        result = self.verify("--signing-key-fingerprint", self.other_key.primary)
        self.assertRefused(result, "not from the expected key")

    def test_a_malformed_pinned_fingerprint_is_refused(self):
        result = self.verify("--signing-key-fingerprint", "12345")
        self.assertEqual(result.returncode, 1)
        self.assertIn("--signing-key-fingerprint must be", result.stderr)

    def test_a_digest_on_the_command_line_cannot_stand_in_for_the_signature(self):
        result = self.verify("--server-sha256", "0" * 64)
        self.assertEqual(result.returncode, 1)
        self.assertIn("do not also pass --server-sha256", result.stderr)

    def test_signature_options_without_sha256sums_are_refused(self):
        program = (
            f'source "{SETUP_SCRIPT}"; public_key_file=/some/key; '
            f'server_sha256={"0" * 64}; agent_sha256={"0" * 64}; validate_digest_source'
        )
        result = subprocess.run(["bash", "-c", program], capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 1)
        self.assertIn("only apply with --sha256sums", result.stderr)

    def test_verify_only_without_sha256sums_is_refused(self):
        result = subprocess.run(
            ["bash", str(SETUP_SCRIPT), "--verify-only", "--server-binary", str(self.release / SERVER_NAME),
             "--agent-binary", str(self.release / AGENT_NAME),
             "--server-sha256", "0" * 64, "--agent-sha256", "0" * 64],
            capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 1)
        self.assertIn("--verify-only needs --sha256sums", result.stderr)

    def test_the_users_own_gnupg_home_is_not_touched(self):
        home = self.directory / "user-home"
        home.mkdir()
        result = self.verify(environment={"HOME": str(home), "GNUPGHOME": ""})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(list(home.iterdir()), [])


class SetupScriptHelp(unittest.TestCase):
    def test_help_documents_both_ways_to_vouch_for_the_binaries(self):
        result = subprocess.run(["bash", str(SETUP_SCRIPT), "--help"], capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0)
        for text in ("--sha256sums", "--sha256sums-signature", "--public-key",
                     "--signing-key-fingerprint", "--verify-only", "--server-sha256", "Built from source"):
            self.assertIn(text, result.stdout)

    def test_the_header_no_longer_claims_digests_come_from_unsigned_files(self):
        header = SETUP_SCRIPT.read_text().split("set -euo pipefail")[0]
        self.assertNotIn(".sha256 files", header)
        self.assertIn("gpgv", header)
        self.assertIn("computed yourself", header)


class ReleaseWorkflow(unittest.TestCase):
    def text(self):
        return SERVER_WORKFLOW.read_text()

    def test_every_action_in_the_signing_workflow_is_pinned_by_sha(self):
        uses = re.findall(r"^\s*(?:-\s*)?uses:\s*(\S+)", self.text(), re.MULTILINE)
        self.assertTrue(uses)
        for reference in uses:
            if reference.startswith("./"):
                continue
            self.assertRegex(reference, r"@[0-9a-f]{40}$", reference)

    def test_the_workflow_reads_the_two_agreed_secrets_and_the_fingerprint_variable(self):
        text = self.text()
        for name in ("RELEASE_SIGNING_KEY", "RELEASE_SIGNING_KEY_PASSPHRASE", "RELEASE_SIGNING_FINGERPRINT"):
            self.assertIn(name, text)

    def test_the_private_key_is_never_exported_or_traced(self):
        text = self.text()
        self.assertNotIn("set -x", text)
        self.assertNotIn("--export-secret", text)

    def test_signing_uses_an_ephemeral_home_that_is_wiped(self):
        text = self.text()
        self.assertIn("mktemp -d", text)
        self.assertIn("trap", text)
        self.assertIn("gpgconf --kill", text)
        self.assertIn("--local-user", text)

    def test_a_missing_key_fails_a_release_instead_of_succeeding_silently(self):
        text = self.text()
        self.assertIn("require_signing", text)
        self.assertRegex(text, r"::error::[^\n]*RELEASE_SIGNING_KEY")

    def test_the_release_and_nightly_workflows_publish_the_signed_assets(self):
        for name in ("release.yml", "nightly.yml"):
            text = (WORKFLOWS / name).read_text()
            self.assertIn("./.github/workflows/build-server.yml", text, name)
            self.assertIn("headless-server/SHA256SUMS", text, name)
            self.assertIn("headless-server/SHA256SUMS.asc", text, name)

    def test_the_release_requires_a_signature_and_the_nightly_does_not(self):
        release = (WORKFLOWS / "release.yml").read_text()
        nightly = (WORKFLOWS / "nightly.yml").read_text()
        self.assertRegex(release, r"require_signing:\s*true")
        self.assertRegex(nightly, r"require_signing:\s*false")

    def test_the_workflow_that_runs_these_tests_triggers_on_them(self):
        text = (WORKFLOWS / "headless-packaging.yml").read_text()
        for path in ("scripts/tests/**", "packaging/keys/**", ".github/workflows/build-server.yml"):
            self.assertIn(f"'{path}'", text)
        self.assertIn("scripts/tests", text.split("jobs:")[1])


class CommittedPublicKey(unittest.TestCase):
    """Until the maintainer commits the key there is nothing to check; afterwards it must be valid."""

    def test_the_committed_key_if_present_is_an_armored_public_key_only(self):
        if not PUBLIC_KEY.exists():
            self.skipTest("the maintainer has not committed packaging/keys/dbflux-release-signing.asc yet")
        text = PUBLIC_KEY.read_text()
        self.assertIn("BEGIN PGP PUBLIC KEY BLOCK", text)
        self.assertNotIn("PRIVATE KEY", text)

    def test_the_placeholder_directory_explains_who_adds_the_key(self):
        readme = (KEYS / "README.md").read_text()
        self.assertIn("dbflux-release-signing.asc", readme)
        self.assertIn("never", readme.lower())


class AwkPortability(unittest.TestCase):
    def test_no_awk_program_repeats_with_braces(self):
        programs = re.findall(r"(?:\bawk\b[^'\n]*|_AWK=)'([^']*)'", SETUP_SCRIPT.read_text())
        self.assertGreaterEqual(len(programs), 2, "no awk program found: update the pattern above")
        for program in programs:
            self.assertNotRegex(
                program, r"\{[0-9]",
                "Debian 12's awk (mawk 1.3.4-20200120) never matches a repetition such as [0-9]{64}, "
                "so every signed binary was refused there. Use + and check RLENGTH instead.",
            )


if __name__ == "__main__":
    unittest.main()
