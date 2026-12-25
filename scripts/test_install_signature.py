#!/usr/bin/env python3
"""Checks that scripts/install.sh never installs a release it could not verify.

Each test runs the installer from stdin, as the website does, with a fake
`curl` that serves a scratch release and a fake `gpg`, both first on PATH, so
no test touches the network or the user's keyring.
"""

import hashlib
import io
import os
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

INSTALL_SCRIPT = Path(__file__).resolve().parent / "install.sh"
FINGERPRINT = "B39EB98E8860DAFB05670073A614B7D25134987A"

FAKE_CURL = """#!/bin/bash
while [[ $# -gt 0 ]]; do
    case $1 in
        -o) output="$2"; shift ;;
        https://*) url="$1" ;;
    esac
    shift
done
case $url in
    *keyserver*) name=release-key ;;
    *.sha256) name=checksum ;;
    *.asc) name=signature ;;
    *) name=tarball ;;
esac
[[ -f "$FAKE_RELEASE/$name" ]] || exit 22
cat "$FAKE_RELEASE/$name" > "$output"
"""

FAKE_GPG = """#!/bin/bash
case " $* " in
    *" --verify "*) echo "[GNUPG:] VALIDSIG $FAKE_SIGNER 2026-01-01 0 0 4 0 1 10 00 $FAKE_SIGNER" ;;
esac
"""


class InstallSignatureTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.scratch = Path(scratch.name)
        self.prefix = self.scratch / "prefix"
        self.release = self.scratch / "release"
        self.release.mkdir()

        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w:gz") as tarball:
            binary = tarfile.TarInfo("dbflux")
            binary.mode = 0o755
            binary.size = 10
            tarball.addfile(binary, io.BytesIO(b"#!/bin/sh\n"))
        data = archive.getvalue()
        (self.release / "tarball").write_bytes(data)
        (self.release / "checksum").write_text(f"{hashlib.sha256(data).hexdigest()}  dbflux.tar.gz\n")
        (self.release / "signature").write_text("signature")
        (self.release / "release-key").write_text("key")

        # Every tool of the machine except gpg, so a test can run without it.
        self.tools = self.scratch / "bin"
        self.tools.mkdir()
        for directory in os.environ["PATH"].split(os.pathsep):
            if not Path(directory).is_dir():
                continue
            for tool in Path(directory).iterdir():
                link = self.tools / tool.name
                if tool.name not in ("gpg", "curl", "wget", "ldd") and not link.is_symlink():
                    link.symlink_to(tool)
        self.write_tool("curl", FAKE_CURL)
        self.write_tool("ldd", "#!/bin/bash\n")
        self.write_tool("gpg", FAKE_GPG)

    def write_tool(self, name: str, content: str) -> None:
        path = self.tools / name
        path.write_text(content)
        path.chmod(0o755)

    def install(self, *options: str, signer: str = FINGERPRINT) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["bash", "-s", "--", "--prefix", str(self.prefix), "--version", "v9.9.9", *options],
            input=INSTALL_SCRIPT.read_text(),
            capture_output=True,
            text=True,
            env={
                "PATH": str(self.tools),
                "HOME": str(self.scratch),
                "FAKE_RELEASE": str(self.release),
                "FAKE_SIGNER": signer,
            },
        )

    def assert_nothing_installed(self) -> None:
        # The installer creates the prefix itself before it downloads.
        self.assertEqual(list(self.prefix.rglob("*")), [])

    def assert_refused(self, result: subprocess.CompletedProcess, reason: str) -> None:
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(reason, result.stderr)
        self.assertIn("--skip-verify", result.stderr)
        self.assert_nothing_installed()

    def assert_installed(self, result: subprocess.CompletedProcess) -> None:
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.prefix / "bin" / "dbflux").exists())

    def test_installs_a_release_signed_with_the_pinned_key(self):
        result = self.install()

        self.assert_installed(result)
        self.assertIn("GPG signature OK", result.stderr)

    def test_refuses_without_gpg(self):
        (self.tools / "gpg").unlink()

        self.assert_refused(self.install(), "gpg is needed")

    def test_refuses_a_release_without_a_signature(self):
        (self.release / "signature").unlink()

        self.assert_refused(self.install(), "Could not download the signature")

    def test_refuses_when_the_signing_key_cannot_be_fetched(self):
        (self.release / "release-key").unlink()

        self.assert_refused(self.install(), "Could not get the release signing key")

    def test_refuses_a_signature_from_another_key(self):
        self.assert_refused(self.install(signer="0" * 40), "GPG signature verification failed")

    def test_skip_verify_installs_without_the_check(self):
        (self.tools / "gpg").unlink()
        (self.release / "signature").unlink()

        for option in ("--skip-verify", "--skip-gpg-verify"):
            with self.subTest(option=option):
                result = self.install(option)

                self.assert_installed(result)
                self.assertIn("without verifying the release signature", result.stderr)

    def test_skip_verify_still_checks_the_checksum(self):
        (self.release / "checksum").write_text(f"{'0' * 64}  dbflux.tar.gz\n")

        result = self.install("--skip-verify")

        self.assertEqual(result.returncode, 1, result.stderr)
        self.assert_nothing_installed()


if __name__ == "__main__":
    unittest.main()
