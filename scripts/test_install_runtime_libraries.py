#!/usr/bin/env python3
"""Checks that scripts/install.sh reports the shared libraries DBFlux cannot load.

The release tarball carries a dynamically linked binary, and a desktop without
the X11 keyboard libraries installs it cleanly and then fails to start
(issue #1571). The installer now asks `ldd` about the installed binary and
names the package to install for every library it cannot resolve.

Each test installs a stand-in binary from a copy of the repository layout into
a scratch prefix, with a fake `ldd` first on PATH, so the result does not
depend on the libraries of the machine running the test.
"""

import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
INSTALL_SCRIPT = ROOT / "scripts" / "install.sh"
DEB_MANIFEST = ROOT / "packaging" / "nfpm.deb.yaml"
RPM_MANIFEST = ROOT / "packaging" / "nfpm.rpm.yaml"

# Every soname the installer knows a package for. A new dependency in the
# deb or rpm manifest must gain its soname here and in install.sh.
KNOWN_SONAMES = [
    "libxkbcommon-x11.so.0",
    "libxkbcommon.so.0",
    "libxcb.so.1",
    "libdbus-1.so.3",
    "libssl.so.3",
    "libcrypto.so.3",
    "libsystemd.so.0",
    "libgcc_s.so.1",
    "libstdc++.so.6",
    "libzstd.so.1",
]

# Packages every glibc system has; the installer cannot run without them.
BASE_PACKAGES = {"libc6"}

FAKE_LDD = """#!/bin/bash
printf '%s\\n' "$FAKE_LDD_OUTPUT"
"""


def manifest_depends(manifest: Path) -> list[str]:
    text = manifest.read_text(encoding="utf-8")
    block = text.split("depends:\n", 1)[1]
    return re.findall(r"^  - (\S+)$", block.split("\n\n", 1)[0].split("recommends:", 1)[0], re.M)


def not_found(*sonames: str) -> str:
    return "\n".join(f"\t{soname} => not found" for soname in sonames)


class InstallRuntimeLibrariesTest(unittest.TestCase):
    def setUp(self):
        self.scratch = Path(tempfile.mkdtemp(prefix="dbflux-install-test-"))
        self.addCleanup(shutil.rmtree, self.scratch)

        project = self.scratch / "project"
        (project / "scripts").mkdir(parents=True)
        shutil.copy(INSTALL_SCRIPT, project / "scripts" / "install.sh")
        binary = project / "dbflux"
        binary.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        binary.chmod(0o755)
        self.install_script = project / "scripts" / "install.sh"

        self.fake_bin = self.scratch / "bin"
        self.fake_bin.mkdir()
        ldd = self.fake_bin / "ldd"
        ldd.write_text(FAKE_LDD, encoding="utf-8")
        ldd.chmod(0o755)

        self.prefix = self.scratch / "prefix"

    def install(self, ldd_output: str) -> subprocess.CompletedProcess:
        environment = dict(os.environ)
        environment["PATH"] = f"{self.fake_bin}:{environment['PATH']}"
        environment["FAKE_LDD_OUTPUT"] = ldd_output
        return subprocess.run(
            [
                "bash",
                str(self.install_script),
                "--prefix",
                str(self.prefix),
                "--version",
                "v0.0.0",
            ],
            capture_output=True,
            text=True,
            env=environment,
            stdin=subprocess.DEVNULL,
            check=False,
        )

    def test_reports_success_when_every_library_resolves(self):
        result = self.install("\tlibxcb.so.1 => /usr/lib/libxcb.so.1 (0x00007f)")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.prefix / "bin" / "dbflux").exists())
        self.assertIn("DBFlux installed successfully!", result.stderr)
        self.assertIn("Run 'dbflux' to start the application.", result.stdout)
        self.assertNotIn("cannot start", result.stdout + result.stderr)

    def test_names_the_missing_library_and_its_package(self):
        result = self.install(
            "\tlibxcb.so.1 => /usr/lib/libxcb.so.1 (0x00007f)\n"
            + not_found("libxkbcommon-x11.so.0")
        )

        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.prefix / "bin" / "dbflux").exists())
        self.assertNotIn("DBFlux installed successfully!", output)
        self.assertIn(
            "DBFlux was installed, but it cannot start until these libraries are installed: "
            "libxkbcommon-x11.so.0",
            result.stderr,
        )
        self.assertIn("  Ubuntu/Debian: sudo apt install libxkbcommon-x11-0\n", result.stderr)
        self.assertIn("  Fedora:        sudo dnf install libxkbcommon-x11\n", result.stderr)
        self.assertIn("  Arch:          sudo pacman -S libxkbcommon-x11\n", result.stderr)
        self.assertNotIn("Run 'dbflux' to start the application.", output)

    def test_lists_an_unknown_library_by_its_soname(self):
        result = self.install(not_found("libunknown.so.7"))

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("libunknown.so.7", result.stderr)
        self.assertIn(
            "  No known package provides: libunknown.so.7\n", result.stderr
        )
        self.assertNotIn("sudo apt install", result.stdout + result.stderr)

    def test_lists_each_missing_library_once_and_merges_shared_packages(self):
        result = self.install(
            "\tlinux-vdso.so.1 (0x00007ffd)\n"
            + not_found("libssl.so.3", "libcrypto.so.3", "libssl.so.3")
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("installed: libssl.so.3 libcrypto.so.3\n", result.stderr)
        self.assertIn("  Ubuntu/Debian: sudo apt install libssl3\n", result.stderr)
        self.assertIn("  Arch:          sudo pacman -S openssl\n", result.stderr)
        self.assertIn("To uninstall:", result.stdout)

    def test_a_binary_ldd_cannot_read_counts_as_installed(self):
        (self.fake_bin / "ldd").write_text(
            "#!/bin/bash\necho '\tnot a dynamic executable' >&2\nexit 1\n",
            encoding="utf-8",
        )

        result = self.install("")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("DBFlux installed successfully!", result.stderr)
        self.assertIn("Run 'dbflux' to start the application.", result.stdout)

    def test_dry_run_does_not_inspect_the_binary(self):
        environment = dict(os.environ)
        environment["PATH"] = f"{self.fake_bin}:{environment['PATH']}"
        environment["FAKE_LDD_OUTPUT"] = not_found("libxkbcommon-x11.so.0")
        result = subprocess.run(
            [
                "bash",
                str(self.install_script),
                "--prefix",
                str(self.prefix),
                "--version",
                "v0.0.0",
                "--dry-run",
            ],
            capture_output=True,
            text=True,
            env=environment,
            stdin=subprocess.DEVNULL,
            check=False,
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("libxkbcommon-x11", result.stdout + result.stderr)

    def test_knows_a_package_for_every_packaged_dependency(self):
        result = self.install(not_found(*KNOWN_SONAMES))

        self.assertEqual(result.returncode, 0, result.stderr)
        apt_line = next(
            line for line in result.stderr.splitlines() if "sudo apt install" in line
        )
        dnf_line = next(
            line for line in result.stderr.splitlines() if "sudo dnf install" in line
        )
        self.assertNotIn("No known package", result.stderr)
        for package in manifest_depends(DEB_MANIFEST):
            if package in BASE_PACKAGES:
                continue
            with self.subTest(deb=package):
                self.assertIn(
                    package,
                    apt_line.split(),
                    f"packaging/nfpm.deb.yaml depends on {package}; map its soname to it "
                    "in runtime_library_packages() in scripts/install.sh",
                )
        for package in manifest_depends(RPM_MANIFEST):
            with self.subTest(rpm=package):
                self.assertIn(
                    package,
                    dnf_line.split(),
                    f"packaging/nfpm.rpm.yaml depends on {package}; map its soname to it "
                    "in runtime_library_packages() in scripts/install.sh",
                )


if __name__ == "__main__":
    unittest.main()
