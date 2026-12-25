"""The release GPG key stays in a job that only signs; no credentials needed."""
import hashlib
import os
import pathlib
import re
import subprocess
import tempfile
import textwrap
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github/workflows"

# Expressions ignore case, and the whole context can be handed over at once.
SECRET = re.compile(r"secrets\.GPG_(?:PRIVATE_KEY|PASSPHRASE)|secrets\[|toJSON\(\s*secrets", re.IGNORECASE)
COMPILES = re.compile(
    r"\bcargo (?:build|test|run|check|clippy|nextest)\b|appimage-build\.sh|\bgo install\b"
    r"|\bbrew install\b|\bcreate-dmg\b|nfpm package|Inno-Setup-Action|appimagetool"
)


def jobs(path):
    body = path.read_text(encoding="utf-8").split("\njobs:\n", 1)[1]
    parts = re.split(r"^  ([A-Za-z0-9_-]+):\n", body, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2]))


class GpgKeyIsolationTests(unittest.TestCase):
    def setUp(self):
        self.build = jobs(WORKFLOWS / "build.yml")
        self.sign = self.build["sign"]

    def test_no_job_with_a_compile_step_references_the_gpg_secrets(self):
        compiling = []
        for path in sorted(WORKFLOWS.glob("*.yml")):
            for name, job in jobs(path).items():
                if COMPILES.search(job):
                    compiling.append((path.name, name))
                    self.assertIsNone(SECRET.search(job), f"{path.name}: job {name} compiles and holds the GPG key")
        for name in ("build-linux", "build-macos", "build-windows"):
            self.assertIn(("build.yml", name), compiling)

    def test_only_the_sign_job_references_the_gpg_secrets(self):
        holders = [
            (path.name, name)
            for path in sorted(WORKFLOWS.glob("*.yml"))
            for name, job in jobs(path).items()
            if SECRET.search(job)
        ]
        self.assertEqual(holders, [("build.yml", "sign")])
        self.assertIsNone(COMPILES.search(self.sign))

    def test_no_workflow_level_environment_holds_the_gpg_secrets(self):
        for path in sorted(WORKFLOWS.glob("*.yml")):
            header = path.read_text(encoding="utf-8").split("\njobs:\n", 1)[0]
            self.assertIsNone(SECRET.search(header), path.name)

    def test_sign_job_waits_for_every_build_and_reads_only(self):
        self.assertIn("needs: [build-linux, build-macos, build-windows]", self.sign)
        self.assertIn("    permissions:\n      contents: read\n\n", self.sign)

    def test_checksums_cover_the_bytes_after_the_packages_are_signed(self):
        order = [
            self.sign.index(f"- name: {step}\n")
            for step in (
                "Sign .deb packages",
                "Sign .rpm packages",
                "Sign artifacts",
                "Generate checksums",
                "Add stable names for the Linux packages",
                "Verify every signature with the public key",
                "Upload artifacts",
            )
        ]
        self.assertEqual(order, sorted(order))
        linux = self.build["build-linux"]
        self.assertNotIn("sha256sum *.deb", linux)
        self.assertNotIn("sha256sum *.rpm", linux)

    def test_only_signed_artifacts_carry_the_names_publication_downloads(self):
        for name in ("build-linux", "build-macos", "build-windows"):
            uploads = re.findall(r"^          name: (\S+-.*)$", self.build[name], re.MULTILINE)
            published = [upload for upload in uploads if re.match(r"(linux|macos|windows)-", upload)]
            self.assertEqual(published, [], name)
        self.assertIn("name: ${{ matrix.platform }}", self.sign)


class FilesToSignTests(unittest.TestCase):
    """Runs the sign job's own check: file names come from jobs that ran third-party code."""

    DEB = "dbflux_1.2.3_linux_amd64.deb"
    RPM = "dbflux-1.2.3-1.x86_64.rpm"
    LINUX = ("dbflux-linux-amd64.tar.gz", "dbflux-x86_64.AppImage", "dbflux-x86_64.AppImage.zsync")

    def check(self, files, platform="linux-amd64", channel="stable", version="1.2.3", link=None):
        step = jobs(WORKFLOWS / "build.yml")["sign"].split("- name: Check the files to sign\n", 1)[1]
        script = textwrap.dedent(step.split("\n      - name:", 1)[0].split("run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as root:
            dist = pathlib.Path(root, "dist")
            dist.mkdir()
            for name, content in dict(files).items():
                (dist / name).write_text(content)
            if link:
                (dist / link).unlink()
                (dist / link).symlink_to("/etc/hostname")
            env = {**os.environ, "PLATFORM": platform, "ARCH": "amd64", "RPM_ARCH": "x86_64",
                   "CHANNEL": channel, "VERSION": version}
            return subprocess.run(["bash", "-e", "-c", script], cwd=root, env=env, capture_output=True).returncode

    def linux(self, *packages, **options):
        return self.check({name: "x" for name in (*self.LINUX, *packages)}, **options)

    def test_the_release_package_names_are_accepted(self):
        self.assertEqual(self.linux(self.DEB, self.RPM), 0)
        self.assertEqual(self.linux("dbflux_1.2.3-rc.0_linux_amd64.deb", "dbflux-1.2.3-rc.0-1.x86_64.rpm",
                                    channel="rc", version="1.2.3-rc.0"), 0)
        self.assertEqual(self.linux("dbflux-nightly_1.2.3-nightly+abc1234_linux_amd64.deb",
                                    "dbflux-nightly-1.2.3-nightly+abc1234-1.x86_64.rpm",
                                    channel="nightly", version="1.2.3-nightly+abc1234"), 0)

    def test_a_package_name_that_a_signing_tool_reads_as_an_option_is_refused(self):
        self.assertNotEqual(self.linux(self.DEB, "--eval=%(bash dbflux-linux-amd64.tar.gz).rpm"), 0)
        self.assertNotEqual(self.linux("--comment=x.deb", self.RPM), 0)

    def test_a_package_of_another_name_or_version_is_refused(self):
        self.assertNotEqual(self.linux("other_9.9.9_linux_amd64.deb", self.RPM), 0)

    def test_a_symbolic_link_is_refused(self):
        self.assertNotEqual(self.linux(self.DEB, self.RPM, link=self.DEB), 0)

    def test_a_checksum_that_does_not_match_its_file_is_refused(self):
        digest = hashlib.sha256(b"x").hexdigest()
        names = ("dbflux-windows-amd64.zip", "dbflux-windows-amd64-setup.exe")
        for listed, accepted in ((digest, True), (digest.upper(), True), ("0" * 64, False)):
            files = {name: "x" for name in names}
            files.update({f"{name}.sha256": f"{listed}  {name}\r\n" for name in names})
            self.assertEqual(self.check(files, platform="windows-amd64") == 0, accepted, listed)


if __name__ == "__main__":
    unittest.main()
