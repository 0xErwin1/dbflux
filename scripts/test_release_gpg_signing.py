"""The release GPG key stays in a job that only signs; no credentials needed."""
import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github/workflows"

SECRET = re.compile(r"secrets\.GPG_(?:PRIVATE_KEY|PASSPHRASE)|secrets\[")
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


if __name__ == "__main__":
    unittest.main()
