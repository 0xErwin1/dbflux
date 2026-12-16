"""Deterministic contract tests; no release binaries or user configuration needed."""
import os
import pathlib
import subprocess
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/appimage-libraries.sh"


class LibraryPolicyTests(unittest.TestCase):
    def policy(self, name):
        return subprocess.run(
            ["bash", str(SCRIPT), "policy", name], capture_output=True, text=True
        )

    def test_bundle_application_dependencies(self):
        for name in ("libxkbcommon-x11.so.0", "libfontconfig.so.1", "libssl.so.3",
                     "libxcb.so.1", "libfreetype.so.6"):
            with self.subTest(name=name):
                result = self.policy(name)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.strip(), "bundle")

    def test_keep_glibc_and_gpu_stack_on_host(self):
        for name in ("libc.so.6", "libm.so.6", "ld-linux-aarch64.so.1",
                     "ld-linux-x86-64.so.2", "libnss_files.so.2", "libGL.so.1",
                     "libEGL.so.1", "libvulkan.so.1", "libdrm.so.2",
                     "libGLX_nvidia.so.0", "libgbm.so.1", "libGLESv2.so.2",
                     "libstdc++.so.6", "libgcc_s.so.1"):
            with self.subTest(name=name):
                result = self.policy(name)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.strip(), "host")

    def test_glibc_ceiling_and_unresolved_libraries(self):
        with tempfile.TemporaryDirectory(prefix="dbflux-packaging-") as temporary:
            directory = pathlib.Path(temporary)
            tools = directory / "tools"
            tools.mkdir()
            for name, body in {
                "readelf": 'printf "%s\\n" "${TEST_GLIBC:-GLIBC_2.35}" "${TEST_CXX:-}"',
                "ldd": 'printf "%s\\n" "${TEST_LDD:-libc.so.6 => /lib/libc.so.6 (0x1)}"',
            }.items():
                tool = tools / name
                tool.write_text("#!/bin/sh\n" + body + "\n")
                tool.chmod(0o755)
            appdir = directory / "AppDir"
            (appdir / "usr/bin").mkdir(parents=True)
            (appdir / "usr/lib").mkdir()
            (appdir / "usr/bin/dbflux").touch()
            (appdir / "usr/lib/libfontconfig.so.1").touch()
            environment = dict(os.environ, PATH=f"{tools}:{os.environ['PATH']}")

            def verify(**overrides):
                return subprocess.run(
                    ["bash", str(SCRIPT), "verify", str(appdir)],
                    env=dict(environment, **overrides), capture_output=True, text=True,
                )

            self.assertEqual(verify().returncode, 0)
            too_new = verify(TEST_GLIBC="GLIBC_2.39")
            self.assertNotEqual(too_new.returncode, 0)
            self.assertIn("exceeds 2.35", too_new.stderr)
            for jammy_runtime in ("GLIBCXX_3.4.30", "CXXABI_1.3.13"):
                with self.subTest(jammy_runtime=jammy_runtime):
                    accepted = verify(TEST_CXX=jammy_runtime)
                    self.assertEqual(accepted.returncode, 0, accepted.stderr)
            for newer_runtime, diagnostic in (
                ("GLIBCXX_3.4.32", "GLIBCXX_3.4.32 exceeds 3.4.30"),
                ("CXXABI_1.3.15", "CXXABI_1.3.15 exceeds 1.3.13"),
            ):
                with self.subTest(newer_runtime=newer_runtime):
                    rejected = verify(TEST_CXX=newer_runtime)
                    self.assertEqual(rejected.returncode, 1, rejected.stderr)
                    self.assertIn(diagnostic, rejected.stderr)
            glibc_only = subprocess.run(
                ["bash", str(SCRIPT), "glibc", str(appdir / "usr/bin/dbflux")],
                env=dict(environment, TEST_CXX="GLIBCXX_3.4.32"),
                capture_output=True, text=True,
            )
            self.assertEqual(glibc_only.returncode, 1, glibc_only.stderr)
            self.assertIn("GLIBCXX_3.4.32 exceeds 3.4.30", glibc_only.stderr)
            missing = verify(TEST_LDD="libxkbcommon-x11.so.0 => not found")
            self.assertNotEqual(missing.returncode, 0)
            self.assertIn("not found", missing.stderr)
            host_only = verify(TEST_LDD="libxcb.so.1 => /lib/libxcb.so.1 (0x1)")
            self.assertNotEqual(host_only.returncode, 0)
            self.assertIn("Unbundled dependency", host_only.stderr)
            for forbidden in ("libc.so.6", "libstdc++.so.6", "libgcc_s.so.1"):
                with self.subTest(forbidden=forbidden):
                    (appdir / "usr/lib" / forbidden).touch()
                    rejected = verify()
                    self.assertEqual(rejected.returncode, 1, rejected.stderr)
                    self.assertIn("Forbidden bundled", rejected.stderr)
                    self.assertIn(forbidden, rejected.stderr)
                    (appdir / "usr/lib" / forbidden).unlink()

    def test_invalid_library_arguments_have_explicit_diagnostics(self):
        cases = (
            ([], "Expected a mode and one argument"),
            (["bundle"], "Expected a mode and one argument"),
            (["verify", "AppDir", "extra"], "Expected a mode and one argument"),
            (["invalid", "value"], "Unknown mode: invalid"),
            (["policy", ""], "Argument must not be empty"),
        )
        for arguments, diagnostic in cases:
            with self.subTest(arguments=arguments):
                result = subprocess.run(
                    ["bash", str(SCRIPT), *arguments], capture_output=True, text=True
                )
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(diagnostic, result.stderr)
                self.assertIn("Usage:", result.stderr)

    def test_container_scripts_reject_invalid_arguments_before_installing(self):
        for script_name in ("appimage-build.sh", "appimage-verify.sh"):
            script_path = ROOT / "scripts" / script_name
            for arguments in ([], ["invalid"], ["value", "extra"]):
                with self.subTest(script=script_name, arguments=arguments):
                    result = subprocess.run(
                        ["bash", str(script_path), *arguments],
                        capture_output=True, text=True,
                    )
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertTrue(result.stderr.strip())
                    self.assertNotIn("apt-get", result.stderr)

    def test_missing_appdir_files_have_explicit_diagnostics(self):
        with tempfile.TemporaryDirectory(prefix="dbflux-packaging-") as temporary:
            for mode in ("bundle", "verify"):
                result = subprocess.run(
                    ["bash", str(SCRIPT), mode, temporary],
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn("Required file not found:", result.stderr)
                self.assertIn("usr/bin/dbflux", result.stderr)

    def test_container_build_uses_a_current_cxx_toolchain(self):
        # Jammy's GCC 11 and mold 1.0.3 produced a binary whose bundled DuckDB
        # failed every file open (issue #1528).
        build = (ROOT / "scripts/appimage-build.sh").read_text()
        self.assertIn("ppa:ubuntu-toolchain-r/test", build)
        self.assertIn("g++-13", build)
        self.assertIn("mold-2.41.0-x86_64-linux.tar.gz", build)
        self.assertIn(
            "a3696680d99e692970590a178bc3a33d78d60d1c6dc9db7a11b557b02b751f5d", build
        )
        self.assertIn("sha256sum --check", build)
        self.assertIn(
            "-C link-arg=-Wl,-Bstatic -C link-arg=-lstdc++ -C link-arg=-lgcc -C link-arg=-Wl,-Bdynamic", build
        )
        self.assertIn('export "CXXSTDLIB_${target_variable}="', build)
        self.assertIn('export "CARGO_TARGET_${target_variable^^}_LINKER=gcc-13"', build)
        self.assertIn('link_flags="-C link-arg=-fuse-ld=mold"', build)
        smoke_test = "cargo test --release --locked -p dbflux_driver_duckdb --lib"
        self.assertIn(smoke_test, build)
        self.assertLess(build.index("cargo build --release"), build.index(smoke_test))
        self.assertLess(build.index(smoke_test), build.index("appimage-libraries.sh bundle"))

    def test_version_ceilings_read_real_readelf_output(self):
        accepted = [
            "GLIBC_2.2.5", "GLIBC_2.34", "GLIBC_2.35", "GLIBC_PRIVATE",
            "GLIBCXX_3.4", "GLIBCXX_3.4.9", "GLIBCXX_3.4.21", "GLIBCXX_3.4.30",
            "CXXABI_1.3.9", "CXXABI_1.3.13", "CXXABI_TM_1",
        ]
        rejected = {
            "GLIBC_2.36": "GLIBC_2.36 exceeds 2.35",
            "GLIBC_3.0": "GLIBC_3.0 exceeds 2.35",
            "GLIBCXX_3.4.31": "GLIBCXX_3.4.31 exceeds 3.4.30",
            "GLIBCXX_3.4.100": "GLIBCXX_3.4.100 exceeds 3.4.30",
            "CXXABI_1.3.14": "CXXABI_1.3.14 exceeds 1.3.13",
        }
        with tempfile.TemporaryDirectory(prefix="dbflux-ceiling-") as temporary:
            directory = pathlib.Path(temporary)
            tools = directory / "tools"
            tools.mkdir()
            readelf = tools / "readelf"
            readelf.write_text('#!/bin/sh\ncat "$READELF_FIXTURE"\n')
            readelf.chmod(0o755)
            binary = directory / "dbflux"
            binary.touch()
            fixture = directory / "fixture"

            def check(names):
                fixture.write_text("".join(
                    f"  0x{index:04x}:   Name: {name}  Flags: none  Version: {index + 2}\n"
                    for index, name in enumerate(names)
                ))
                return subprocess.run(
                    ["bash", str(SCRIPT), "glibc", str(binary)],
                    env=dict(os.environ, PATH=f"{tools}:{os.environ['PATH']}",
                             READELF_FIXTURE=str(fixture)),
                    capture_output=True, text=True,
                )

            result = check(accepted)
            self.assertEqual(result.returncode, 0, result.stderr)
            for name, diagnostic in rejected.items():
                with self.subTest(name=name):
                    result = check(accepted + [name])
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertIn(diagnostic, result.stderr)

    def test_both_builds_use_older_environment(self):
        workflow = (ROOT / ".github/workflows/build.yml").read_text()
        linux = workflow.split("  build-macos:")[0]
        self.assertIn("ubuntu:22.04", linux)
        self.assertIn("appimage-build.sh", linux)
        self.assertNotIn("ubuntu-22.04-arm", linux)
        self.assertIn("dbflux-${{ matrix.rpm_arch }}.AppImage", linux)


if __name__ == "__main__":
    unittest.main()
