#!/usr/bin/env python3
"""Checks on scripts/source_layout.py, run against throwaway repository trees."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "source_layout.py"
BASELINE = "scripts/source_layout_baseline.txt"


def lines(count: int) -> str:
    return "".join(f"fn f{index}() {{}}\n" for index in range(count))


def run_layout(files: dict[str, str], *checks: str):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        for relative, content in files.items():
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
        arguments = [sys.executable, str(SCRIPT), "--root", str(root)]
        for check in checks:
            arguments += ["--check", check]
        return subprocess.run(arguments, capture_output=True, text=True)


class SourceLayoutTest(unittest.TestCase):
    def assert_fails_with(self, result, *fragments: str) -> None:
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        for fragment in fragments:
            self.assertIn(fragment, result.stdout)

    def assert_passes(self, result) -> None:
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("source-layout: all checks passed", result.stdout)

    def test_clean_tree_passes(self):
        self.assert_passes(run_layout({"crates/x/src/lib.rs": lines(10)}))

    def test_sibling_test_file_fails(self):
        result = run_layout({"crates/x/src/foo_tests.rs": "", "crates/x/src/foo.rs": ""}, "sibling-tests")

        self.assert_fails_with(result, "sibling-tests: crates/x/src/foo_tests.rs", "tests.rs", "source-layout: 1 violation(s)")

    def test_integration_test_target_passes(self):
        self.assert_passes(run_layout({"crates/x/tests/foo_tests.rs": ""}, "sibling-tests"))

    def test_tests_module_file_passes(self):
        self.assert_passes(run_layout({"crates/x/src/foo/tests.rs": lines(1500)}))

    def test_file_over_limit_fails(self):
        result = run_layout({"crates/x/src/big.rs": lines(1001)}, "file-size")

        self.assert_fails_with(result, "file-size: crates/x/src/big.rs", "1001", "mod.rs")

    def test_file_at_limit_passes(self):
        self.assert_passes(run_layout({"crates/x/src/big.rs": lines(1000)}, "file-size"))

    def test_test_module_lines_do_not_count(self):
        body = lines(900) + "#[cfg(test)]\nmod tests {\n    fn s() { let _ = \"}\"; }\n" + lines(500) + "}\n"

        self.assert_passes(run_layout({"crates/x/src/big.rs": body}, "file-size"))

    def test_production_code_after_test_module_counts(self):
        body = "#[cfg(test)]\nmod tests {\n    fn a() {}\n}\n" + lines(1001)

        self.assert_fails_with(run_layout({"crates/x/src/big.rs": body}, "file-size"), "file-size: crates/x/src/big.rs")

    def test_test_files_are_skipped_by_file_size(self):
        files = {"crates/x/src/tests.rs": lines(1500), "crates/x/src/tests/a.rs": lines(1500)}

        self.assert_passes(run_layout(files, "file-size"))

    def test_baseline_suppresses_violation(self):
        files = {"crates/x/src/big.rs": lines(1001), BASELINE: "# c\nfile-size crates/x/src/big.rs\n"}

        self.assert_passes(run_layout(files))

    def test_stale_baseline_entry_fails(self):
        files = {"crates/x/src/ok.rs": lines(5), BASELINE: "file-size crates/x/src/ok.rs\n"}

        self.assert_fails_with(run_layout(files), "stale", "crates/x/src/ok.rs", "delete")

    def test_real_repository_passes(self):
        result = subprocess.run([sys.executable, str(SCRIPT)], capture_output=True, text=True)

        self.assert_passes(result)


if __name__ == "__main__":
    unittest.main()
