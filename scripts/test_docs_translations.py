#!/usr/bin/env python3
"""Checks on scripts/docs_translations.py, run against throwaway trees.

Each test writes a small documentation tree, runs the script through its
command line with `--root`, and asserts on the exit code and printed message.
The same-change tests build a real git repository so `--base` has history.
"""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "docs_translations.py"

ENGLISH = """# Usage

## Open a table

See [settings](SETTINGS.md#fonts) and ![shot](images/usage/main-light.webp).

```mermaid
graph TD
  A --> B
```
"""

TRANSLATED = """# Uso

## Abrir una tabla

Vea [ajustes](SETTINGS.md#fuentes) y ![captura](../images/usage/main-light.webp).

```mermaid
graph TD
  A --> B
```
"""


def write_tree(root: Path, files: dict[str, str]) -> None:
    for relative, content in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")


def run_script(root: Path, *extra: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(root), *extra],
        capture_output=True,
        text=True,
    )


def git(root: Path, *arguments: str) -> None:
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *arguments],
        cwd=root,
        check=True,
        capture_output=True,
    )


BASE_TREE = {
    "docs/USAGE.md": ENGLISH,
    "docs/SETTINGS.md": "# Settings\n",
    "docs/es/USAGE.md": TRANSLATED,
    "docs/es/SETTINGS.md": "# Ajustes\n",
}


class StructureTests(unittest.TestCase):
    def check(self, files: dict[str, str], *extra: str) -> subprocess.CompletedProcess:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_tree(root, {**BASE_TREE, **files})
            return run_script(root, *extra)

    def test_matching_pair_passes(self):
        result = self.check({})
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("docs-translations: all checks passed", result.stdout)

    def test_missing_heading_fails(self):
        result = self.check({"docs/es/USAGE.md": TRANSLATED.replace("## Abrir una tabla\n", "")})
        self.assertEqual(result.returncode, 1)
        self.assertIn("structure: docs/es/USAGE.md:", result.stdout)
        self.assertIn("level 2", result.stdout)
        self.assertIn("docs-translations: 1 violation(s)", result.stdout)

    def test_extra_mermaid_fence_fails(self):
        extra = TRANSLATED + "\n```mermaid\ngraph TD\n```\n"
        result = self.check({"docs/es/USAGE.md": extra})
        self.assertEqual(result.returncode, 1)
        self.assertIn("mermaid", result.stdout)

    def test_differing_link_fails(self):
        result = self.check({"docs/es/USAGE.md": TRANSLATED.replace("SETTINGS.md#fuentes", "OTHER.md")})
        self.assertEqual(result.returncode, 1)
        self.assertIn("link", result.stdout)

    def test_images_resolve_relative_to_their_own_file(self):
        result = self.check({})
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_external_and_anchor_links_are_ignored(self):
        translated = TRANSLATED + "\n[web](https://example.com) [top](#uso) [mail](mailto:a@b.c)\n"
        result = self.check({"docs/es/USAGE.md": translated})
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_fenced_hash_lines_are_not_headings(self):
        english = ENGLISH + "\n```bash\n# a comment\n```\n"
        translated = TRANSLATED + "\n```bash\n# un comentario\n# otro\n```\n"
        result = self.check({"docs/USAGE.md": english, "docs/es/USAGE.md": translated})
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_driver_readme_pairs_with_drivers_page(self):
        files = {
            "crates/dbflux_driver_sqlite/README.md": "# SQLite\n\n## Features\n",
            "docs/ko/drivers/sqlite.md": "# SQLite\n",
        }
        result = self.check(files)
        self.assertEqual(result.returncode, 1)
        self.assertIn("structure: docs/ko/drivers/sqlite.md:", result.stdout)

    def test_root_document_pairs_with_translation(self):
        files = {"ARCHITECTURE.md": "# A\n\n## B\n", "docs/zh_Hans/ARCHITECTURE.md": "# A\n"}
        result = self.check(files)
        self.assertEqual(result.returncode, 1)
        self.assertIn("docs/zh_Hans/ARCHITECTURE.md", result.stdout)

    def test_links_are_written_as_the_english_page_writes_them(self):
        files = {
            "ARCHITECTURE.md": "# A\n\n[usage](docs/USAGE.md)\n",
            "docs/es/ARCHITECTURE.md": "# A\n\n[uso](docs/USAGE.md)\n",
        }
        result = self.check(files)
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_translation_without_english_page_is_ignored(self):
        result = self.check({"docs/es/EXTRA.md": "# Solo\n"})
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_baseline_suppresses_violation(self):
        files = {
            "docs/es/USAGE.md": TRANSLATED.replace("## Abrir una tabla\n", ""),
            "scripts/docs_translations_baseline.txt": "# shrink-only\nstructure docs/es/USAGE.md\n",
        }
        result = self.check(files)
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_stale_baseline_entry_fails(self):
        files = {"scripts/docs_translations_baseline.txt": "structure docs/es/USAGE.md\n"}
        result = self.check(files)
        self.assertEqual(result.returncode, 1)
        self.assertIn("delete this line", result.stdout)

    def test_baseline_entry_for_missing_file_fails(self):
        files = {"scripts/docs_translations_baseline.txt": "structure docs/es/GONE.md\n"}
        result = self.check(files)
        self.assertEqual(result.returncode, 1)
        self.assertIn("delete this line", result.stdout)


class SameChangeTests(unittest.TestCase):
    def run_change(self, edits: dict[str, str], deletes: tuple[str, ...] = (), base: str = "HEAD~1"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_tree(root, BASE_TREE)
            git(root, "init", "-q")
            git(root, "add", "-A")
            git(root, "commit", "-q", "-m", "base")
            write_tree(root, edits)
            for relative in deletes:
                (root / relative).unlink()
            git(root, "add", "-A")
            git(root, "commit", "-q", "-m", "change")
            return run_script(root, "--base", base)

    def test_english_and_counterpart_edited_passes(self):
        result = self.run_change({"docs/SETTINGS.md": "# Settings\n\nmore\n", "docs/es/SETTINGS.md": "# Ajustes\n\nmas\n"})
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_english_edited_alone_fails_naming_counterpart(self):
        result = self.run_change({"docs/SETTINGS.md": "# Settings\n\nmore\n"})
        self.assertEqual(result.returncode, 1)
        self.assertIn("same-change: docs/SETTINGS.md:", result.stdout)
        self.assertIn("docs/es/SETTINGS.md", result.stdout)

    def test_translation_only_edit_passes(self):
        result = self.run_change({"docs/es/SETTINGS.md": "# Ajustes\n\nmas\n"})
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_page_without_counterparts_passes(self):
        result = self.run_change({"docs/NEW.md": "# New\n"})
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_deleted_english_page_requires_counterpart_change(self):
        result = self.run_change({}, deletes=("docs/SETTINGS.md",))
        self.assertEqual(result.returncode, 1)
        self.assertIn("docs/es/SETTINGS.md", result.stdout)

    def test_bad_base_fails_loudly(self):
        result = self.run_change({"docs/es/SETTINGS.md": "# Ajustes\n\nmas\n"}, base="no-such-ref")
        self.assertEqual(result.returncode, 1)
        self.assertIn("git diff", result.stdout + result.stderr)


class RepositoryTests(unittest.TestCase):
    def test_real_repository_passes(self):
        result = subprocess.run([sys.executable, str(SCRIPT)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("docs-translations: all checks passed", result.stdout)


if __name__ == "__main__":
    unittest.main()
