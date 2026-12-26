#!/usr/bin/env python3
"""Checks on the synced-table rule of `scripts/lint.py storage-boundary`, run
against throwaway repository trees through its command line with `--root`.
"""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

LINT = Path(__file__).resolve().parent / "lint.py"
STORAGE = "crates/dbflux_storage/src"


def scan(files: dict[str, str]) -> subprocess.CompletedProcess:
    with tempfile.TemporaryDirectory() as root:
        for name, text in files.items():
            path = Path(root) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")

        return subprocess.run(
            [sys.executable, str(LINT), "storage-boundary", "--root", root],
            capture_output=True,
            text=True,
        )


def function(sql: str) -> str:
    return f"fn write(conn: &Db) {{\n    conn.execute({sql});\n}}\n"


class SyncedTableWrites(unittest.TestCase):
    def test_a_write_outside_the_repositories_fails_and_says_why(self):
        statements = [
            '"INSERT INTO snp_snippets (id) VALUES (1)"',
            '"insert or replace into st_saved_queries (id) VALUES (1)"',
            '"REPLACE INTO snp_snippets (id) VALUES (1)"',
            '"UPDATE st_saved_queries SET name = 1"',
            '"UPDATE OR IGNORE main.snp_snippets SET name = 1"',
            '"DELETE FROM \\"st_saved_queries\\""',
            'r#"\n        DELETE\n        FROM snp_snippets\n    "#',
            '"UPDATE \\\n         st_saved_queries SET name = 1"',
        ]

        for sql in statements:
            for path in ("crates/dbflux_app/src/other.rs", f"{STORAGE}/repositories/other.rs"):
                with self.subTest(sql=sql, path=path):
                    result = scan({path: function(sql)})

                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertIn(f"rule (c) {path}:", result.stderr)
                    self.assertIn("sync gate", result.stderr)

    def test_a_write_after_a_comment_mark_in_a_string_or_an_empty_test_module_fails(self):
        write = function('"DELETE FROM snp_snippets"')
        sources = [
            f'const URL: &str = "https://dbflux.dev /*";\n{write}',
            f"const RAW: &str = r#\"/* \" //\"#;\n{write}",
            f"const QUOTE: char = '\"';\n{write}",
            f"#[cfg(test)]\nmod tests {{}}\n{write}",
        ]

        for source in sources:
            with self.subTest(source=source):
                result = scan({"crates/dbflux_app/src/other.rs": source})

                self.assertEqual(result.returncode, 1, result.stderr)

    def test_the_writers_of_the_synced_tables_may_write_them(self):
        write = function('"DELETE FROM snp_snippets; DELETE FROM st_saved_queries"')
        result = scan({
            f"{STORAGE}/repositories/state/saved_queries.rs": write,
            f"{STORAGE}/repositories/snp_snippets/mod.rs": write,
            f"{STORAGE}/change_tracking/apply.rs": write,
            f"{STORAGE}/migrations/mod_099.rs": write,
        })

        self.assertEqual(result.returncode, 0, result.stderr)

    def test_reads_comments_tests_and_other_tables_pass(self):
        result = scan({
            "crates/dbflux_app/src/read.rs": function('"SELECT * FROM snp_snippets"'),
            "crates/dbflux_app/src/comment.rs": (
                "// DELETE FROM snp_snippets is refused.\n"
                "/* DELETE FROM snp_snippets\n   too */\n"
                "fn f() {} // UPDATE snp_snippets is refused\n"
            ),
            "crates/dbflux_app/src/folders.rs": function('"DELETE FROM st_saved_query_folders"'),
            "crates/dbflux_app/src/tests/fixture.rs": function('"DELETE FROM snp_snippets"'),
            "crates/dbflux_app/src/inline.rs": (
                "#[cfg(test)]\nmod tests {\n    fn f(c: &Db) {\n"
                '        c.execute("DELETE FROM snp_snippets");\n    }\n}\n'
            ),
            "crates/dbflux_app/src/code/mod.rs": "#[cfg(test)]\nmod keystrokes;\n",
            "crates/dbflux_app/src/code/keystrokes.rs": function('"DELETE FROM snp_snippets"'),
        })

        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
