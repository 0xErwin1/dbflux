#!/usr/bin/env python3
"""Fail when Rust sources under `crates/*/src` break the layout rules in AGENTS.md.

Every check reads files only. Legacy violations are frozen in
`scripts/source_layout_baseline.txt`; the list can only shrink, because an entry
that no longer matches a violation fails as stale.

Checks:
    sibling-tests  A file named `*_tests.rs` under `crates/*/src` is a sibling test
                   file. Tests live in the module's `tests.rs` or `tests/` directory.
                   Integration targets under `crates/*/tests/` are not siblings.
    file-size      A non-test file with more than 1000 lines of production code
                   (lines outside `#[cfg(test)] mod name { ... }` blocks). Split it
                   into a module directory (`foo/mod.rs` plus submodules).

Usage:
    scripts/source_layout.py [--root DIR] [--check NAME ...]
"""

import argparse
import re
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

BASELINE = "scripts/source_layout_baseline.txt"
MAX_PRODUCTION_LINES = 1000

CFG_TEST = re.compile(r"^\s*#\[cfg\(test\)\]\s*$")
ATTRIBUTE = re.compile(r"^\s*#\[")
RAW_STRING = re.compile(r'b?r(#*)"')
CHAR_LITERAL = re.compile(r"'(?:\\[^']+|[^\\'])'")
INTERESTING = re.compile(r"//|/\*|\"|'|\b(?:b?r#*\")")
TEST_MODULE_HEADER = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{")


def relative(root: Path, path: Path) -> str:
    return path.relative_to(root).as_posix()


def source_files(root: Path) -> Iterator[Path]:
    for path in sorted((root / "crates").glob("*/src/**/*.rs")):
        if path.is_file():
            yield path


def is_test_file(root: Path, path: Path) -> bool:
    parts = path.relative_to(root).parts
    return "tests" in parts[:-1] or path.stem == "tests" or path.stem.endswith("_tests")


def blank_literals(text: str) -> str:
    """Replace comments, string and char literals with spaces, keeping newlines and length."""
    out = list(text)
    length = len(text)
    index = 0

    def blank(start: int, end: int) -> None:
        for position in range(start, min(end, length)):
            if out[position] != "\n":
                out[position] = " "

    while index < length:
        found = INTERESTING.search(text, index)
        if found is None:
            break
        index = found.start()
        char = text[index]
        if text.startswith("//", index):
            end = text.find("\n", index)
            end = length if end == -1 else end
            blank(index, end)
            index = end
        elif text.startswith("/*", index):
            depth, end = 1, index + 2
            while end < length and depth:
                if text.startswith("/*", end):
                    depth, end = depth + 1, end + 2
                elif text.startswith("*/", end):
                    depth, end = depth - 1, end + 2
                else:
                    end += 1
            blank(index, end)
            index = end
        elif char in "rb" and (raw := RAW_STRING.match(text, index)) and (
            index == 0 or not (text[index - 1].isalnum() or text[index - 1] == "_")
        ):
            closing = '"' + raw.group(1)
            end = text.find(closing, raw.end())
            end = length if end == -1 else end + len(closing)
            blank(index, end)
            index = end
        elif char == '"':
            end = index + 1
            while end < length and text[end] != '"':
                end += 2 if text[end] == "\\" else 1
            blank(index, end + 1)
            index = end + 1
        elif char == "'":
            literal = CHAR_LITERAL.match(text, index)
            if literal:
                blank(index, literal.end())
                index = literal.end()
            else:
                index += 1
        else:
            index += 1
    return "".join(out)


def test_module_lines(text: str) -> set[int]:
    """Zero-based line numbers inside `#[cfg(test)] mod name { ... }` blocks, attributes included."""
    if "#[cfg(test)]" not in text:
        return set()
    lines = text.split("\n")
    clean = blank_literals(text)
    clean_lines = clean.split("\n")
    line_starts = []
    offset = 0
    for line in clean_lines:
        line_starts.append(offset)
        offset += len(line) + 1

    inside: set[int] = set()
    index = 0
    while index < len(lines):
        if not CFG_TEST.match(clean_lines[index]):
            index += 1
            continue
        header = index + 1
        while header < len(lines) and ATTRIBUTE.match(clean_lines[header]):
            header += 1
        if header >= len(lines) or not TEST_MODULE_HEADER.match(clean_lines[header]):
            index += 1
            continue

        position = line_starts[header] + clean_lines[header].index("{")
        depth = 0
        while position < len(clean):
            if clean[position] == "{":
                depth += 1
            elif clean[position] == "}":
                depth -= 1
                if depth == 0:
                    break
            position += 1
        end = clean.count("\n", 0, position)
        inside.update(range(index, end + 1))
        index = end + 1
    return inside


def production_lines(path: Path) -> int:
    text = path.read_text(encoding="utf-8", errors="replace")
    total = len(text.split("\n")) - (1 if text.endswith("\n") else 0)
    return total - len(test_module_lines(text))


def check_sibling_tests(root: Path) -> list[str]:
    violations = []
    for path in source_files(root):
        parts = path.relative_to(root).parts
        if path.name.endswith("_tests.rs") and "tests" not in parts[:-1]:
            violations.append(
                f"{relative(root, path)}: sibling test file; tests belong in the module's "
                "`tests.rs` or `tests/` directory, so move the tests there"
            )
    return violations


def check_file_size(root: Path) -> list[str]:
    violations = []
    for path in source_files(root):
        if is_test_file(root, path):
            continue
        count = production_lines(path)
        if count > MAX_PRODUCTION_LINES:
            violations.append(
                f"{relative(root, path)}: {count} production lines (limit {MAX_PRODUCTION_LINES}); "
                "split it into a module directory (`foo/mod.rs` plus submodules) by responsibility"
            )
    return violations


CHECKS: dict[str, Callable[[Path], list[str]]] = {
    "sibling-tests": check_sibling_tests,
    "file-size": check_file_size,
}


def read_baseline(root: Path) -> set[tuple[str, str]]:
    path = root / BASELINE
    if not path.exists():
        return set()
    entries = set()
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            check, _, target = line.partition(" ")
            entries.add((check, target.strip()))
    return entries


def violation_path(violation: str) -> str:
    return violation.split(":", 1)[0]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT, help="Check this tree instead of the repository")
    parser.add_argument("--check", action="append", choices=sorted(CHECKS), help="Run only this check (repeatable)")
    arguments = parser.parse_args(argv)

    root = arguments.root.resolve()
    selected = arguments.check or list(CHECKS)
    baseline = read_baseline(root)
    reports = []
    matched: set[tuple[str, str]] = set()
    for name in selected:
        for violation in CHECKS[name](root):
            key = (name, violation_path(violation))
            if key in baseline:
                matched.add(key)
            else:
                reports.append(f"{name}: {violation}")
    for check, target in sorted(baseline - matched):
        if check in selected:
            reports.append(
                f"{check}: {BASELINE}: stale entry `{check} {target}` no longer matches a violation; "
                "delete the line so the baseline keeps shrinking"
            )

    for report in reports:
        print(report)
    if reports:
        print(f"source-layout: {len(reports)} violation(s)")
        return 1

    print("source-layout: all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
