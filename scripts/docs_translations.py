#!/usr/bin/env python3
"""Fail when a translated documentation page drifts from its English page.

The website pairs an English page with its translation by path (the mapping in
`web/src/i18n/locale-registry.ts`, `contentEntryId`):

    docs/X.md                              -> docs/<locale>/X.md
    ARCHITECTURE.md (and the other root
    documents)                             -> docs/<locale>/ARCHITECTURE.md
    crates/dbflux_driver_<name>/README.md  -> docs/<locale>/drivers/<name>.md
    examples/custom_driver/README.md       -> docs/<locale>/custom_driver_example.md

Only pairs whose translation exists are checked; a missing translation is fine,
the site serves the English body for it.

Checks:
    structure    The translation has the same number of headings per level 1-6
                 (fenced code ignored), the same number of ```mermaid fences, and
                 the same multiset of relative link targets as the English page.
                 Targets resolve to repository paths: images from their own file
                 (`images/x.webp` in `docs/` equals `../images/x.webp` in
                 `docs/es/`), a page link either relative to the translation
                 (mapped back to the English page) or spelled as the English page
                 spells it, whichever names an existing file. External,
                 `mailto:` and `#anchor`-only links are ignored, anchors are
                 stripped. Known mismatches live in
                 `scripts/docs_translations_baseline.txt` (shrink-only); a baseline
                 line whose pair now matches, or whose file is gone, fails.
    same-change  Only with `--base REF`. Every English page changed in
                 `git diff --name-only REF...HEAD` has each existing translation
                 changed in the same range (a deleted English page counts as a
                 change). A change that touches only translations is fine.

Usage:
    scripts/docs_translations.py [--root DIR] [--base REF]
"""

import argparse
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

LOCALE_REGISTRY = "web/src/i18n/locale-registry.ts"
DEFAULT_LOCALE_DIRECTORIES = ("es", "ko", "zh_Hans")
BASELINE = "scripts/docs_translations_baseline.txt"

ROOT_DOCUMENTS = ("ARCHITECTURE.md", "CONTRIBUTING.md", "SECURITY.md", "TRADEMARK.md", "PRIVACY.md")
EXAMPLE_README = "examples/custom_driver/README.md"
EXAMPLE_PAGE = "custom_driver_example.md"

DRIVER_README = re.compile(r"^crates/dbflux_driver_([^/]+)/README\.md$")
FENCE_OPEN = re.compile(r"^\s*(`{3,}|~{3,})\s*(\S*)")
HEADING = re.compile(r"^ {0,3}(#{1,6})(?:\s|$)")
INLINE_CODE = re.compile(r"`+[^`\n]*`+")
INLINE_LINK = re.compile(r"!?\[[^\]]*\]\(\s*(<[^>]*>|[^)\s]*)[^)]*\)")
REFERENCE_LINK = re.compile(r"^\s{0,3}\[[^\]]+\]:\s*(<[^>]*>|\S+)", re.MULTILINE)
IMAGE_TARGET = re.compile(r"\.(?:webp|png|jpe?g|gif|svg)$", re.IGNORECASE)
HTML_LINK = re.compile(r"""\b(?:src|href|srcset)\s*=\s*["']([^"'\s]+)""")


def locale_directories(root: Path) -> tuple[str, ...]:
    registry = root / LOCALE_REGISTRY
    if registry.is_file():
        found = re.findall(r"docsDirectory:\s*'([^']+)'", registry.read_text(encoding="utf-8"))
        if found:
            return tuple(dict.fromkeys(found))
    return DEFAULT_LOCALE_DIRECTORIES


def translation_path(english: str, locale: str) -> str | None:
    """The translated path of an English page, or None when `english` is not a page."""
    if english in ROOT_DOCUMENTS:
        return f"docs/{locale}/{english}"
    if english == EXAMPLE_README:
        return f"docs/{locale}/{EXAMPLE_PAGE}"
    driver = DRIVER_README.match(english)
    if driver:
        return f"docs/{locale}/drivers/{driver[1]}.md"
    if re.fullmatch(r"docs/[^/]+\.md", english):
        return f"docs/{locale}/{english.removeprefix('docs/')}"
    return None


def english_path(path: str, locales: tuple[str, ...]) -> str:
    """Map a path inside `docs/<locale>/` back to the English page it translates."""
    for locale in locales:
        prefix = f"docs/{locale}/"
        if not path.startswith(prefix):
            continue
        rest = path.removeprefix(prefix)
        if rest in ROOT_DOCUMENTS:
            return rest
        if rest == EXAMPLE_PAGE:
            return EXAMPLE_README
        driver = re.fullmatch(r"drivers/([^/]+)\.md", rest)
        if driver:
            return f"crates/dbflux_driver_{driver[1]}/README.md"
        return f"docs/{rest}"
    return path


def english_pages(root: Path) -> list[str]:
    pages = [f"docs/{page.name}" for page in sorted((root / "docs").glob("*.md"))]
    pages += [name for name in ROOT_DOCUMENTS if (root / name).is_file()]
    pages += [
        readme.relative_to(root).as_posix()
        for readme in sorted((root / "crates").glob("dbflux_driver_*/README.md"))
    ]
    if (root / EXAMPLE_README).is_file():
        pages.append(EXAMPLE_README)
    return pages


def pairs(root: Path) -> list[tuple[str, str]]:
    locales = locale_directories(root)
    found = []
    for english in english_pages(root):
        for locale in locales:
            translated = translation_path(english, locale)
            if translated and (root / translated).is_file():
                found.append((english, translated))
    return found


def prose_lines(text: str):
    """Yield (line, fence_info): fence_info is None for prose, "" inside a code fence,
    and the info string (possibly empty) on the line that opens one."""
    fence = None
    for line in text.splitlines():
        opening = FENCE_OPEN.match(line)
        if fence is None:
            if opening:
                fence = (opening[1][0], len(opening[1]))
                yield line, opening[2] or "<fence>"
            else:
                yield line, None
        else:
            if opening and opening[1][0] == fence[0] and len(opening[1]) >= fence[1] and not opening[2]:
                fence = None
            yield line, ""


def resolve(directory: Path, target: str) -> str:
    parts: list[str] = []
    for part in (directory / target).parts:
        if part == "..":
            if parts:
                parts.pop()
        elif part != ".":
            parts.append(part)
    return "/".join(parts)


def normalize_link(root: Path, path: str, english_directory: Path, locales: tuple[str, ...], target: str) -> str:
    """Resolve a link target to the repository path an English reader would reach.

    Images resolve from the file's own directory, so `images/x.webp` in `docs/` and
    `../images/x.webp` in `docs/es/` are the same image. A page link in a
    translation is written either relative to the translation (`SETTINGS.md`,
    which lands on a translated sibling and is mapped back to its English page) or
    exactly as the English page writes it (`../crates/x/README.md`). The first
    reading that names an existing file wins; the English spelling is the fallback.
    """
    own = resolve(Path(path).parent, target)
    if IMAGE_TARGET.search(target):
        return own
    as_sibling = english_path(own, locales)
    as_english = resolve(english_directory, target)
    for candidate in (as_sibling, as_english):
        if (root / candidate).exists():
            return candidate
    return as_english


def measure(root: Path, path: str, english_directory: Path, locales: tuple[str, ...]) -> tuple[Counter, int, Counter]:
    """Count headings per level, mermaid fences and relative link targets of one page."""
    text = (root / path).read_text(encoding="utf-8")
    headings: Counter = Counter()
    mermaid = 0
    prose = []
    for line, info in prose_lines(text):
        if info is None:
            prose.append(line)
            if match := HEADING.match(line):
                headings[len(match[1])] += 1
        elif info == "mermaid":
            mermaid += 1

    body = INLINE_CODE.sub("", "\n".join(prose))
    targets = INLINE_LINK.findall(body) + REFERENCE_LINK.findall(body) + HTML_LINK.findall(body)
    links: Counter = Counter()
    for target in targets:
        target = target.strip("<>")
        if not target or target.startswith("#") or re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*:", target):
            continue
        target = target.split("#", 1)[0].split("?", 1)[0]
        if not target or target.startswith("/"):
            continue
        links[normalize_link(root, path, english_directory, locales, target)] += 1
    return headings, mermaid, links


def describe_difference(english: tuple, translated: tuple) -> list[str]:
    differences = []
    for level in range(1, 7):
        expected, actual = english[0][level], translated[0][level]
        if expected != actual:
            differences.append(f"level {level} headings: English {expected}, translation {actual}")
    if english[1] != translated[1]:
        differences.append(f"mermaid fences: English {english[1]}, translation {translated[1]}")
    missing = sorted((english[2] - translated[2]).elements())
    extra = sorted((translated[2] - english[2]).elements())
    if missing:
        differences.append(f"links missing from the translation: {', '.join(missing)}")
    if extra:
        differences.append(f"links only in the translation: {', '.join(extra)}")
    return differences


def read_baseline(root: Path) -> set[tuple[str, str]]:
    path = root / BASELINE
    if not path.is_file():
        return set()
    entries = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            check, _, target = line.partition(" ")
            entries.add((check, target.strip()))
    return entries


def check_structure(root: Path) -> list[str]:
    locales = locale_directories(root)
    baseline = read_baseline(root)
    violations = []
    drifting = set()
    for english, translated in pairs(root):
        english_directory = Path(english).parent
        differences = describe_difference(
            measure(root, english, english_directory, locales),
            measure(root, translated, english_directory, locales),
        )
        if not differences:
            continue
        drifting.add(translated)
        if ("structure", translated) in baseline:
            continue
        violations.append(
            f"{translated}: structure differs from {english} ({'; '.join(differences)}); "
            f"edit the translation so it keeps the English headings, mermaid fences and relative links"
        )
    for check, target in sorted(baseline):
        if check == "structure" and target not in drifting:
            reason = "the file is gone" if not (root / target).is_file() else "the pair now matches"
            violations.append(f"{BASELINE}: stale entry `{check} {target}` ({reason}); delete this line")
    return violations


def changed_files(root: Path, base: str) -> set[str]:
    try:
        result = subprocess.run(
            ["git", "diff", "--name-only", f"{base}...HEAD"],
            cwd=root,
            capture_output=True,
            text=True,
        )
    except OSError as error:
        raise SystemExit(f"docs-translations: cannot run git diff --name-only {base}...HEAD in {root}: {error}")
    if result.returncode != 0:
        raise SystemExit(
            f"docs-translations: git diff --name-only {base}...HEAD failed in {root} "
            f"(exit {result.returncode}): {result.stderr.strip()}"
        )
    return {line for line in result.stdout.splitlines() if line}


def check_same_change(root: Path, base: str) -> list[str]:
    changed = changed_files(root, base)
    locales = locale_directories(root)
    violations = []
    for english in sorted(changed):
        untouched = []
        for locale in locales:
            translated = translation_path(english, locale)
            if translated and (root / translated).is_file() and translated not in changed:
                untouched.append(translated)
        if untouched:
            violations.append(
                f"{english}: changed without its translation(s) {', '.join(untouched)}; "
                f"apply the same edit to each of them in this change (a page without a translation needs none)"
            )
    return violations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT, help="Check this tree instead of the repository")
    parser.add_argument("--base", help="Also require translations to change with their English page since this git ref")
    arguments = parser.parse_args(argv)

    root = arguments.root.resolve()
    violations = [f"structure: {line}" for line in check_structure(root)]
    if arguments.base:
        violations += [f"same-change: {line}" for line in check_same_change(root, arguments.base)]

    for violation in violations:
        print(violation)
    if violations:
        print(f"docs-translations: {len(violations)} violation(s)")
        return 1

    print("docs-translations: all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
