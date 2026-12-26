#!/usr/bin/env python3
"""Run rustfmt, clippy, or the static source checks on the first-party crates of DBFlux.

First-party crates are the workspace packages whose manifest lives under
`<repo>/crates/`. The crates under `vendor/` are third-party code kept in the
workspace, so this script never lints or reformats them. CI and local
development both call this script, which keeps that selection in one place.

Usage:
    scripts/lint.py fmt [--check]
    scripts/lint.py clippy [extra cargo arguments...]
    scripts/lint.py mouse-down
    scripts/lint.py server-deps [--crate NAME]
    scripts/lint.py agent-deps [--crate NAME]
    scripts/lint.py storage-boundary [--root DIR]
    scripts/lint.py repo-contracts [--check NAME ...]
    scripts/lint.py source-layout [--check NAME ...]
    scripts/lint.py docs-translations [--base REF]

Arguments given to `clippy` are passed to cargo verbatim before `--`, for
example `--locked --features "sqlite,postgres"` or `--tests`.

`mouse-down` fails on every left-button `on_mouse_down` handler in non-test code
under `crates/` that is not listed in `scripts/mouse_down_allowlist.txt`.
Activations belong in `on_click`, which runs on release and is exposed to
assistive technology as a click action; `on_mouse_down` is reserved for press
semantics such as drag starts, resize grips and focus guards.

`server-deps` runs `scripts/server_deps.py`: the headless binary must run on a
machine with no window, so no GPUI, UI, display, font or dialog crate may reach
its dependency tree, and per S7 neither may an embedded engine (SQLite, DuckDB,
Parquet, CSV). `--crate NAME` inspects another package, which is how the check
itself is exercised against a tree that does contain them.

`agent-deps` runs `scripts/agent_deps.py`: `dbflux-agent` is the forced command an
agent's SSH key runs, so it must stay a byte forwarder over tokio. No `dbflux_*`
crate, no embedded engine and no GUI crate may reach its dependency tree (C3,
S6). `--crate NAME` inspects another package, which is how the check itself is
exercised against a tree that does contain them.

`storage-boundary` keeps every SQLite access to the internal `dbflux.db` inside
`crates/dbflux_storage`. Rule (a): `rusqlite` may not be a key in any section of
a `crates/*/Cargo.toml`, nor appear as a word in a `crates/*/**/*.rs` file,
outside `dbflux_storage`, unless the file (or a directory prefix ending in `/`)
is listed in `scripts/storage_boundary_allowlist.txt`; lines that start with
`//` (comments and doc comments) are skipped, so prose never counts. Rule (b):
inside `crates/dbflux_storage/src`, an item with plain `pub` visibility
(`pub fn` signature, `pub type`, `pub use`, `pub` struct field) may not name
`Connection`, `OwnedConnection` or `Transaction`; `#[cfg(test)]` modules are
skipped. Rule (b) has no allowlist and never looks at error types.
Rule (c): an SQL write of `snp_snippets` or `st_saved_queries` may only be in
their repositories, the change tracking and the migrations, because the
repositories ask the sync gate in the transaction of the write; comments, test
files and `#[cfg(test)]` modules are skipped.
`--root DIR` scans another tree, which is how the scanner is tested.

`repo-contracts` runs `scripts/repo_contracts.py`: manifest, CI and
documentation contracts from AGENTS.md (driver features in `default`,
`ui-automation` never default, driver-agnostic UI crates, registered live
suites, driver READMEs, screenshot pairs, site links, channel literals, Config
audit events). `source-layout` runs `scripts/source_layout.py`: no sibling
`*_tests.rs` files and no file over 1000 production lines, with legacy cases
frozen in a shrink-only baseline. `docs-translations` runs
`scripts/docs_translations.py`: translated pages keep the English structure,
and with `--base REF` an English page changed since REF must change its
existing translations too. Arguments after the subcommand go to the script.
"""

import argparse
import json
import re
import shlex
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MOUSE_DOWN_ALLOWLIST = ROOT / "scripts" / "mouse_down_allowlist.txt"
LEFT_MOUSE_DOWN = re.compile(r"\.on_mouse_down\(\s*(?:gpui::)?MouseButton::Left\b")
FUNCTION_HEADER = re.compile(r"^(\s*)(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:async\s+)?(?:unsafe\s+)?fn\s+(\w+)")
TEST_MODULE_HEADER = re.compile(r"^(\s*)(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{")
STORAGE_ALLOWLIST_NAME = "storage_boundary_allowlist.txt"
STORAGE_CRATE = "dbflux_storage"
RUSQLITE_WORD = re.compile(r"\brusqlite\b")
RUSQLITE_MANIFEST_KEY = re.compile(r"^\s*(?:\"rusqlite\"|'rusqlite'|rusqlite)\s*[=.]")
RUSQLITE_MANIFEST_TABLE = re.compile(r"^\s*\[[^\]]*\.\s*(?:\"rusqlite\"|'rusqlite'|rusqlite)\s*\]")
CONNECTION_TYPE = re.compile(r"\b(?:Connection|OwnedConnection|Transaction)\b")
PUBLIC_ITEM = re.compile(r"^\s*pub\s+(?!\()")
PUBLIC_FN = re.compile(r"^\s*pub\s+(?:(?:const|async|unsafe|extern(?:\s+\"[^\"]*\")?)\s+)*fn\b")
PUBLIC_TYPE_OR_USE = re.compile(r"^\s*pub\s+(?:type|use)\b")
PUBLIC_TUPLE_STRUCT = re.compile(r"^\s*pub\s+struct\s+\w+(?:<[^>]*>)?\s*\(")
PUBLIC_FIELD = re.compile(r"^\s*pub\s+\w+\s*:(?!:)")
PUBLIC_TRAIT = re.compile(r"^\s*pub\s+(?:unsafe\s+)?trait\b")
TRAIT_METHOD = re.compile(r"^\s*(?:(?:const|async|unsafe)\s+)*fn\b")
PUBLIC_ENUM = re.compile(r"^\s*pub\s+enum\b")
RUST_LITERAL = re.compile(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])\'')
BLOCK_COMMENT = re.compile(r"/\*.*?\*/")
RUST_STRING_OR_COMMENT = re.compile(
    r"""r(?P<hashes>\#*)".*?"(?P=hashes)|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\\n])'"""
    r"""|(?P<comment>//[^\n]*|/\*.*?\*/)""",
    re.DOTALL,
)
SQL_GAP = r"(?:\s|\\\r?\n)+"
SYNCED_TABLE_WRITE = re.compile(
    rf"\b(?:INSERT(?:{SQL_GAP}OR{SQL_GAP}\w+)?{SQL_GAP}INTO|REPLACE{SQL_GAP}INTO"
    rf"|UPDATE(?:{SQL_GAP}OR{SQL_GAP}\w+)?|DELETE{SQL_GAP}FROM)"
    rf"{SQL_GAP}(?:main\.)?(?:\\?[\"`\[])?(?:snp_snippets|st_saved_queries)\b",
    re.IGNORECASE,
)
SYNCED_TABLE_WRITERS = (
    "crates/dbflux_storage/src/repositories/state/saved_queries.rs",
    "crates/dbflux_storage/src/repositories/snp_snippets/mod.rs",
    "crates/dbflux_storage/src/change_tracking/",
    "crates/dbflux_storage/src/migrations/",
)
DELEGATED_CHECKS = {
    "repo-contracts": "repo_contracts.py",
    "source-layout": "source_layout.py",
    "docs-translations": "docs_translations.py",
}


def first_party_packages() -> list[str]:
    """Return the sorted names of workspace packages whose manifest is under `crates/`.

    Exits with an error when none are found, so a broken metadata query can
    never turn into a lint run that silently checks nothing.
    """
    metadata = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )

    crates_dir = (ROOT / "crates").resolve()
    packages = sorted(
        package["name"]
        for package in json.loads(metadata.stdout)["packages"]
        if Path(package["manifest_path"]).resolve().is_relative_to(crates_dir)
    )

    if not packages:
        sys.exit("No first-party crates found under crates/; refusing to lint nothing")

    return packages


def package_arguments(packages: list[str]) -> list[str]:
    """Expand package names into repeated `--package <name>` cargo arguments."""
    return [argument for name in packages for argument in ("--package", name)]


def run(command: list[str]) -> int:
    """Print the command to stderr, run it from the repository root, and return its exit code."""
    print(shlex.join(command), file=sys.stderr, flush=True)

    return subprocess.run(command, cwd=ROOT).returncode


def is_test_path(path: Path, root: Path = ROOT) -> bool:
    """Whether a source file only holds tests: a `tests/` directory or a `tests.rs` module."""
    relative = path.relative_to(root)

    return "tests" in relative.parts[:-1] or path.stem == "tests" or path.stem.endswith("_tests")


def test_module_lines(lines: list[str]) -> set[int]:
    """Return the zero-based line numbers that sit inside `#[cfg(test)] mod name { ... }` blocks.

    rustfmt closes a module with a `}` at the indentation of its `mod` line, so
    the block ends at the first such line after the header.
    """
    inside: set[int] = set()
    index = 0

    while index < len(lines):
        if lines[index].strip() != "#[cfg(test)]":
            index += 1
            continue

        header_index = index + 1
        while header_index < len(lines) and lines[header_index].strip().startswith("#["):
            header_index += 1

        header = TEST_MODULE_HEADER.match(lines[header_index]) if header_index < len(lines) else None
        if header is None:
            index += 1
            continue

        if lines[header_index].rstrip().endswith("}"):
            inside.update(range(index, header_index + 1))
            index = header_index + 1
            continue

        closing = header.group(1) + "}"
        end_index = header_index + 1
        while end_index < len(lines) and lines[end_index].rstrip() != closing:
            end_index += 1

        inside.update(range(index, end_index + 1))
        index = end_index + 1

    return inside


def enclosing_function(lines: list[str], line_index: int) -> str:
    """Name the innermost `fn` whose header is less indented than the handler line."""
    site_indent = len(lines[line_index]) - len(lines[line_index].lstrip())

    for index in range(line_index, -1, -1):
        header = FUNCTION_HEADER.match(lines[index])
        if header and len(header.group(1)) < site_indent:
            return header.group(2)

    return "<module>"


def left_mouse_down_sites() -> list[tuple[str, str, int]]:
    """Find every non-test left-button `on_mouse_down` in `crates/` as (path, function, line)."""
    sites = []

    for path in sorted((ROOT / "crates").rglob("*.rs")):
        if is_test_path(path):
            continue

        text = path.read_text(encoding="utf-8")
        if "on_mouse_down" not in text:
            continue

        lines = text.split("\n")
        excluded = test_module_lines(lines)
        relative = path.relative_to(ROOT).as_posix()

        for match in LEFT_MOUSE_DOWN.finditer(text):
            line_index = text.count("\n", 0, match.start())
            if line_index in excluded:
                continue

            sites.append((relative, enclosing_function(lines, line_index), line_index + 1))

    return sites


def read_mouse_down_allowlist() -> dict[tuple[str, str], int] | None:
    """Parse `path:function: reason` entries into a count per (path, function).

    One entry covers one handler, so a function with three press handlers is
    listed three times. Returns None after printing the offending lines when
    an entry is malformed.
    """
    allowed: dict[tuple[str, str], int] = {}
    malformed = []

    if not MOUSE_DOWN_ALLOWLIST.exists():
        return allowed

    for number, raw in enumerate(MOUSE_DOWN_ALLOWLIST.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue

        parts = [part.strip() for part in line.split(":", 2)]
        if len(parts) != 3 or not all(parts):
            malformed.append(f"{MOUSE_DOWN_ALLOWLIST.name}:{number}: expected `path:function: reason`")
            continue

        key = (parts[0], parts[1])
        allowed[key] = allowed.get(key, 0) + 1

    if malformed:
        print("\n".join(malformed), file=sys.stderr)
        return None

    return allowed


def check_mouse_down() -> int:
    """Fail on left-button `on_mouse_down` handlers missing from the allowlist, and on stale entries."""
    allowed = read_mouse_down_allowlist()
    if allowed is None:
        return 1

    sites = left_mouse_down_sites()
    found: dict[tuple[str, str], list[int]] = {}
    for path, function, line in sites:
        found.setdefault((path, function), []).append(line)

    errors = []
    for key, lines in sorted(found.items()):
        missing = len(lines) - allowed.get(key, 0)
        if missing > 0:
            locations = ", ".join(str(line) for line in lines)
            errors.append(
                f"{key[0]}:{key[1]}: {missing} unlisted left-button on_mouse_down "
                f"(lines {locations}); use on_click for activations, or allowlist a press handler"
            )

    for key, count in sorted(allowed.items()):
        stale = count - len(found.get(key, []))
        if stale > 0:
            errors.append(f"{key[0]}:{key[1]}: {stale} stale allowlist entr{'y' if stale == 1 else 'ies'}")

    if errors:
        print("\n".join(errors), file=sys.stderr)
        print(f"mouse-down: {len(errors)} problem(s), {len(sites)} handler(s) found", file=sys.stderr)
        return 1

    print(f"mouse-down: {len(sites)} allowlisted press handler(s), no unlisted activations")
    return 0


STORAGE_RULE_A_FIX = (
    "SQLite access to the internal database belongs in dbflux_storage. Call a StorageRuntime "
    "accessor or a repository method (production code) or a dbflux_storage::test_support helper "
    "(tests), and add one there if none fits. The allowlist is only for code that reads a user's "
    "own SQLite file, never dbflux.db"
)
STORAGE_RULE_B_FIX = (
    "dbflux_storage must not hand out connections. Make the item pub(crate) and expose a "
    "repository or StorageRuntime method that performs the operation"
)


STORAGE_RULE_C_FIX = (
    "a write of a synced table asks the sync gate, in its own transaction, only inside its "
    "repository; anywhere else it changes an item the sync engine may say is read-only. Call "
    "SnippetRepo or SavedQueriesRepository (tests: dbflux_storage::test_support), and add a "
    "method there if none fits. A message that only names the write is reworded"
)


def without_comments(code: str) -> str:
    """Blank the comments of Rust code. Strings, which may hold `//` or `/*`, and newlines stay."""
    return RUST_STRING_OR_COMMENT.sub(
        lambda match: "\n" * match[0].count("\n") if match["comment"] else match[0], code
    )


def is_test_module_file(path: Path) -> bool:
    """Whether a `mod.rs` or `lib.rs` next to `path` declares it as a `#[cfg(test)]` module."""
    declaration = re.compile(rf"#\[cfg\(test\)\]\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+{path.stem};")

    return any(
        parent.exists() and declaration.search(parent.read_text(encoding="utf-8"))
        for parent in (path.parent / "mod.rs", path.parent / "lib.rs")
    )


def synced_table_write_hits(root: Path) -> list[tuple[str, int]]:
    """Find non-test SQL writes of a synced table outside their writers, as (path, line)."""
    hits = []

    for path in sorted((root / "crates").rglob("*.rs")):
        relative = path.relative_to(root).as_posix()
        if is_test_path(path, root) or relative.startswith(SYNCED_TABLE_WRITERS):
            continue

        lines = path.read_text(encoding="utf-8").split("\n")
        excluded = test_module_lines(lines)
        code = without_comments("\n".join(lines))

        matches = list(SYNCED_TABLE_WRITE.finditer(code))
        if matches and is_test_module_file(path):
            continue

        for match in matches:
            line_index = code.count("\n", 0, match.start())
            if line_index not in excluded:
                hits.append((relative, line_index + 1))

    return hits


def storage_rust_files(root: Path, inside_storage: bool) -> list[Path]:
    """List the `.rs` files under `crates/`, either only the storage crate or everything else."""
    storage = root / "crates" / STORAGE_CRATE
    files = []

    for path in sorted((root / "crates").rglob("*.rs")):
        if path.is_relative_to(storage) == inside_storage:
            files.append(path)

    return files


def manifest_hits(path: Path) -> list[int]:
    """One-based lines of a manifest that declare `rusqlite` as a dependency key or table."""
    hits = []

    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if line.lstrip().startswith("#"):
            continue

        if RUSQLITE_MANIFEST_KEY.match(line) or RUSQLITE_MANIFEST_TABLE.match(line):
            hits.append(number)

    return hits


def rusqlite_hits(root: Path) -> dict[str, list[int]]:
    """Map each manifest or source file outside `dbflux_storage` to its `rusqlite` hit lines."""
    found: dict[str, list[int]] = {}
    storage = root / "crates" / STORAGE_CRATE

    for manifest in sorted((root / "crates").glob("*/Cargo.toml")):
        if manifest.parent == storage:
            continue

        lines = manifest_hits(manifest)
        if lines:
            found[manifest.relative_to(root).as_posix()] = lines

    for path in storage_rust_files(root, inside_storage=False):
        lines = [
            number
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
            if not line.lstrip().startswith("//") and RUSQLITE_WORD.search(line)
        ]
        if lines:
            found[path.relative_to(root).as_posix()] = lines

    return found


def collect_signature(lines: list[str], start: int, stops: str, track_depth: bool) -> str:
    """Join source lines from `start` until a stop character, skipping comments.

    With `track_depth` the stop only counts outside `<>`, `()` and `[]`, so a
    field such as `pub map: HashMap<String, Connection>,` ends at its own comma
    and the semicolon of an array type such as `[u8; 32]` does not end a
    signature.
    """
    text = []
    depth = 0

    for line in lines[start:]:
        code = line.split("//", 1)[0].replace("->", " ")

        for index, character in enumerate(code):
            if character in "<([":
                depth += 1
            elif character in ">)]":
                depth -= 1
            elif character in stops and (not track_depth or depth <= 0):
                text.append(code[:index])
                return " ".join(text)

        text.append(code)

    return " ".join(text)


def structural_code(line: str) -> str:
    """The line without string and character literals and comments.

    Braces inside a literal or a comment do not open or close a block. A
    lifetime such as `'a` is not a character literal and stays as it is.
    """
    code = RUST_LITERAL.sub("", line)
    code = BLOCK_COMMENT.sub("", code)
    return code.split("//", 1)[0]


def item_body(lines: list[str], start: int) -> str:
    """The text of the braced body of the item declared at `start`, on one line."""
    text = []
    depth = 0
    opened = False

    for line in lines[start:]:
        code = structural_code(line)

        if opened:
            text.append(code)
        elif "{" in code:
            text.append(code.split("{", 1)[1])

        depth += code.count("{") - code.count("}")
        opened = opened or "{" in code

        if opened and depth <= 0:
            break

    return " ".join(text)


def enum_names_connection(lines: list[str], start: int) -> bool:
    """Whether a variant of the enum at `start` carries a connection type.

    Only payloads count, the text inside the `()` or `{}` of a variant at any
    nesting, so `Open(fn() -> Connection)` matches and a variant that is
    merely called `Connection` does not.
    """
    payload = []
    depth = 0

    for character in item_body(lines, start).replace("->", "  "):
        if character in "({":
            depth += 1
        elif character in ")}":
            depth -= 1

        payload.append(character if depth > 0 else " ")

    return bool(CONNECTION_TYPE.search("".join(payload)))


def trait_method_hits(lines: list[str], start: int) -> list[int]:
    """Indexes of the methods of the trait declared at `start` that name a connection type.

    A method of a public trait is public without carrying `pub`, so an
    implementation outside the crate could be handed a connection through it.
    """
    hits = []
    depth = 0
    opened = False

    for index in range(start, len(lines)):
        code = structural_code(lines[index])

        if opened and depth == 1 and TRAIT_METHOD.match(code):
            signature = collect_signature(lines, index, "{;", track_depth=True)
            if CONNECTION_TYPE.search(signature):
                hits.append(index)

        depth += code.count("{") - code.count("}")
        opened = opened or "{" in code

        if opened and depth <= 0:
            break

    return hits


def public_connection_hits(root: Path) -> list[tuple[str, int, str]]:
    """Find plain-`pub` storage items whose signature names a SQLite connection type.

    Returns (path, one-based line, first line of the item). `pub(crate)`,
    `pub(super)` and `pub(in ...)` items never match, and `#[cfg(test)]`
    modules and test files are skipped.
    """
    hits = []
    storage_source = root / "crates" / STORAGE_CRATE / "src"

    for path in sorted(storage_source.rglob("*.rs")):
        if is_test_path(path, root):
            continue

        lines = path.read_text(encoding="utf-8").split("\n")
        excluded = test_module_lines(lines)
        relative = path.relative_to(root).as_posix()

        for index, line in enumerate(lines):
            if index in excluded or line.lstrip().startswith("//") or not PUBLIC_ITEM.match(line):
                continue

            if PUBLIC_TRAIT.match(line):
                hits.extend(
                    (relative, method + 1, f"{line.strip()} ... {lines[method].strip()}")
                    for method in trait_method_hits(lines, index)
                )
                continue

            if PUBLIC_ENUM.match(line):
                if enum_names_connection(lines, index):
                    hits.append((relative, index + 1, line.strip()))
                continue

            if PUBLIC_FN.match(line):
                signature = collect_signature(lines, index, "{;", track_depth=True)
            elif PUBLIC_TYPE_OR_USE.match(line) or PUBLIC_TUPLE_STRUCT.match(line):
                signature = collect_signature(lines, index, ";", track_depth=True)
            elif PUBLIC_FIELD.match(line):
                signature = collect_signature(lines, index, ",;{}", track_depth=True)
            else:
                continue

            if CONNECTION_TYPE.search(signature):
                hits.append((relative, index + 1, line.strip()))

    return hits


def read_storage_allowlist(root: Path) -> dict[str, str] | None:
    """Parse `path: reason` entries; a path ending in `/` covers a directory prefix.

    Returns None after printing the offending lines when an entry is malformed.
    """
    allowlist = root / "scripts" / STORAGE_ALLOWLIST_NAME
    allowed: dict[str, str] = {}
    malformed = []

    if not allowlist.exists():
        return allowed

    for number, raw in enumerate(allowlist.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue

        parts = [part.strip() for part in line.split(":", 1)]
        if len(parts) != 2 or not all(parts):
            malformed.append(f"{allowlist.name}:{number}: expected `path: reason`")
            continue

        allowed[parts[0]] = parts[1]

    if malformed:
        print("\n".join(malformed), file=sys.stderr)
        return None

    return allowed


def crate_of(path: str) -> str:
    """The crate directory name of a repository-relative `crates/<name>/...` path."""
    return path.split("/")[1]


def check_storage_boundary(root: Path = ROOT) -> int:
    """Fail on the three rules of the module documentation and on stale allowlist entries."""
    allowed = read_storage_allowlist(root)
    if allowed is None:
        return 1

    hits = rusqlite_hits(root)
    errors = []
    unlisted: dict[str, list[int]] = {}
    covered_entries: set[str] = set()

    for path, lines in sorted(hits.items()):
        entries = [entry for entry in allowed if path == entry or (entry.endswith("/") and path.startswith(entry))]
        covered_entries.update(entries)
        if not entries:
            unlisted[path] = lines

    for path, lines in unlisted.items():
        locations = ", ".join(str(line) for line in lines)
        errors.append(f"rule (a) {path}: rusqlite outside dbflux_storage (lines {locations})")

    public_hits = public_connection_hits(root)
    for path, line, item in public_hits:
        errors.append(f"rule (b) {path}:{line}: public item names a SQLite connection type: {item}")

    write_hits = synced_table_write_hits(root)
    for path, line in write_hits:
        errors.append(f"rule (c) {path}:{line}: writes a synced table outside its repository")

    stale = sorted(entry for entry in allowed if entry not in covered_entries)
    for entry in stale:
        errors.append(f"allowlist {entry}: stale entry, no rusqlite hit in that file or directory")

    if errors:
        print("\n".join(errors), file=sys.stderr)

        by_crate: dict[str, list[int]] = {}
        for path in unlisted:
            by_crate.setdefault(crate_of(path), [0, 0])[0] += 1
        for path, _, _ in public_hits:
            by_crate.setdefault(crate_of(path), [0, 0])[1] += 1
        for name, (rule_a, rule_b) in sorted(by_crate.items()):
            print(f"  {name}: rule (a) {rule_a} file(s), rule (b) {rule_b} item(s)", file=sys.stderr)

        if unlisted:
            print(f"rule (a) fix: {STORAGE_RULE_A_FIX}.", file=sys.stderr)
        if public_hits:
            print(f"rule (b) fix: {STORAGE_RULE_B_FIX}.", file=sys.stderr)
        if write_hits:
            print(f"rule (c) fix: {STORAGE_RULE_C_FIX}.", file=sys.stderr)

        print(
            f"storage-boundary: {len(errors)} problem(s): {len(unlisted)} file(s) with rusqlite outside "
            f"dbflux_storage, {len(public_hits)} public connection item(s), {len(write_hits)} synced table "
            f"write(s), {len(stale)} stale allowlist entr"
            f"{'y' if len(stale) == 1 else 'ies'}",
            file=sys.stderr,
        )
        return 1

    print(
        f"storage-boundary: {len(hits)} allowlisted user-database file(s), "
        "no rusqlite outside dbflux_storage, no public connection types and "
        "no synced table written outside its repository"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run rustfmt, clippy, or static checks on first-party crates only (never vendor/)."
    )
    subcommands = parser.add_subparsers(dest="command", required=True)

    fmt_parser = subcommands.add_parser("fmt", help="Format first-party crates with rustfmt")
    fmt_parser.add_argument(
        "--check", action="store_true", help="Report formatting differences without writing"
    )

    subcommands.add_parser(
        "clippy", help="Lint first-party crates with clippy; extra arguments go to cargo"
    )

    subcommands.add_parser(
        "mouse-down",
        help="Fail on left-button on_mouse_down handlers missing from scripts/mouse_down_allowlist.txt",
    )

    subcommands.add_parser(
        "server-deps",
        help="Fail when dbflux_server links the desktop stack or an embedded engine (scripts/server_deps.py)",
    )

    subcommands.add_parser(
        "agent-deps",
        help="Fail when dbflux_agent links a DBFlux, embedded-engine or GUI crate (scripts/agent_deps.py)",
    )

    for name, script in DELEGATED_CHECKS.items():
        subcommands.add_parser(name, help=f"Run scripts/{script}; extra arguments go to it")

    storage_parser = subcommands.add_parser(
        "storage-boundary",
        help="Fail on rusqlite or synced-table writes outside their owners and on public connection types",
    )
    storage_parser.add_argument(
        "--root", type=Path, default=ROOT, help="Scan this tree instead of the repository (scanner tests)"
    )

    arguments, extra = parser.parse_known_args()

    if arguments.command in ("fmt", "mouse-down", "storage-boundary") and extra:
        parser.error(f"unrecognized arguments: {' '.join(extra)}")

    if arguments.command == "mouse-down":
        return check_mouse_down()

    if arguments.command == "storage-boundary":
        return check_storage_boundary(arguments.root.resolve())

    if arguments.command in DELEGATED_CHECKS:
        script = ROOT / "scripts" / DELEGATED_CHECKS[arguments.command]
        return run([sys.executable, str(script), *extra])

    if arguments.command == "server-deps":
        return run([sys.executable, str(ROOT / "scripts" / "server_deps.py"), *extra])

    if arguments.command == "agent-deps":
        return run([sys.executable, str(ROOT / "scripts" / "agent_deps.py"), *extra])

    packages = package_arguments(first_party_packages())

    if arguments.command == "fmt":
        command = ["cargo", "fmt", *packages]
        if arguments.check:
            command += ["--", "--check"]

        return run(command)

    return run([
        "cargo",
        "clippy",
        "--no-deps",
        # Lint test, bench and example targets too, not only lib/bin defaults.
        "--all-targets",
        *packages,
        *extra,
        "--",
        "-D",
        "warnings",
    ])


if __name__ == "__main__":
    sys.exit(main())
