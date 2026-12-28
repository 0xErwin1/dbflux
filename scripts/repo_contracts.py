#!/usr/bin/env python3
"""Fail when the repository breaks one of the manifest, CI or documentation contracts in AGENTS.md.

Every check reads files only; none builds or runs cargo, so the whole script runs
in well under a second. Each failure line names the check, the file and the fix.

Checks:
    driver-features        Every `dbflux_app` feature that enables a `dbflux_driver_*`
                           crate has a same-named feature in `crates/dbflux/Cargo.toml`
                           that relays `dbflux_app/<feature>` and sits in its `default`.
                           Release builds ship default features, so a driver left out
                           of `default` silently ships disabled.
    ui-automation-default  No `default` feature list of a crate reaches `ui-automation`,
                           directly or through another feature of the same manifest.
    ui-driver-deps         The UI crates (`dbflux_ui*`, `dbflux_components`) have no
                           normal dependency on a driver crate and no per-driver feature.
                           Dev-dependencies are test fixtures and stay allowed.
    live-integration       Every `crates/dbflux_driver_*/tests/live_integration.rs` suite
                           is run by `.github/workflows/tests.yml`.
    workflow-actions       Every workflow action is pinned to a full commit SHA; a tag can
                           be moved to other code by whoever controls the action.
    driver-readmes         Every driver crate has a `README.md` with `## Features` and
                           `## Limitations` sections.
    docs-images            Every file under `docs/images/` is a `.webp` named
                           `*-light.webp` or `*-dark.webp`, with its other-theme twin.
    docs-repo-links        Documentation never links to a GitHub blob/tree URL of a page
                           the website renders; link the page with a relative link.
    channel-literals       Channel identifiers (`dbflux-nightly`, `DBFlux Nightly`) only
                           appear as string literals in the release-channel and branding
                           code; everything else asks `ReleaseChannel`.
    config-audit-events    A Config audit event is built with `EventRecord::config(...)`,
                           never `EventRecord::new(.., EventCategory::Config, ..)`, so
                           summary, object_type and object_id cannot be omitted;
                           `validate_event` rejects a Config event without them.

Usage:
    scripts/repo_contracts.py [--root DIR] [--check NAME ...]
"""

import argparse
import re
import sys
import tomllib
from collections.abc import Callable, Iterator
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

APP_MANIFEST = "crates/dbflux_app/Cargo.toml"
BINARY_MANIFEST = "crates/dbflux/Cargo.toml"
TESTS_WORKFLOW = ".github/workflows/tests.yml"
WORKFLOWS_DIRECTORY = ".github/workflows"
ACTION_REFERENCE = re.compile(r"^\s*(?:-\s+)?uses:\s*[\"']?([^\s\"'#]+)")
PINNED_ACTION = re.compile(r"@[0-9a-f]{40}$")
DRIVER_PREFIX = "dbflux_driver_"

UI_CRATE_PATTERNS = ("dbflux_ui*", "dbflux_components")

# Driver crates a UI crate may depend on, with the reason. Anything added here
# must be driver-agnostic plumbing, never a database engine.
UI_DRIVER_DEPENDENCY_ALLOWLIST = {
    "dbflux_driver_remote": "transport to a linked machine; serves every driver through the driver protocol",
}

# Driver crates that are not a database driver, so they document something
# other than the Features / Limitations pair.
DRIVER_README_EXEMPT = {
    "dbflux_driver_host": "the out-of-process host binary that runs other drivers, not a driver",
    "dbflux_driver_ipc": "the client side of the driver RPC protocol; its README documents the protocol",
}
DRIVER_README_SECTIONS = ("## Features", "## Limitations")

# Pages the website renders. A GitHub blob/tree link to one of them sends the
# reader away from the site.
RENDERED_PAGE = re.compile(
    r"https://github\.com/0xErwin1/dbflux/(?:blob|tree)/[^/\s)]+/"
    r"((?:docs/[^\s)#]+\.md)|(?:ARCHITECTURE|CONTRIBUTING|SECURITY|TRADEMARK|PRIVACY)\.md"
    r"|(?:crates/dbflux_driver_[a-z0-9_]+/README\.md))"
)
ROOT_DOCUMENTS = ("ARCHITECTURE.md", "CONTRIBUTING.md", "SECURITY.md", "TRADEMARK.md", "PRIVACY.md", "README.md")

CHANNEL_LITERAL = re.compile(r'"[^"\n]*(?:dbflux-nightly|DBFlux Nightly)[^"\n]*"')
CHANNEL_LITERAL_ALLOWLIST = (
    "crates/dbflux_core/src/release_channel.rs",
    "crates/dbflux/build.rs",
)


def load_manifest(path: Path) -> dict:
    with path.open("rb") as handle:
        return tomllib.load(handle)


def relative(root: Path, path: Path) -> str:
    return path.relative_to(root).as_posix()


def driver_crate_of(feature_entry: str) -> str | None:
    """Return the driver crate a feature entry enables, ignoring `crate?/feature` relays."""
    name = feature_entry.removeprefix("dep:")
    if "/" in name or not name.startswith(DRIVER_PREFIX):
        return None
    return name


def app_driver_features(root: Path) -> dict[str, str]:
    features = load_manifest(root / APP_MANIFEST).get("features", {})
    drivers = {}
    for feature, entries in features.items():
        for entry in entries:
            crate = driver_crate_of(entry)
            if crate:
                drivers[feature] = crate
    return drivers


def check_driver_features(root: Path) -> list[str]:
    binary_features = load_manifest(root / BINARY_MANIFEST).get("features", {})
    default = set(binary_features.get("default", []))
    violations = []
    for feature, crate in sorted(app_driver_features(root).items()):
        relay = f"dbflux_app/{feature}"
        if relay not in binary_features.get(feature, []):
            violations.append(
                f"{BINARY_MANIFEST}: driver feature `{feature}` ({crate}) has no relay; "
                f'add `{feature} = ["{relay}"]` to [features]'
            )
        if feature not in default:
            violations.append(
                f"{BINARY_MANIFEST}: driver feature `{feature}` ({crate}) is not in `default`; "
                "release builds ship default features, so add it there"
            )
    return violations


def manifests(root: Path) -> Iterator[Path]:
    yield from sorted((root / "crates").glob("*/Cargo.toml"))


def reaches(features: dict[str, list[str]], start: str, target: str) -> bool:
    pending, seen = [start], set()
    while pending:
        feature = pending.pop()
        if feature in seen:
            continue
        seen.add(feature)
        for entry in features.get(feature, []):
            if entry == target or entry.endswith(f"/{target}"):
                return True
            if entry in features:
                pending.append(entry)
    return False


def check_ui_automation_default(root: Path) -> list[str]:
    violations = []
    for manifest in manifests(root):
        features = load_manifest(manifest).get("features", {})
        if "default" in features and reaches(features, "default", "ui-automation"):
            violations.append(
                f"{relative(root, manifest)}: `default` reaches `ui-automation`; the automation bridge "
                "is development-only, so remove it from the default feature chain"
            )
    return violations


def dependency_tables(manifest: dict) -> Iterator[tuple[str, dict]]:
    for section in ("dependencies", "build-dependencies"):
        yield section, manifest.get(section, {})
    for target, table in manifest.get("target", {}).items():
        for section in ("dependencies", "build-dependencies"):
            yield f"target.{target}.{section}", table.get(section, {})


def check_ui_driver_dependencies(root: Path) -> list[str]:
    driver_features = set(app_driver_features(root)) if (root / APP_MANIFEST).exists() else set()
    violations = []
    ui_manifests = sorted(
        {path for pattern in UI_CRATE_PATTERNS for path in (root / "crates").glob(f"{pattern}/Cargo.toml")}
    )
    for path in ui_manifests:
        manifest = load_manifest(path)
        crate = path.parent.name
        for section, table in dependency_tables(manifest):
            for dependency in sorted(table):
                if dependency.startswith(DRIVER_PREFIX) and dependency not in UI_DRIVER_DEPENDENCY_ALLOWLIST:
                    violations.append(
                        f"{relative(root, path)}: {crate} depends on {dependency} in [{section}]; UI crates stay "
                        "driver-agnostic, so expose what the UI needs through a dbflux_core seam instead"
                    )
        for feature in sorted(manifest.get("features", {})):
            if feature in driver_features:
                violations.append(
                    f"{relative(root, path)}: {crate} declares the per-driver feature `{feature}`; driver features "
                    "live on dbflux_app and the dbflux binary only"
                )
    return violations


def check_live_integration(root: Path) -> list[str]:
    workflow_path = root / TESTS_WORKFLOW
    workflow = workflow_path.read_text() if workflow_path.exists() else ""
    violations = []
    for suite in sorted((root / "crates").glob(f"{DRIVER_PREFIX}*/tests/live_integration.rs")):
        crate = suite.parent.parent.name
        pattern = re.compile(rf"cargo test -p {re.escape(crate)}\b[^\n]*--test live_integration\b")
        if not pattern.search(workflow):
            violations.append(
                f"{relative(root, suite)}: {crate}'s live suite is not run by {TESTS_WORKFLOW}; add a "
                "`cargo test -p <crate> --locked --test live_integration` step to its Driver Live Integration group"
            )
    return violations


def check_workflow_actions(root: Path) -> list[str]:
    violations = []
    directory = root / WORKFLOWS_DIRECTORY
    for path in sorted([*directory.glob("*.yml"), *directory.glob("*.yaml")]):
        for number, line in enumerate(path.read_text().splitlines(), start=1):
            match = ACTION_REFERENCE.match(line)
            if not match or match.group(1).startswith("./") or PINNED_ACTION.search(match.group(1)):
                continue
            violations.append(
                f"{relative(root, path)}:{number}: {match.group(1)} is not pinned; use the full commit SHA "
                "and keep the version in a trailing comment"
            )
    return violations


def check_driver_readmes(root: Path) -> list[str]:
    violations = []
    for crate_dir in sorted((root / "crates").glob(f"{DRIVER_PREFIX}*")):
        if not (crate_dir / "Cargo.toml").exists() or crate_dir.name in DRIVER_README_EXEMPT:
            continue
        readme = crate_dir / "README.md"
        if not readme.exists():
            violations.append(
                f"{relative(root, readme)}: missing; every driver crate documents its Features and Limitations"
            )
            continue
        headings = {line.rstrip() for line in readme.read_text().splitlines()}
        for section in DRIVER_README_SECTIONS:
            if section not in headings:
                violations.append(f"{relative(root, readme)}: no `{section}` section; add it")
    return violations


def check_docs_images(root: Path) -> list[str]:
    images = root / "docs" / "images"
    violations = []
    for path in sorted(p for p in images.rglob("*") if p.is_file()) if images.exists() else []:
        name = path.name
        if name.endswith("-light.webp"):
            twin = path.with_name(name.removesuffix("-light.webp") + "-dark.webp")
        elif name.endswith("-dark.webp"):
            twin = path.with_name(name.removesuffix("-dark.webp") + "-light.webp")
        else:
            violations.append(
                f"{relative(root, path)}: screenshots are WebP files named `<name>-light.webp` and "
                "`<name>-dark.webp`; convert or rename it"
            )
            continue
        if not twin.exists():
            violations.append(f"{relative(root, path)}: no {twin.name}; add the other theme's screenshot")
    return violations


def documentation_files(root: Path) -> Iterator[Path]:
    docs = root / "docs"
    if docs.exists():
        yield from sorted(docs.rglob("*.md"))
    for name in ROOT_DOCUMENTS:
        if (root / name).exists():
            yield root / name
    yield from sorted((root / "crates").glob(f"{DRIVER_PREFIX}*/README.md"))


def check_docs_repo_links(root: Path) -> list[str]:
    violations = []
    for path in documentation_files(root):
        for number, line in enumerate(path.read_text().splitlines(), start=1):
            for match in RENDERED_PAGE.finditer(line):
                violations.append(
                    f"{relative(root, path)}:{number}: links to {match.group(1)} on GitHub; the site renders that "
                    "page, so use a relative link"
                )
    return violations


def check_channel_literals(root: Path) -> list[str]:
    violations = []
    for path in sorted((root / "crates").rglob("*.rs")):
        name = relative(root, path)
        if name in CHANNEL_LITERAL_ALLOWLIST:
            continue
        for number, line in enumerate(path.read_text().splitlines(), start=1):
            if line.lstrip().startswith("//"):
                continue
            if CHANNEL_LITERAL.search(line):
                violations.append(
                    f"{name}:{number}: hardcoded channel identifier; read it from ReleaseChannel "
                    "(app_id, display_name, db_file_name) instead"
                )
    return violations


EVENT_RECORD_NEW = "EventRecord::new("
CONFIG_CATEGORY = "EventCategory::Config"
CONFIG_EVENT_ALLOWLIST = ("crates/dbflux_core/src/observability/types.rs",)
CFG_TEST_ATTRIBUTE = re.compile(r"#\[cfg\(test\)\]\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*(\{|;)")
STRING_OR_COMMENT = re.compile(r"'(?:\\[\s\S]|[^'\\])'|\"(?:\\[\s\S]|[^\"\\])*\"|//[^\n]*")


def is_test_file(path: Path) -> bool:
    return "tests" in path.parts or path.name == "tests.rs" or path.name.endswith("_tests.rs")


def blank_literals(source: str) -> str:
    """Replace string literals, char literals and line comments with spaces, keeping offsets."""
    return STRING_OR_COMMENT.sub(lambda match: re.sub(r"[^\n]", " ", match.group(0)), source)


def matching_close(code: str, open_index: int, opener: str, closer: str) -> int | None:
    depth = 0
    for index in range(open_index, len(code)):
        if code[index] == opener:
            depth += 1
        elif code[index] == closer:
            depth -= 1
            if depth == 0:
                return index
    return None


def cfg_test_spans(code: str) -> list[tuple[int, int]]:
    spans = []
    for match in CFG_TEST_ATTRIBUTE.finditer(code):
        if match.group(1) == "{":
            end = matching_close(code, match.end() - 1, "{", "}")
            spans.append((match.start(), end if end is not None else len(code)))
    return spans


def check_config_audit_events(root: Path) -> list[str]:
    violations = []
    for path in sorted((root / "crates").rglob("*.rs")):
        name = relative(root, path)
        if name in CONFIG_EVENT_ALLOWLIST or is_test_file(path):
            continue
        source = path.read_text()
        code = blank_literals(source)
        spans = cfg_test_spans(code)
        start = code.find(EVENT_RECORD_NEW)
        while start != -1:
            open_index = start + len(EVENT_RECORD_NEW) - 1
            close = matching_close(code, open_index, "(", ")")
            arguments = code[open_index : close if close is not None else len(code)]
            in_test_module = any(begin <= start <= end for begin, end in spans)
            if CONFIG_CATEGORY in arguments and not in_test_module:
                line = source.count("\n", 0, start) + 1
                violations.append(
                    f"{name}:{line}: Config audit event built with EventRecord::new; use EventRecord::config(...) "
                    "so summary, object_type and object_id cannot be omitted"
                )
            start = code.find(EVENT_RECORD_NEW, start + 1)
    return violations


USE_STATEMENT = re.compile(r"^[ \t]*(?:pub(?:\([^)]*\))?[ \t]+)?use\s[^;]*;", re.MULTILINE)
SYSTEM_KEYRING_CALLS = {
    name: re.compile(pattern)
    for name, pattern in {
        "create_secret_store": r"\bcreate_secret_store\b",
        "KeyringSecretStore::new": r"\bKeyringSecretStore::(?:new|with_timeout|default)\b",
        "new_with_system_secret_store": r"\bnew_with_system_secret_store\b",
        "AppState::new": r"\bAppState::new\b",
        "AppStateEntity::new": r"\bAppStateEntity::new\b",
        "open_app_state": r"\bopen_app_state\b",
        "ServerState::new": r"\bServerState::new\b",
        "ServerState::for_daemon": r"\bServerState::for_daemon\b",
    }.items()
}
# The production places that ask for the system keyring, and what each one calls.
SYSTEM_KEYRING_SITES = {
    "crates/dbflux_core/src/storage/secrets.rs": ("create_secret_store", "KeyringSecretStore::new"),
    "crates/dbflux_app/src/app_state/bootstrap.rs": ("create_secret_store", "new_with_system_secret_store"),
    "crates/dbflux_app/src/headless/open.rs": ("new_with_system_secret_store", "open_app_state"),
    "crates/dbflux_ui_base/src/app_state_entity.rs": ("AppState::new",),
    "crates/dbflux/src/main.rs": ("AppStateEntity::new",),
    "crates/dbflux_cli/src/commands/headless/run.rs": ("open_app_state",),
    "crates/dbflux_mcp_server/src/state/mod.rs": ("KeyringSecretStore::new",),
    "crates/dbflux_mcp_server/src/lib.rs": ("ServerState::new",),
    "crates/dbflux_server/src/daemon/mod.rs": ("ServerState::for_daemon",),
}
# This test replaces the system keyring with a stand-in before it asks for it.
SYSTEM_KEYRING_STAND_IN_TESTS = {
    "crates/dbflux_app/src/app_state/tests/system_secret_store.rs": ("new_with_system_secret_store",),
}


def check_system_keyring(root: Path) -> list[str]:
    violations = []
    for path in sorted((root / "crates").rglob("*.rs")):
        name = relative(root, path)
        code = USE_STATEMENT.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), blank_literals(path.read_text()))
        allowed = SYSTEM_KEYRING_SITES.get(name, ()) + SYSTEM_KEYRING_STAND_IN_TESTS.get(name, ())
        for call, pattern in SYSTEM_KEYRING_CALLS.items():
            found = pattern.search(code)
            if found and call not in allowed:
                line = code.count("\n", 0, found.start()) + 1
                violations.append(
                    f"{name}:{line}: `{call}` reaches the system keyring; in a test, build the state with "
                    "new_with_storage_runtime(StorageRuntime::in_memory()?) and put an in-memory SecretStore "
                    "into secret_store(). A new production entry point is listed in SYSTEM_KEYRING_SITES"
                )
            if not found and call in SYSTEM_KEYRING_SITES.get(name, ()):
                violations.append(
                    f"{name}: this production entry point no longer calls `{call}`, so it would run without "
                    "the system keyring; restore the call or update SYSTEM_KEYRING_SITES"
                )
    return violations


CHECKS: dict[str, Callable[[Path], list[str]]] = {
    "driver-features": check_driver_features,
    "ui-automation-default": check_ui_automation_default,
    "ui-driver-deps": check_ui_driver_dependencies,
    "live-integration": check_live_integration,
    "workflow-actions": check_workflow_actions,
    "driver-readmes": check_driver_readmes,
    "docs-images": check_docs_images,
    "docs-repo-links": check_docs_repo_links,
    "channel-literals": check_channel_literals,
    "config-audit-events": check_config_audit_events,
    "system-keyring": check_system_keyring,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT, help="Check this tree instead of the repository")
    parser.add_argument("--check", action="append", choices=sorted(CHECKS), help="Run only this check (repeatable)")
    arguments = parser.parse_args(argv)

    root = arguments.root.resolve()
    failures = 0
    for name in arguments.check or CHECKS:
        for violation in CHECKS[name](root):
            print(f"{name}: {violation}")
            failures += 1

    if failures:
        print(f"repo-contracts: {failures} violation(s)")
        return 1

    print("repo-contracts: all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
