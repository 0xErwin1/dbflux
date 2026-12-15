#!/usr/bin/env python3
"""Fail when a crate's dependency tree contains the desktop or an embedded-engine stack.

`dbflux-server` runs the headless commands on a machine with no window: no
GPUI, no UI crate, no display or font library, no native dialog. Per S7 it also
offers no embedded engine (SQLite, DuckDB, Parquet, CSV), so none of those
crates may reach it. The internal `dbflux.db` is read through
`dbflux_storage`'s `rusqlite`, which is the application's own storage and not
the SQLite driver; that is why `rusqlite` itself is not on the list.

The check reads `cargo tree -p <crate> -e normal`, so it covers the crates a
real build of the default feature set links. It exits non-zero when a forbidden
crate is present, and also when cargo reports nothing, so a broken invocation
can never read as success.

Usage:
    scripts/server_deps.py [--crate NAME]
"""

import argparse
import shlex
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CRATE = "dbflux_server"

# Matched against the start of a package name.
FORBIDDEN_PREFIXES = (
    # GPUI and its platform shells (gpui, gpui_platform_*, gpui-component).
    "gpui",
    # The UI crates (dbflux_ui, dbflux_ui_base, dbflux_ui_document,
    # dbflux_ui_windows, dbflux_ui_sidebar) and the domain UI leaf that draws
    # with GPUI primitives.
    "dbflux_ui",
    "dbflux_components",
    # Native dialogs and the display, font and Vulkan stack.
    "rfd",
    "wayland",
    "xkbcommon",
    "x11",
    "xcb",
    "fontconfig",
    "yeslogic-fontconfig",
    "vulkan",
    # S7: the embedded engines this binary does not serve, and the driver
    # crates that would register them.
    "dbflux_driver_sqlite",
    "dbflux_driver_duckdb",
    "dbflux_parquet",
    "dbflux_delimited",
    "dbflux_spreadsheet",
    "duckdb",
    "parquet",
)

# Matched against the whole package name.
FORBIDDEN_NAMES = frozenset(
    {
        # Vulkan and GPU bindings reached through GPUI.
        "ash",
        "blade-gpu",
        "blade-graphics",
        # Text shaping and windowing libraries the UI stack needs.
        "font-kit",
        "winit",
    }
)


def package_names(crate: str) -> list[str]:
    """Every package in `crate`'s normal dependency tree, as named by cargo tree."""
    command = [
        "cargo",
        "tree",
        "-p",
        crate,
        "-e",
        "normal",
        "--prefix",
        "none",
        "--format",
        "{p}",
    ]
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)

    if result.returncode != 0:
        sys.exit(f"server-deps: `{shlex.join(command)}` failed:\n{result.stderr}")

    names = {
        line.split(" v", 1)[0].strip() for line in result.stdout.splitlines() if line.strip()
    }
    names.discard("")

    if not names:
        sys.exit("server-deps: cargo tree reported no packages; refusing to check nothing")

    return sorted(names)


def is_forbidden(name: str) -> bool:
    return name in FORBIDDEN_NAMES or name.startswith(FORBIDDEN_PREFIXES)


def check(crate: str) -> int:
    names = package_names(crate)
    offenders = [name for name in names if is_forbidden(name)]

    if offenders:
        for name in offenders:
            print(
                f"{crate}: forbidden crate `{name}` in the dependency tree; "
                "dbflux-server runs without a desktop stack and, per S7, without "
                "the embedded engines (SQLite, DuckDB, Parquet, CSV)",
                file=sys.stderr,
            )
        print(
            f"server-deps: {len(offenders)} forbidden crate(s) in {crate}'s normal "
            f"dependency tree of {len(names)} package(s)",
            file=sys.stderr,
        )
        return 1

    print(
        f"server-deps: {len(names)} packages in {crate}'s normal dependency tree, "
        "no GUI, display or embedded-engine crate"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Fail when a crate's dependency tree contains the desktop or an embedded-engine stack."
    )
    parser.add_argument(
        "--crate",
        default=DEFAULT_CRATE,
        help=f"Package to inspect (default: {DEFAULT_CRATE})",
    )

    return check(parser.parse_args().crate)


if __name__ == "__main__":
    sys.exit(main())
