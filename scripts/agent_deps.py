#!/usr/bin/env python3
"""Fail when DBFlux's agent forwarder links anything from DBFlux or a desktop stack.

`dbflux-agent` is the forced command an agent's SSH key runs, so it executes
inside an agent's own login account on the daemon's host. It must stay a byte
forwarder: no storage, no driver, no governance, no secret store, no GUI. Its
dependency tree is therefore expected to hold tokio and nothing else (C3, S6).

The check reads `cargo tree -p <crate> -e normal`, so it covers the crates a real
build links (not dev-dependencies, which no shipped binary contains). It exits
non-zero when a forbidden crate is present, and also when cargo reports nothing,
so a broken invocation can never read as success.

Usage:
    scripts/agent_deps.py [--crate NAME]

`--crate` names another package to inspect, which is how the check itself is
exercised against a tree that does contain the forbidden crates.
"""

import argparse
import shlex
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CRATE = "dbflux_agent"

# Matched against the start of a package name.
FORBIDDEN_PREFIXES = (
    # Every DBFlux crate: the forwarder may not link storage, a driver, the
    # governance stack, the IPC layer or a UI crate.
    "dbflux_",
    # GPUI and its platform shells (gpui, gpui_platform_*, gpui-component).
    "gpui",
    # Native dialogs and the display, font and Vulkan stack.
    "rfd",
    "wayland",
    "xkbcommon",
    "x11",
    "xcb",
    "fontconfig",
    "yeslogic-fontconfig",
    "vulkan",
)

# Matched against the whole package name.
FORBIDDEN_NAMES = frozenset(
    {
        # SQLite, the internal database engine: the daemon owns dbflux.db, and
        # the forwarder must not be able to open it (C3).
        "rusqlite",
        "libsqlite3-sys",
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
        sys.exit(f"agent-deps: `{shlex.join(command)}` failed:\n{result.stderr}")

    names = {
        line.split(" v", 1)[0].strip() for line in result.stdout.splitlines() if line.strip()
    }
    names.discard("")

    if not names:
        sys.exit("agent-deps: cargo tree reported no packages; refusing to check nothing")

    return sorted(names)


def is_forbidden(name: str) -> bool:
    return name in FORBIDDEN_NAMES or name.startswith(FORBIDDEN_PREFIXES)


def forbidden_reason(name: str) -> str:
    """What the crate would bring in, said as the thing to remove."""
    if name.startswith("dbflux_"):
        return (
            "a DBFlux crate; the forwarder must not link storage, a driver, the "
            "governance stack or a UI"
        )
    if name in ("rusqlite", "libsqlite3-sys"):
        return "the internal SQLite engine; the daemon owns dbflux.db and the forwarder must not open it"
    return "a GUI, display or font crate; the forwarder has no window"


def check(crate: str) -> int:
    names = package_names(crate)
    # cargo tree lists the inspected package itself first; it is the subject of
    # the check, not a dependency of it.
    offenders = [name for name in names if name != crate and is_forbidden(name)]

    if offenders:
        for name in offenders:
            print(
                f"{crate}: forbidden crate `{name}` in the dependency tree: it is "
                f"{forbidden_reason(name)}. Keep dbflux-agent a stdio forwarder over tokio.",
                file=sys.stderr,
            )
        print(
            f"agent-deps: {len(offenders)} forbidden crate(s) in {crate}'s normal "
            f"dependency tree of {len(names)} package(s)",
            file=sys.stderr,
        )
        return 1

    print(
        f"agent-deps: {len(names)} packages in {crate}'s normal dependency tree, "
        "no DBFlux, embedded-engine or GUI crate"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Fail when the agent forwarder links DBFlux or a desktop stack."
    )
    parser.add_argument(
        "--crate",
        default=DEFAULT_CRATE,
        help=f"Package to inspect (default: {DEFAULT_CRATE})",
    )

    return check(parser.parse_args().crate)


if __name__ == "__main__":
    sys.exit(main())
