---
title: 0004 — The UI is split into six crates
owner: TBD
sources:
  - crates/dbflux_components/**
  - crates/dbflux_ui_base/**
  - crates/dbflux_ui_document/**
  - crates/dbflux_ui_sidebar/**
  - crates/dbflux_ui_windows/**
  - crates/dbflux_ui/**
verified: 74c1b6547
status: current
---

# 0004. The UI is split into six crates

- **Status:** accepted (backfilled from [AGENTS.md § UI crate split](../../../AGENTS.md#ui-crate-split-6-crates))
- **Date:** TBD
- **Deciders:** TBD
- **Affects:** all UI code; the layering is drawn in [ARCHITECTURE.md § Architecture at a Glance](../../../ARCHITECTURE.md#architecture-at-a-glance)

## Context

The UI used to live in `dbflux_ui`. Subsystems moved out of it, and `dbflux_ui` still re-exports them through `pub use` shims at the old module paths, so internal call sites compile against `crate::ui::...` unchanged.

## Decision

We will keep the UI in six crates with one-way dependencies:

| Crate | Owns |
|---|---|
| `dbflux_components` | Domain-free leaf: theme, tokens, icons, primitives, controls, data table, result panel, chart engine, modals. No `dbflux_app` dependency. |
| `dbflux_ui_base` | `AppStateEntity`, events, keymap helpers, toast, platform detection, shared modals and wizards |
| `dbflux_ui_document` | Tab and pane system, every document type, data grid panel, governance view |
| `dbflux_ui_sidebar` | Connections and scripts sidebar tree |
| `dbflux_ui_windows` | Settings window and connection manager window |
| `dbflux_ui` | Thin integrator: workspace, status bar, tasks panel, dock, remaining overlays, keymap glue, assets, IPC server, app menu |

No UI crate has per-driver feature flags ([ADR 0001](0001-driver-agnostic-ui.md)). The cross-cutting `lua`, `aws` and `mcp` features only forward to `dbflux_app` and the sibling UI crates.

## Alternatives considered

| Option | Why not |
|---|---|
| A single `dbflux_ui` crate (the previous layout) | No reason is on record. See Open questions. |

## Consequences

- **Good:** `dbflux_components` cannot depend on domain code, because the dependency graph forbids it.
- **Bad:** the `pub use` shims in `dbflux_ui` keep two paths to the same items until call sites migrate.
- **Follow-ups:** removing the shims is not scheduled anywhere on record.

## Open questions

- Why was the UI split, for example build times or boundary enforcement? No rationale was found in the repository. (owner: TBD)
- Are the `pub use` shims meant to be permanent? (owner: TBD)
