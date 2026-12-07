---
title: 0001 — The UI is driver-agnostic
owner: TBD
sources:
  - crates/dbflux_core/src/driver/capabilities.rs
  - crates/dbflux_ui*/**
  - crates/dbflux_app/**
verified: 74c1b6547
status: current
---

# 0001. The UI is driver-agnostic

- **Status:** accepted (backfilled from the rules in [AGENTS.md](../../../AGENTS.md#driverui-decoupling))
- **Date:** TBD. The decoupling work landed in `34689d90e` (2026-02-06, "refactor(core): complete architecture decoupling across core and drivers").
- **Deciders:** TBD
- **Affects:** every UI crate (`dbflux_ui`, `dbflux_ui_*`, `dbflux_components`), `dbflux_app` orchestration, every `dbflux_driver_*` crate

## Context

DBFlux ships many built-in drivers (`crates/dbflux_driver_*`) plus external drivers over RPC ([rpc-services](../features/rpc-services/README.md)). Drivers differ in category (relational, document, key-value, log stream, object storage), query language and capabilities. Without a rule, the easiest way to support a driver-specific behavior is a branch on the driver id in UI code.

## Decision

We will not branch on concrete driver ids or names in UI or app-layer workflow code, except where the code only registers or builds a driver. The UI adapts only through generic core abstractions that each driver populates:

- `DriverMetadata`, `DatabaseCategory` and `DriverCapabilities` (`crates/dbflux_core/src/driver/capabilities.rs`)
- `QueryLanguage`, `ObjectFacet`, `CollectionPresentation`, `CollectionChildInfo`, `EventStreamTarget`, `RootSectionSource`, `SourceContextSpec`, `FormFieldKind::AuthProfileRef`

When the UI needs something new, the core gains the seam and the driver implements it. The full list of seams is in [AGENTS.md § Driver/UI Decoupling](../../../AGENTS.md#driverui-decoupling).

## Alternatives considered

| Option | Why not |
|---|---|
| Driver-specific conditionals in the UI (`if driver_id == "mongodb" { … }`) | Shown as the rejected pattern in AGENTS.md. External RPC drivers have ids the UI cannot know at compile time (`rpc:<socket_id>`), so they could never get the special-cased behavior. |

## Consequences

- **Good:** a new driver, built-in or RPC, gets UI behavior by declaring metadata, with no UI change. `dbflux_ui` has no per-driver feature flags and no driver dependencies ([ARCHITECTURE.md](../../../ARCHITECTURE.md#architecture-at-a-glance)).
- **Bad:** every new driver-specific behavior first needs a generic seam in `dbflux_core`, which is more design work up front than a one-line branch.
- **Follow-ups:** none recorded.

## Open questions

- Who made the decision, and when was it first adopted as a rule? (owner: TBD)
- Is there a lint or test that enforces this rule, or only code review? None was found in `scripts/lint.py`. (owner: TBD)
