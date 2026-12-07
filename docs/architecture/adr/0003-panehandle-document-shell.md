---
title: 0003 — Documents are open through a closure-erasing PaneHandle
owner: TBD
sources:
  - crates/dbflux_ui_document/src/pane.rs
  - crates/dbflux_ui_document/src/tab_manager.rs
  - crates/dbflux_ui_document/src/handle.rs
  - crates/dbflux_ui_document/src/dedup.rs
verified: 74c1b6547
status: current
---

# 0003. Documents are open through a closure-erasing PaneHandle

- **Status:** accepted (backfilled from [ARCHITECTURE.md § Core Components](../../../ARCHITECTURE.md#core-components) and [AGENTS.md § Document System Pattern](../../../AGENTS.md#document-system-pattern))
- **Date:** TBD
- **Deciders:** TBD
- **Affects:** [document-system](../features/document-system/README.md), workspace, tab bar

## Context

The workspace hosts many document types as tabs: code, data, chart, dashboard, key-value, audit, instance inspector, S3 buckets and objects, and others. Before this decision, tabs held a closed `DocumentHandle` enum with `is_*` methods for identity, and each document had its own event enum, four in total ([ARCHITECTURE.md](../../../ARCHITECTURE.md#core-components), items 2–4).

## Decision

We will represent an open document as `PaneHandle` (`crates/dbflux_ui_document/src/pane.rs`). It is a `!Clone` shell of `Box<dyn Fn>` closures over the typed `Entity<T>`, covering rendering and focus, command dispatch, metadata reads, dedup matching, event subscription, and optional close, save and quit helpers. Each document provides `XxxDocument::into_pane(entity, cx)`. Alongside it:

- `Tab::Pane(Box<PaneHandle>)` is a `#[non_exhaustive]` single-variant enum (`tab_manager.rs`).
- `DocumentKey` (`dedup.rs`) replaces the `is_*` methods for tab deduplication.
- One `DocumentEvent` (`handle.rs`) replaces the per-document event enums.

## Alternatives considered

| Option | Why not |
|---|---|
| Closed `DocumentHandle` enum (the previous design) | Every new document type had to touch the enum and the code that matched it. With `PaneHandle`, a new type needs no changes to `workspace/mod.rs`, `tab_manager.rs`, `tab_bar.rs` or `handle.rs`. |

## Consequences

- **Good:** document types are added without editing the shell (see the checklist in [AGENTS.md](../../../AGENTS.md#document-system-pattern)).
- **Bad:** the shell's behavior is spread over closures, so it is harder to see everything a document type does in one place than with an exhaustive `match`. `PaneHandle` cannot be cloned.
- **Known constraint:** `KeyValueView` and `LogStreamView` remain file-level boundaries inside their host document, not separate entities, because GPUI's single `Context<T>` borrow model makes entity-level extraction infeasible ([AGENTS.md](../../../AGENTS.md#document-system-pattern)).

## Open questions

- When was the change from `DocumentHandle` made, and by whom? (owner: TBD)
- Was a trait object (`Box<dyn Document>`) considered instead of closures, and why did it lose? (owner: TBD)
