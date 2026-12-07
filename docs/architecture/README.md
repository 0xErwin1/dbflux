---
title: DBFlux architecture documentation
owner: TBD
sources:
  - Cargo.toml
  - crates/*/Cargo.toml
verified: 74c1b6547
status: current
---

# DBFlux — architecture documentation

DBFlux is a keyboard-first desktop database client built with Rust and GPUI. It has built-in drivers for relational, document, key-value, time-series, log-stream and object-storage databases, can load external drivers and providers over RPC, and runs a governed MCP server for AI clients.

This folder holds diagrams, decisions and per-feature detail. The canonical prose reference stays in [ARCHITECTURE.md](../../ARCHITECTURE.md); these documents link to it instead of repeating it. The user manual is the rest of [docs/](../USAGE.md). This folder sits in a subdirectory on purpose: the website publishes only top-level `docs/*.md` (`web/src/i18n/locale-registry.ts:docsRepoPatterns`), so nothing here appears on the site.

## Start here

- Run it locally: [AGENTS.md § Build & Run Commands](../../AGENTS.md#build--run-commands) and [CONTRIBUTING.md](../../CONTRIBUTING.md)
- [Glossary](glossary.md)
- [System context](system/c4-context.md) → [Containers](system/c4-containers.md) → [Deployment and CI/CD](system/deployment.md)

## Features

| Feature | What it does |
|---|---|
| [mcp-governance](features/mcp-governance/README.md) | Classifies, authorizes, approves and audits operations that AI clients request over MCP |
| [connection-lifecycle](features/connection-lifecycle/README.md) | Turns a saved profile into a live connection: auth, secrets, tunnels and proxies, hooks, disconnect |
| [document-system](features/document-system/README.md) | Opens, deduplicates, renders and closes the tabs of the workspace through `PaneHandle` |
| [rpc-services](features/rpc-services/README.md) | Discovers and talks to external driver, auth-provider and secret-provider processes over IPC |

## Decisions

| ADR | Status | Decision |
|---|---|---|
| [0001](adr/0001-driver-agnostic-ui.md) | accepted | The UI never branches on driver ids; it adapts through core metadata and seams |
| [0002](adr/0002-sqlite-storage-boundary.md) | accepted | Only `dbflux_storage` talks to `dbflux.db`, enforced by `lint.py storage-boundary` |
| [0003](adr/0003-panehandle-document-shell.md) | accepted | Open documents are closure-erasing `PaneHandle`s, not a closed enum |
| [0004](adr/0004-ui-crate-split.md) | accepted | The UI is split into six crates with one-way dependencies |

## Not covered yet

Security (threat model, data classification), operations (config catalog, error catalog, runbooks), NFRs, and features beyond the four above (dashboards, query builders, drivers, scripting, storage schema as a whole). Release procedure lives in [docs/RELEASE.md](../RELEASE.md).

## Keeping this current

Every document lists the code it describes (`sources`) and the commit it was last checked at (`verified`). Run `/skill:architecture-docs check` to see what changed since then, and `/skill:architecture-docs update` to bring it up to date. The checker must point at this folder:

```bash
node <skill>/scripts/docs-check.mjs --docs docs/architecture
```
