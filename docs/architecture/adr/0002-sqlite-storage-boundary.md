---
title: 0002 — Only dbflux_storage talks to dbflux.db
owner: TBD
sources:
  - crates/dbflux_storage/**
  - scripts/lint.py
  - scripts/storage_boundary_allowlist.txt
verified: 74c1b6547
status: current
---

# 0002. Only dbflux_storage talks to dbflux.db

- **Status:** accepted (backfilled from [AGENTS.md § SQLite Storage Boundary](../../../AGENTS.md#sqlite-storage-boundary))
- **Date:** TBD
- **Deciders:** TBD
- **Affects:** every crate that persists app state (audit, governance, dashboards, saved queries, settings, RPC service descriptors)

## Context

All runtime data lives in one SQLite database, `dbflux.db`. It replaced three separate stores: `config.db`, `state.db` and `audit.sqlite` ([ARCHITECTURE.md](../../../ARCHITECTURE.md), "Unified SQLite storage"). The database path depends on the release channel (`crates/dbflux_storage/src/paths.rs:dbflux_db_path`). Some drivers and file features also open SQLite files, but those are the user's own databases, not the app's.

## Decision

We will keep the internal database behind `dbflux_storage`:

- Only `dbflux_storage` uses `rusqlite` against `dbflux.db`, and its public API exposes no SQLite connection type.
- Other crates use `StorageRuntime` accessors and repository methods. Tests use `dbflux_storage::test_support`.
- `python3 scripts/lint.py storage-boundary` (`scripts/lint.py:check_storage_boundary`) enforces both rules. Code that reads a user's own SQLite file is listed in `scripts/storage_boundary_allowlist.txt`.

## Alternatives considered

None are on record. See Open questions.

## Consequences

- **Good:** schema, migrations (`crates/dbflux_storage/src/migrations/`) and table prefixes (`aud_*`, `viz_*`, `qry_*`, …) have one owner, and a check rejects violations.
- **Bad:** every new persisted entity needs a repository in `dbflux_storage` before another crate can use it.
- **Follow-ups:** none recorded.

## Open questions

- What alternatives were considered, for example a shared connection handed to each crate? (owner: TBD)
- When was the boundary introduced, and by whom? (owner: TBD)
