---
title: Document system — data
owner: TBD
sources:
  - crates/dbflux_ui/src/ui/views/workspace/actions/query.rs
  - crates/dbflux_ui_document/src/pane.rs
  - crates/dbflux_storage/src/repositories/state/sessions.rs
verified: 74c1b6547
status: current
---

# Document system — data

Open documents live only in memory (`TabManager.documents`). The one persisted artefact is the **session manifest**, which records code documents so they can be reopened on the next launch. Other document types are not session-persisted (ARCHITECTURE.md, [Document System](../../../../ARCHITECTURE.md#document-system), "Session restore"). Table and column definitions of the storage schema belong to the storage layer and are not copied here; this page covers only what the document system writes.

## Written by the workspace

`Workspace::write_session_manifest` (`crates/dbflux_ui/src/ui/views/workspace/actions/query.rs`) runs on `TabManagerEvent::Opened`, `Reordered` and `Closed` (`views/workspace/mod.rs`). It asks each pane for `PaneHandle::session_tab_snapshot`; panes that return `None` are skipped. It then calls `save_workspace_session` on the sessions repository; a failure goes through `report_error` with `ErrorKind::Storage`. `restore_session` reads the manifest back on startup.

```mermaid
flowchart LR
    pane["PaneHandle.session_tab_snapshot"] -->|"CodeSessionTabSnapshot"| ws["Workspace.write_session_manifest"]
    ws -->|"WorkspaceSessionManifest"| repo["sessions repository<br/>dbflux_storage"]
    repo --> db[("dbflux.db")]
    db -->|"restore_session"| ws2["Workspace.restore_session"]
```

An `erDiagram` is not drawn: the table layout is not part of this feature's code, and was not read for this page. See [Open questions](#open-questions).

## Data dictionary

`WorkspaceSessionManifest` (`crates/dbflux_storage/src/repositories/state/sessions.rs`):

| Field | Type | Meaning | Written by |
|---|---|---|---|
| `version` | `u32` | Manifest format version; the workspace writes `1` | `write_session_manifest` |
| `active_index` | `Option<usize>` | Position of the active tab among the persisted tabs | `write_session_manifest` |
| `tabs` | `Vec<WorkspaceTab>` | Persisted tabs in visual order | `write_session_manifest` |

`WorkspaceTab`:

| Field | Type | Meaning | Written by |
|---|---|---|---|
| `id` | `String` | `DocumentId` as a UUID string | from `CodeSessionTabSnapshot.id` |
| `tab_kind` | `String` | `"FileBacked"` or `"Scratch"` (`CodeSessionTabSnapshot.kind`) | code pane |
| `language` | `String` | `SessionTab::language_key(QueryLanguage)` | workspace |
| `exec_ctx` | `ExecutionContext` | Connection/database context of the script | code pane |
| `file_path` | `Option<PathBuf>` | Script file for a file-backed tab | code pane |
| `scratch_path` | `Option<PathBuf>` | Scratch file for untitled content | code pane |
| `shadow_path` | `Option<PathBuf>` | Shadow copy of unsaved edits (recovery net) | code pane |
| `title` | `String` | Tab title | code pane |
| `position` | `usize` | Index in the persisted list | workspace |
| `is_pinned` | `bool` | Always written as `false` here | workspace |

Valid values beyond those shown, and the sessions folder layout, are TBD (owner: TBD).

## Open questions

- Table names and migration for the manifest: not read for this page; TBD (owner: TBD) to confirm and add an `erDiagram` if wanted.
- `is_pinned` is always `false` at the only writer found. Is pinning planned or dead? TBD (owner: TBD).
- Retention of orphaned scratch/shadow files: `restore_session` takes an artifact store (`repo.restore_session(artifacts)`); policy TBD (owner: TBD).
