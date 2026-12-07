---
title: Document and pane system
owner: TBD
sources:
  - crates/dbflux_ui_document/src/pane.rs
  - crates/dbflux_ui_document/src/tab_manager.rs
  - crates/dbflux_ui_document/src/handle.rs
  - crates/dbflux_ui_document/src/dedup.rs
  - crates/dbflux_ui_document/src/types.rs
  - crates/dbflux_components/src/result_panel/**
  - crates/dbflux_ui/src/ui/views/workspace/actions/**
verified: 74c1b6547
status: current
---

# Document and pane system

Every open tab in the DBFlux workspace is a *document*: a GPUI entity wrapped in a type-erased `PaneHandle` and held by a `TabManager`. The workspace drives all documents through that shell and never matches on the concrete document type. The canonical overview is [ARCHITECTURE.md, Document System](../../../../ARCHITECTURE.md#document-system); this page adds the component view, lifecycle states and flows, and does not repeat the layer descriptions.

Use cases: open a table, script, chart, dashboard or object-store view as a tab (deduplicated); route a document's requests (focus, inspector, SQL preview) to the workspace; close or quit while a document has pending edits.

## Components (C4 level 3)

```mermaid
flowchart TB
    subgraph ui["dbflux_ui (integrator)"]
        ws["Workspace<br/>views/workspace/mod.rs"]
        act["open_* actions<br/>workspace/actions/*.rs"]
    end
    subgraph doc["dbflux_ui_document"]
        tm["TabManager"]
        tab["Tab::Pane"]
        ph["PaneHandle"]
        key["DocumentKey"]
        ev["DocumentEvent"]
        docs["Document entities<br/>DataDocument, CodeDocument,<br/>ChartDocument, ..."]
    end
    subgraph comp["dbflux_components"]
        rp["ResultPanel"]
        vh["ViewHandle"]
        seg["ToolbarSegment"]
    end
    act -->|"find_by_key / activate / open"| tm
    act -->|"cx.new + into_pane"| docs
    ws -->|"subscribes TabManagerEvent"| tm
    tm --> tab --> ph
    ph -->|"closures capture Entity"| docs
    docs -->|"emit"| ev
    tm -->|"re-emits as TabManagerEvent"| ws
    ph -->|"matches_dedup_key(DocumentKey)"| key
    docs -->|"ResultPanel::new(view_handle)"| rp
    rp --> vh
    vh -->|"toolbar_segments"| seg
```

| Component | Responsibility | Code |
|---|---|---|
| `Tab` | `#[non_exhaustive]` enum, one variant `Pane(Box<PaneHandle>)`; forwards each call to the pane | `crates/dbflux_ui_document/src/tab_manager.rs:Tab` |
| `TabManager` | Holds `documents` (visual order), `active_index`, `mru_order`, one `Subscription` per document; opens, closes, activates, reorders | `crates/dbflux_ui_document/src/tab_manager.rs:TabManager` |
| `TabManagerEvent` | What the workspace observes (`Opened`, `Closed`, `Activated`, `SaveFinished`, `RequestClose`, ...) | `crates/dbflux_ui_document/src/tab_manager.rs:TabManagerEvent` |
| `PaneHandle` | Closure shell: render, focus, command dispatch, metadata reads, dedup match, subscribe, plus optional helpers (`resolve_close`, `quit_disposition`, `pane_actions`, `side_panels`, `status_segments`, ...) | `crates/dbflux_ui_document/src/pane.rs:PaneHandle` |
| `DocumentEvent` | The single event enum documents emit | `crates/dbflux_ui_document/src/handle.rs:DocumentEvent` |
| `DocumentKey` | Identity of an open document for dedup; the variant list in the file is the source of truth | `crates/dbflux_ui_document/src/dedup.rs:DocumentKey` |
| `DocumentKind`, `DocumentState`, `DocumentMetaSnapshot` | Kind, lifecycle state and the cheap snapshot the tab bar reads | `crates/dbflux_ui_document/src/types.rs` |
| `ResultPanel` | Chrome host: mode bar plus sorted toolbar segments around one `ViewHandle` | `crates/dbflux_components/src/result_panel/mod.rs:ResultPanel` |
| `ViewHandle` | Seven closures (`render`, `focus`, `focus_handle`, `toolbar_segments`, `available_modes`, `current_mode`, `set_mode`) built with `ViewHandle::builder()` | `crates/dbflux_components/src/result_panel/mod.rs:ViewHandle` |
| `ToolbarSegment` | A chrome slot with `SegmentPosition::{Left, Center, Right}` and an `index` | `crates/dbflux_components/src/result_panel/mod.rs:ToolbarSegment` |
| `open_*` actions | Workspace methods that dedup, build the document, call `into_pane` and `TabManager::open` (`open_table_document`, `open_collection_document`, `open_schema_viz_document`, `open_object_browser`, ...) | `crates/dbflux_ui/src/ui/views/workspace/actions/documents.rs` and sibling files |

Documents that mount a `ResultPanel`: `DataDocument` (`data_document/mod.rs`), `ChartDocument` (`chart_document/render.rs`) and result tabs of `CodeDocument` (`code/execution.rs`). The other document types draw their own chrome; see the list in ARCHITECTURE.md.

`crates/dbflux_ui/src/ui/views/workspace/actions/` is a directory (`mod.rs`, `documents.rs`, `scripts.rs`, `audit.rs`, `charts_dashboards.rs`, ...); the `open_*` methods are spread across those files, not one file.

### Known constraint: KeyValueView and LogStreamView

`KeyValueView` (`key_value/view.rs`) and `LogStreamView` are file-level boundary structs, not separate GPUI entities; `impl Render` stays on the host document (`KeyValueDocument`, `AuditDocument`). The reason on record is GPUI's single `Context<T>` borrow model with many `cx.listener()` closures over `Self` (see [AGENTS.md](../../../../AGENTS.md) and ARCHITECTURE.md, Document System, Architectural notes). Do not try to extract them as entities without relocating their domain state.

## Depends on / used by

- Uses: `dbflux_app` (`Command`, `ContextId`), `dbflux_components` (`CloseAction`, `ResultPanel`), `dbflux_core` (`DocumentId`, `RefreshPolicy`), `dbflux_storage` for session tabs (see [Data](data.md)).
- Used by: the workspace in `dbflux_ui` (`views/workspace/mod.rs`, `actions/`), the tab bar (`tab_bar.rs`) and status bar (`PaneHandle::status_segments`).

## Open questions

- Owner of this feature: TBD (owner: TBD).
- Why `DocumentKind` still carries "Legacy" variants (`SqlQuery`, `TableView`) and whether they can go: TBD (owner: TBD). The source marks them as kept "during migration".

## See also

[Data](data.md) · [States](states.md) · [Flows](flows.md) · [Architecture map](../../README.md) · ADRs: [0003 PaneHandle document shell](../../adr/0003-panehandle-document-shell.md) · [0004 UI crate split](../../adr/0004-ui-crate-split.md)
