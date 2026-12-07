---
title: Document system — flows
owner: TBD
sources:
  - crates/dbflux_ui_document/src/tab_manager.rs
  - crates/dbflux_ui_document/src/pane.rs
  - crates/dbflux_ui_document/src/handle.rs
  - crates/dbflux_ui/src/ui/views/workspace/actions/documents.rs
  - crates/dbflux_ui/src/ui/views/workspace/mod.rs
verified: 74c1b6547
status: current
---

# Document system — flows

## Open a document with dedup

Example: `Workspace::open_table_document` (`actions/documents.rs`). Other `open_*` methods follow the same shape; `open_schema_viz_document` builds its `DocumentKey::SchemaViz` and calls `find_by_key` and `activate` the same way.

```mermaid
sequenceDiagram
    autonumber
    participant S as Sidebar or command
    participant W as Workspace open_table_document
    participant TM as TabManager
    participant P as PaneHandle
    participant D as DataDocument
    S->>W: open table (profile, table, database, TabPlacement)
    W->>TM: find_by_key(DocumentKey::Table) if connected
    TM->>P: matches_dedup_key per tab
    P-->>TM: first match or none
    TM-->>W: Option of DocumentId
    alt no connection
        W-->>S: error toast, no tab
    else existing tab and placement allows reuse
        W->>TM: activate(id)
        TM-->>W: Activated(id)
    else open new
        W->>D: cx.new(DataDocument::new_for_table)
        W->>D: DataDocument::into_pane
        W->>TM: open(Tab::Pane)
        TM->>P: subscribe(callback)
        TM-->>W: Opened(id), Activated(id)
        W->>W: write_session_manifest
    end
```

The branch is chosen by `decide_open_document_with_placement(has_connection, existing_id, placement)` returning `ErrorNoConnection`, `FocusExisting(id)` or `OpenNew`; `TabPlacement` is `ReuseExisting` or `NewTab` (`actions/mod.rs`). How `NewTab` combines with an existing match was not traced: TBD (owner: TBD).

`DataDocument` accepts a `None` database in its key as a wildcard (doc comment on `DocumentKey::Table`). Singleton keys (`Audit`, `McpApprovals`) allow at most one open tab.

## Event propagation to the workspace

`TabManager::open` subscribes to each pane once and stores the `Subscription` per `DocumentId`. The callback translates `DocumentEvent` into `TabManagerEvent`; the workspace subscribes to the manager (`workspace/mod.rs`, around the `TabManagerEvent` match).

```mermaid
sequenceDiagram
    autonumber
    participant D as Document entity
    participant TM as TabManager
    participant W as Workspace
    D->>TM: DocumentEvent via PaneHandle.subscribe
    TM->>W: TabManagerEvent re-emitted
    alt DocumentRequestedFocus
        W->>W: focus handling
    else OpenInspector or CloseInspector
        W->>W: workspace inspector rail
    else RequestSqlPreview
        W->>W: SQL preview modal
    else ChartThisQuery, OpenReferencedRow, OpenEditorWithContent, RequestAddPanel, RequestSaveAsEditable, RequestOpenApprovals
        W->>W: open another document or picker
    else SchemaChanged
        W->>W: reload connection schema
    else SaveFinished or RequestClose
        W->>W: see close flow
    end
```

Not forwarded: `MetaChanged`, `ExecutionStarted`, `ExecutionFinished`, `DataSourceChanged` fall into the `_ => {}` arm in `TabManager::open`. `MutationFinished` is also dropped there; its doc comment says it has no other consumer yet. Subscribers such as the tab bar chip may subscribe to the pane directly (the `DataSourceChanged` doc comment says so; not traced).

## Close with the unsaved-changes policy

Every close route (button, middle click, menu, batch, active-tab command) goes through `Workspace::close_tab`. States and guards are in [States](states.md#close-disposition-per-close-attempt).

```mermaid
sequenceDiagram
    autonumber
    actor U as User
    participant W as Workspace close_tab
    participant P as PaneHandle
    participant TM as TabManager
    participant M as Unsaved changes modal
    U->>W: close tab
    W->>P: commit_pending_input
    alt input not committed
        W-->>U: tab stays open
    else
        W->>TM: dirty_summaries
        alt dirty and no own close policy
            W->>M: open(entries)
            U->>M: Save / Don't save / Cancel
            alt Save
                M->>W: SaveSelected
                W->>P: apply_for_close or save_for_close
                P-->>W: DocumentEvent::RequestClose when write lands
                W->>W: close_tab again
            else Don't save
                M->>W: DiscardAll
                W->>TM: close via close_tab_now
            else Cancel
                M->>W: Cancelled, focus restored
            end
        else
            W->>P: resolve_close
            P-->>W: CloseNow, Deferred or KeepOpen
        end
    end
    W->>TM: close(id)
    TM->>P: flush_auto_save then on_close
    TM-->>W: Closed(id)
    W->>W: write_session_manifest
```

Details grounded in code:

- `close_tab_now` first runs `cleanup_empty_script`, which may delete an emptied script file only inside the managed scripts folder and only while the file still holds the bytes last loaded or written; verification and removal run on the background executor.
- `TabManager::close` itself does not ask anything; its doc comment says callers above it own that question.
- A failed save leaves the tab open: `SaveFinished { succeeded: false }` returns keyboard focus to the active tab.
- Quitting follows a parallel path (`actions/quit.rs`) that closes no tab, because closing rewrites the session manifest (module comment). See [States](states.md#quitdisposition-and-pendingquit).
- Closing the last tab hides the workspace inspector and, if focus was on the document, moves it to the sidebar (`TabManagerEvent::Closed` arm).

## Open questions

- Behaviour of `TabPlacement::NewTab` with an existing match: TBD (owner: TBD).
- Failure path when `into_pane` or document construction fails: constructors were not traced; TBD (owner: TBD).
