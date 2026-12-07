---
title: Document system — states
owner: TBD
sources:
  - crates/dbflux_ui_document/src/types.rs
  - crates/dbflux_ui_document/src/pane.rs
  - crates/dbflux_ui_document/src/code/execution.rs
  - crates/dbflux_ui/src/ui/views/workspace/actions/documents.rs
  - crates/dbflux_ui/src/ui/views/workspace/actions/quit.rs
  - crates/dbflux_ui/src/ui/views/workspace/mod.rs
verified: 74c1b6547
status: current
---

# Document system — states

## DocumentState (per document)

`DocumentState` (`crates/dbflux_ui_document/src/types.rs`) has five values: `Clean` (default), `Modified`, `Executing`, `Loading`, `Error`. Each document type owns and sets its own value; the tab bar reads it through `DocumentMetaSnapshot.state`. The diagram shows `CodeDocument` only, from `code/execution.rs`; other documents use a subset (for example `ChartDocument` in `chart_document/mod.rs` uses `Clean`, `Executing`, `Error`; `InstanceInspectorDocument` uses `Loading`).

```mermaid
stateDiagram-v2
    [*] --> Clean
    Clean --> Executing: query or script starts
    Executing --> Clean: run finished or cancelled
    Executing --> Error: query failed or script_failure reported
    Error --> Executing: new run starts
    Error --> Clean: state reset (execution.rs:2435)
```

| From | To | Trigger | Guard | Code |
|---|---|---|---|---|
| Clean | Executing | run starts | — | `code/execution.rs:787`, `:2757` |
| Executing | Clean | active query task cancelled/cleared | task id equals `active_query_task` | `code/execution.rs:1234` |
| Executing | Error | driver error or `script_failure` in script result | — | `code/execution.rs:1757`, `:1773` |
| Error / any | Clean | reset sites | not analysed per case | `code/execution.rs:1327`, `:1575`, `:2435` |

## Findings

- `Modified` is never assigned in `dbflux_ui_document/src` outside tests (search for `DocumentState::Modified`). Dirtiness is instead reported by `PaneHandle::change_summary` (`Some` means pending changes) and read by `TabManager::dirty_summaries`. Whether `Modified` is dead or reserved: TBD (owner: TBD).
- Which `Error -> Clean` transition is user-visible versus incidental was not traced.

## Close disposition (per close attempt)

`CloseDisposition` (`crates/dbflux_ui_document/src/pane.rs`): `CloseNow`, `Deferred`, `KeepOpen`. `PaneHandle::resolve_close` returns `CloseNow` when the pane has no `resolve_close` closure. `Workspace::close_tab` maps it:

```mermaid
stateDiagram-v2
    [*] --> Requested
    Requested --> KeepOpenInput: commit_pending_input false
    Requested --> Asking: dirty and no own close policy
    Requested --> Resolving: otherwise
    Resolving --> Removed: CloseNow
    Resolving --> Pending: Deferred
    Resolving --> Stays: KeepOpen
    Pending --> Removed: DocumentEvent::RequestClose
    Asking --> Removed: Discard
    Asking --> Pending: Save or Apply
    Asking --> Stays: Cancel
    KeepOpenInput --> Stays
    Removed --> [*]
    Stays --> [*]
```

| From | To | Trigger | Guard | Code |
|---|---|---|---|---|
| Requested | KeepOpenInput | `commit_pending_input` returns false | — | `actions/documents.rs:Workspace::close_tab` |
| Requested | Asking | pane reports a change summary | `has_close_policy` is false | `actions/documents.rs:documents_requiring_close_confirmation`, `ask_before_closing` |
| Resolving | Removed / Pending / Stays | `resolve_close` result | — | `actions/documents.rs:close_tab` |
| Asking | Removed | `UnsavedChangesOutcome::DiscardAll` | — | `workspace/mod.rs` subscription, `close_tab_now` |
| Asking | Pending | `UnsavedChangesOutcome::SaveSelected` | `close_action()` picks `apply_for_close` or `save_for_close`; a false return counts as unsaveable and warns | `workspace/mod.rs` subscription |
| Pending | Removed | `TabManagerEvent::RequestClose` | — | `workspace/mod.rs` calls `close_tab` again |
| Asking | Stays | `UnsavedChangesOutcome::Cancelled` | — | `workspace/mod.rs` |

`CloseAction` (`dbflux_components/src/modals/unsaved_changes.rs`): `Save` writes the document's file; `Apply` runs a grid's staged edits. It is derived from whether `apply_for_close` is set (`PaneHandle::close_action`).

## QuitDisposition and PendingQuit

`QuitDisposition` (`pane.rs`): `Clean`, `SavedOnQuit`, `NeedsDecision`; panes without the closure count as `Clean`. Only `NeedsDecision` documents are listed in the quit prompt (`actions/quit.rs:documents_requiring_quit_confirmation`). The workspace tracks the prompt with `PendingQuit` (`workspace/mod.rs`):

```mermaid
stateDiagram-v2
    [*] --> Asking: prompt_unsaved_before_quit with entries
    [*] --> Proceed: no entry needs asking
    Asking --> Saving: SaveSelected, all saves started
    Asking --> Proceed: DiscardAll then continue_quit
    Asking --> Cancelled: Cancelled
    Saving --> Dropped: a save failed
    Saving --> Asking: re-check finds a document needing a decision
    Saving --> Proceed: all saves reported, nothing to ask
```

| From | To | Trigger | Code |
|---|---|---|---|
| Asking | Saving | user chose Save | `quit.rs:resolve_quit_prompt`, `save_before_quit` |
| Saving | next | each `SaveFinished` or `Closed` for a waited id | `quit.rs:leave_quit_wait` |
| Asking | Cancelled | user cancelled; tabs keep changes | `quit.rs:resolve_quit_prompt` |

The `Saving -> Asking` and `Saving -> Proceed` edges follow the module comment in `actions/quit.rs` ("checks every document again before the quit goes on"); the body of `leave_quit_wait` past the waiting-list check and `continue_quit` were not read in full.

## Open questions

- Is `DocumentState::Modified` intended to be used? TBD (owner: TBD).
- Full transition table of every document type's `DocumentState`: only `CodeDocument` was traced. TBD (owner: TBD).
