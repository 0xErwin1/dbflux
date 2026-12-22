use super::*;

impl Workspace {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn dispatch_query(
        &mut self,
        cmd: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<bool> {
        match cmd {
            Command::NewQueryTab => {
                self.new_query_tab(window, cx);
                Some(true)
            }
            Command::RunQuery => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::RunQuery, window, cx);
                });
                Some(true)
            }
            Command::RunQueryInNewTab => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::RunQueryInNewTab, window, cx);
                });
                Some(true)
            }
            Command::ExplainQuery => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ExplainQuery, window, cx);
                });
                Some(true)
            }
            Command::ToggleComment => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ToggleComment, window, cx);
                });
                Some(true)
            }
            Command::FormatQuery => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::FormatQuery, window, cx);
                });
                Some(true)
            }
            Command::InsertSnippet => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::InsertSnippet, window, cx);
                });
                Some(true)
            }
            Command::GoToQueryError => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::GoToQueryError, window, cx);
                });
                Some(true)
            }
            Command::ExportResults => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ExportResults, window, cx);
                });
                Some(true)
            }
            Command::ToggleEditor => {
                // Route to active document for layout toggle
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ToggleEditor, window, cx);
                });
                Some(true)
            }
            Command::ToggleResults => {
                // Route to active document for layout toggle
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ToggleResults, window, cx);
                });
                Some(true)
            }
            Command::ToggleResultsPosition => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ToggleResultsPosition, window, cx);
                });
                Some(true)
            }

            Command::CancelQuery => {
                // Route to active document
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::CancelQuery, window, cx);
                });
                Some(true)
            }

            Command::ToggleHistoryDropdown => {
                // Route to active document
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ToggleHistoryDropdown, window, cx);
                });
                Some(true)
            }

            Command::OpenSavedQueries => {
                // Route to active document
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::OpenSavedQueries, window, cx);
                });
                Some(true)
            }

            Command::SaveQuery => {
                // Route to active document
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::SaveQuery, window, cx);
                });
                Some(true)
            }

            Command::SaveFileAs => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::SaveFileAs, window, cx);
                });
                Some(true)
            }

            Command::ResultsNextPage => {
                // Route to active document
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ResultsNextPage, window, cx);
                });
                Some(true)
            }

            Command::ResultsPrevPage => {
                // Route to active document
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ResultsPrevPage, window, cx);
                });
                Some(true)
            }

            Command::ResultsCopyAsMarkdown => Some(
                self.tab_manager
                    .update(cx, |mgr, cx| mgr.dispatch_active(cmd, window, cx)),
            ),

            Command::ResultsAddRow
            | Command::ResultsCopyRow
            | Command::ResultsCopyCell
            | Command::ToggleRecordView
            | Command::CycleDocumentView
            | Command::CycleResultView
            | Command::ToggleValuePanel
            | Command::ToggleRowInspector
            | Command::FindSimilarRows
            | Command::ResultsSetDefault
            | Command::ToggleConsole => {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(cmd, window, cx);
                });
                Some(true)
            }

            // Row operations - handled via GPUI actions in DataTable
            Command::ResultsDeleteRow
            | Command::ResultsDuplicateRow
            | Command::ResultsSetNull
            | Command::ResultsToggleExpression => {
                log::debug!(
                    "Row operation {:?} handled via GPUI actions in Results context",
                    cmd
                );
                Some(false)
            }

            _ => None,
        }
    }
}
