//! Statement awareness of the code editor (AppByzEditor, IslEditor): the
//! statement gutter with a run marker per statement, the statement count in
//! the toolbar, and the statement caption above each result.
//!
//! Statements always come from the effective language's statement splitter
//! (`QueryLanguage::statement_ranges`), the same one that counts the
//! statements of a script before it runs. A language without a splitter
//! shows no gutter, no count and no caption.

use super::*;
use dbflux_components::tokens::{ChromeColors, EditorMetrics};
use gpui_base::input::{GutterStatementStyle, GutterStatements};
use std::ops::Range;

/// How many statements `query` holds, split by the rules of the connection
/// that will run it, so the count agrees with the statement under the cursor.
pub(super) fn script_statement_count(
    language: &QueryLanguage,
    options: SqlSplitOptions,
    query: &str,
) -> usize {
    language.statement_count_with(query, options)
}

/// The split options for a result's captions: those of the connection that
/// produced it (`origin`), else the document's own.
pub(super) fn caption_split_options(
    origin: Option<&dyn dbflux_core::SqlDialect>,
    fallback: SqlSplitOptions,
) -> SqlSplitOptions {
    origin.map_or(fallback, SqlSplitOptions::for_dialect)
}

/// Gutter colours and sizes from the active theme: line-2 markers, the tint
/// for the statement under the cursor, the byzantine bar.
fn gutter_style(theme: &gpui_component::theme::Theme) -> GutterStatementStyle {
    let tint = ChromeColors::tint(theme);

    GutterStatementStyle {
        marker_slot_width: EditorMetrics::GUTTER_MARKER_SLOT,
        marker_size: EditorMetrics::GUTTER_MARKER_SIZE,
        marker_icon_size: EditorMetrics::GUTTER_MARKER_ICON,
        bar_gap: EditorMetrics::GUTTER_BAR_GAP,
        bar_width: EditorMetrics::GUTTER_BAR_WIDTH,
        marker: theme.input,
        active_marker: tint,
        active_line_number: tint,
        bar: theme.primary,
        statement_fill: tint.opacity(EditorMetrics::STATEMENT_FILL_ALPHA),
        cursor_line_fill: tint.opacity(EditorMetrics::CURSOR_LINE_FILL_ALPHA),
    }
}

/// The range of `buffer` a run without a selection executes, or `None` to
/// run the whole buffer: for a language without a statement splitter, for a
/// single statement, and for a buffer with a compound block such as a
/// procedure body, whose inner statements the splitter cannot tell from
/// standalone ones.
pub(super) fn cursor_statement(
    language: &QueryLanguage,
    options: SqlSplitOptions,
    buffer: &str,
    cursor: usize,
) -> Option<Range<usize>> {
    let ranges = language.statement_ranges_with(buffer, options)?;

    if dbflux_core::contains_compound_block(buffer) {
        return None;
    }

    statement_at_cursor(&ranges, cursor)
}

/// The statement a run without a selection executes: the last one starting
/// at or before the cursor, so a cursor after its `;` or in the blank lines
/// below it still runs it, and the first one when the cursor is above every
/// statement. `None` for fewer than two statements, where the whole buffer
/// runs.
pub(super) fn statement_at_cursor(ranges: &[Range<usize>], cursor: usize) -> Option<Range<usize>> {
    if ranges.len() < 2 {
        return None;
    }

    ranges
        .iter()
        .rev()
        .find(|range| range.start <= cursor)
        .or(ranges.first())
        .cloned()
}

/// Whether `statement` only opens or ends a transaction: `BEGIN`,
/// `START TRANSACTION`, `COMMIT`, `END`, `ROLLBACK` or `ABORT`. Run alone out
/// of a script, such a statement leaves the work it brackets undone, or a
/// transaction open that the next run silently joins.
pub(super) fn is_transaction_boundary(statement: &str) -> bool {
    // Some databases end a line comment at a carriage return; either reading counts.
    reads_as_transaction_boundary(statement)
        || (statement.contains('\r')
            && reads_as_transaction_boundary(&statement.replace('\r', "\n")))
}

fn reads_as_transaction_boundary(statement: &str) -> bool {
    let statement = dbflux_core::strip_leading_comments(statement);
    // A trailing comment is not part of the statement: `ROLLBACK -- to start`
    // still ends the transaction.
    let statement = [statement.find("--"), statement.find("/*")]
        .into_iter()
        .flatten()
        .min()
        .and_then(|comment| statement.get(..comment))
        .unwrap_or(statement);

    let words: Vec<String> = statement
        .split(|character: char| character.is_whitespace() || character == ';')
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_uppercase)
        .collect();

    let Some(first) = words.first() else {
        return false;
    };
    let rest = words.get(1..).unwrap_or_default();

    match first.as_str() {
        "BEGIN" | "END" | "ABORT" => true,
        "START" => rest.first().is_some_and(|word| word == "TRANSACTION"),
        // `COMMIT PREPARED` ends a prepared transaction, not the session's.
        "COMMIT" => rest.first().is_none_or(|word| word != "PREPARED"),
        // `ROLLBACK TO` returns to a savepoint and keeps the transaction open.
        "ROLLBACK" => {
            rest.first().is_none_or(|word| word != "PREPARED")
                && !rest.iter().any(|word| word == "TO")
        }
        _ => false,
    }
}

/// Whether the transaction-boundary confirmation offers to run the whole
/// script: not on a driver that cannot run a batch.
pub(super) fn guard_offers_script(capabilities: Option<dbflux_core::DriverCapabilities>) -> bool {
    capabilities.is_none_or(|capabilities| {
        capabilities.contains(dbflux_core::DriverCapabilities::MULTI_STATEMENT)
    })
}

/// The context bar's run summary (IslEditor): the statement count
/// ("3 statements"), `None` when it is unknown. The run time is not repeated
/// here: the status bar shows it next to the query it belongs to.
pub(super) fn run_summary_label(statement_count: Option<usize>) -> Option<String> {
    statement_count.map(|count| {
        if count == 1 {
            dbflux_i18n::t!("document.code.toolbar.statements.one", count = count)
        } else {
            dbflux_i18n::t!("document.code.toolbar.statements.many", count = count)
        }
    })
}

/// One-based line of byte `offset` in `text`.
pub(super) fn line_at(text: &str, offset: usize) -> usize {
    text.get(..offset)
        .map_or(0, |prefix| prefix.matches('\n').count())
        + 1
}

/// Offset of the first executable token of `range`, past its leading
/// comments, or the range start when nothing but comments is there.
fn marker_offset(buffer: &str, range: &Range<usize>) -> usize {
    let Some(segment) = buffer.get(range.clone()) else {
        return range.start;
    };

    match first_token_offset(segment) {
        Some(offset) => range.start + offset,
        None => range.start,
    }
}

/// Offset in `segment` of the first byte that is not whitespace or part of a
/// `--` line comment or a `/* */` block comment, `None` when there is none
/// (only comments, or an unterminated block comment). Block comments nest,
/// as the statement splitter counts them.
fn first_token_offset(segment: &str) -> Option<usize> {
    let bytes = segment.as_bytes();
    let mut index = 0;

    while let Some(rest) = bytes.get(index..).filter(|rest| !rest.is_empty()) {
        if rest.starts_with(b"--") {
            index += rest.iter().position(|&byte| byte == b'\n')?;
        } else if rest.starts_with(b"/*") {
            index += block_comment_len(rest)?;
        } else if rest.first().is_some_and(u8::is_ascii_whitespace) {
            index += 1;
        } else {
            return Some(index);
        }
    }

    None
}

/// Length of the nested block comment at the start of `rest`, `None` when
/// it is never closed.
fn block_comment_len(rest: &[u8]) -> Option<usize> {
    let mut depth = 0usize;
    let mut index = 0;

    while index < rest.len() {
        let pair = rest.get(index..index + 2);

        if pair == Some(b"/*") {
            depth += 1;
            index += 2;
        } else if pair == Some(b"*/") {
            depth -= 1;
            index += 2;
            if depth == 0 {
                return Some(index);
            }
        } else {
            index += 1;
        }
    }

    None
}

/// Caption of one statement: its lines in the buffer and the tables it
/// reads or writes, "Statement L7–16 · orders, customers".
fn statement_caption(buffer: &str, range: Range<usize>) -> Option<String> {
    let statement = buffer.get(range.clone())?;

    let first_line = line_at(buffer, marker_offset(buffer, &range));
    let last_line = line_at(buffer, range.end);

    let mut tables: Vec<String> = Vec::new();
    for reference in dbflux_core::extract_referenced_tables(statement) {
        if !tables.contains(&reference.table) {
            tables.push(reference.table);
        }
    }

    let lines = dbflux_i18n::t!(
        "document.code.result.statement_lines",
        start = first_line,
        end = last_line
    );

    if tables.is_empty() {
        Some(lines)
    } else {
        Some(format!("{lines} · {}", tables.join(", ")))
    }
}

/// Captions for the `set_count` result sets that running `query` produced,
/// in result order.
///
/// `query` is located in `buffer` at `origin` when it still starts there,
/// otherwise at its first occurrence. Its statements pair with the result
/// sets one to one; when the counts differ (a statement that returns no set,
/// a driver that merges them) no set gets a caption, since any pairing would
/// be a guess.
pub(super) fn result_statement_captions(
    language: &QueryLanguage,
    options: SqlSplitOptions,
    buffer: &str,
    query: &str,
    origin: Option<usize>,
    set_count: usize,
) -> Vec<Option<String>> {
    let unnamed = vec![None; set_count];

    let query_start = origin
        .filter(|&start| {
            buffer
                .get(start..)
                .is_some_and(|tail| tail.starts_with(query))
        })
        .or_else(|| buffer.find(query));

    let Some(query_start) = query_start else {
        return unnamed;
    };

    let Some(ranges) = language.statement_ranges_with(query, options) else {
        return unnamed;
    };

    if ranges.len() != set_count {
        return unnamed;
    }

    ranges
        .into_iter()
        .map(|range| {
            statement_caption(
                buffer,
                (query_start + range.start)..(query_start + range.end),
            )
        })
        .collect()
}

impl CodeDocument {
    /// Number of statements in the buffer, or `None` for a language without
    /// a statement splitter.
    pub(super) fn statement_count(&self) -> Option<usize> {
        self.editor.statement_ranges.as_ref().map(Vec::len)
    }

    /// Re-splits the buffer into statements and reinstalls the gutter. Runs
    /// after every edit and whenever the effective language changes.
    pub(super) fn refresh_statements(&mut self, cx: &mut Context<Self>) {
        let text = self.editor.input_state.read(cx).value();
        let options = self.split_options(cx);
        self.editor.statements_context = Some(self.statements_context(options));
        let ranges = self
            .effective_language()
            .statement_ranges_with(&text, options);
        let marker_offsets = ranges.as_ref().map(|ranges| {
            ranges
                .iter()
                .map(|range| marker_offset(&text, range))
                .collect::<Vec<_>>()
        });

        let unchanged = ranges == self.editor.statement_ranges
            && marker_offsets == self.editor.marker_offsets
            && self.editor.gutter_style.is_some()
            && self.editor.gutter_shown == self.shows_statement_gutter();
        if unchanged {
            return;
        }

        self.editor.statement_ranges = ranges;
        self.editor.marker_offsets = marker_offsets;
        self.install_statement_gutter(cx);
    }

    /// Re-splits the buffer only when something other than its text that the
    /// split depends on changed. Edits re-split through `refresh_statements`
    /// themselves; this is for `AppStateChanged`, which reaches every open
    /// code tab often and would otherwise copy and split each whole buffer.
    pub(super) fn refresh_statements_if_context_changed(&mut self, cx: &mut Context<Self>) {
        let context = self.statements_context(self.split_options(cx));
        if self.editor.statements_context.as_ref() != Some(&context) {
            self.refresh_statements(cx);
        }
    }

    fn statements_context(&self, options: dbflux_core::SqlSplitOptions) -> StatementsContext {
        StatementsContext {
            language: self.effective_language().clone(),
            options,
            gutter_shown: self.shows_statement_gutter(),
        }
    }

    /// Reinstalls the gutter when the theme changed since it was installed,
    /// so its colours follow a palette switch.
    pub(super) fn sync_statement_gutter_style(&mut self, cx: &mut Context<Self>) {
        let current = gutter_style(cx.theme());

        if self
            .editor
            .gutter_style
            .is_some_and(|style| style != current)
        {
            self.install_statement_gutter(cx);
        }
    }

    /// The gutter shows for a query buffer the user can run; read-only
    /// buffers (routine definitions) and in-process scripts have none.
    fn shows_statement_gutter(&self) -> bool {
        !self.read_only && self.supports_connection_context()
    }

    fn install_statement_gutter(&mut self, cx: &mut Context<Self>) {
        let style = gutter_style(cx.theme());
        let shown = self.shows_statement_gutter();
        self.editor.gutter_style = Some(style);
        self.editor.gutter_shown = shown;

        let document = cx.entity().downgrade();

        let gutter = self
            .editor
            .statement_ranges
            .clone()
            .zip(self.editor.marker_offsets.clone())
            .filter(|_| shown)
            .map(|(ranges, marker_offsets)| GutterStatements {
                marker_offsets,
                ranges,
                style,
                on_run: Rc::new(move |range, window, cx| {
                    let updated = document.update(cx, |document, cx| {
                        document.run_statement(range, window, cx);
                    });

                    if let Err(error) = updated {
                        log::debug!("code document released before its statement ran: {error}");
                    }
                }),
            });

        self.editor
            .input_state
            .update(cx, |state, cx| state.set_gutter_statements(gutter, cx));
    }

    /// Runs the statement at `range` of the buffer, as its gutter marker
    /// does.
    pub(super) fn run_statement(
        &mut self,
        range: Range<usize>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.read_only || self.state == DocumentState::Executing {
            return;
        }

        let text = self.editor.input_state.read(cx).value();
        let Some(statement) = text.get(range.clone()) else {
            return;
        };

        let statement = statement.to_string();
        self.execution.query_origin = Some(range.start);
        self.run_query_text(super::ExecutionOrigin::User, statement, false, window, cx);
    }
}

#[cfg(test)]
mod tests {
    use super::{caption_split_options, script_statement_count};
    use super::{
        cursor_statement, guard_offers_script, is_transaction_boundary, marker_offset,
        result_statement_captions, run_summary_label, statement_at_cursor,
    };
    use dbflux_core::{QueryLanguage, SqlSplitOptions};

    #[test]
    fn a_carriage_return_ending_a_comment_keeps_the_boundary_confirmation() {
        assert!(is_transaction_boundary("-- c\rCOMMIT"));
        assert!(is_transaction_boundary("-- c\r; ROLLBACK"));
    }

    #[test]
    fn a_script_is_counted_by_the_connection_dialect() {
        let plain = SqlSplitOptions {
            string_backslash_escapes: false,
        };

        assert_eq!(
            script_statement_count(&QueryLanguage::Sql, plain, "SELECT 'C:\\'; COMMIT;"),
            2
        );
        assert_eq!(
            script_statement_count(
                &QueryLanguage::Sql,
                Default::default(),
                "SELECT 'C:\\'; COMMIT;"
            ),
            1,
            "without a dialect the backslash still escapes the quote"
        );
    }

    #[test]
    fn captions_split_by_the_dialect_of_the_connection_that_ran_the_query() {
        let escaping = SqlSplitOptions {
            string_backslash_escapes: true,
        };
        let plain = SqlSplitOptions {
            string_backslash_escapes: false,
        };

        // The origin speaks plain strings; the document has since moved to a
        // connection that escapes with backslashes.
        assert_eq!(
            caption_split_options(Some(&dbflux_core::DefaultSqlDialect), escaping),
            plain
        );
        assert_eq!(caption_split_options(None, escaping), escaping);
    }

    #[test]
    fn statements_that_open_or_end_a_transaction_are_boundaries() {
        for statement in [
            "BEGIN",
            "begin transaction",
            "BEGIN WORK",
            "BEGIN TRAN",
            "START TRANSACTION",
            "start transaction isolation level serializable",
            "COMMIT",
            "commit work",
            "END",
            "ROLLBACK",
            "ABORT",
            "COMMIT;",
            "-- Must return one row.\nCOMMIT",
            "/* close */ ROLLBACK",
            "ROLLBACK -- go to start",
            "COMMIT /* to disk */",
        ] {
            assert!(
                is_transaction_boundary(statement),
                "{statement:?} opens or ends a transaction"
            );
        }
    }

    #[test]
    fn the_script_is_offered_unless_the_driver_cannot_run_one() {
        use dbflux_core::DriverCapabilities;

        assert!(
            guard_offers_script(None),
            "nothing runs without a connection"
        );
        assert!(guard_offers_script(Some(
            DriverCapabilities::MULTI_STATEMENT
        )));
        assert!(!guard_offers_script(Some(DriverCapabilities::empty())));
    }

    #[test]
    fn other_statements_are_not_transaction_boundaries() {
        for statement in [
            "SELECT 1",
            "UPDATE device SET is_linked = false",
            "ROLLBACK TO SAVEPOINT before_update",
            "ROLLBACK TO before_update",
            "SAVEPOINT before_update",
            "RELEASE SAVEPOINT before_update",
            "START REPLICATION",
            "COMMIT PREPARED 'checkout'",
            "ROLLBACK PREPARED 'checkout'",
            "COMMITTED_AT",
            "-- COMMIT\nSELECT 1",
            "",
        ] {
            assert!(
                !is_transaction_boundary(statement),
                "{statement:?} is not a transaction boundary"
            );
        }
    }

    const BUFFER: &str = "SELECT count(*) FROM orders;\n\nSELECT c.country,\n       o.total\nFROM orders o\nJOIN customers c ON c.id = o.customer_id;\n";

    fn statement_under(buffer: &str, cursor: usize) -> Option<&str> {
        let ranges = QueryLanguage::Sql.statement_ranges(buffer)?;
        statement_at_cursor(&ranges, cursor).map(|range| &buffer[range])
    }

    #[test]
    fn the_run_target_splits_by_the_connection_dialect() {
        let buffer = "SELECT 'C:\\';\nSELECT 2;";
        let second = buffer.find("SELECT 2").expect("second statement");
        let plain = SqlSplitOptions {
            string_backslash_escapes: false,
        };

        assert_eq!(
            cursor_statement(&QueryLanguage::Sql, plain, buffer, second)
                .map(|range| &buffer[range]),
            Some("SELECT 2")
        );
        assert_eq!(
            cursor_statement(&QueryLanguage::Sql, Default::default(), buffer, second),
            None,
            "without a dialect the backslash still escapes the quote"
        );
    }

    #[test]
    fn statement_at_cursor_picks_the_statement_the_cursor_is_in() {
        let second = BUFFER.find("FROM orders o").expect("second statement");
        assert_eq!(
            statement_under(BUFFER, second),
            Some(
                "SELECT c.country,\n       o.total\nFROM orders o\nJOIN customers c ON c.id = o.customer_id"
            )
        );
        assert_eq!(
            statement_under(BUFFER, 3),
            Some("SELECT count(*) FROM orders")
        );
    }

    #[test]
    fn statement_at_cursor_after_a_statement_runs_that_statement() {
        let after_semicolon = BUFFER.find(';').expect("first terminator") + 1;
        assert_eq!(
            statement_under(BUFFER, after_semicolon),
            Some("SELECT count(*) FROM orders")
        );
        assert_eq!(
            statement_under(BUFFER, after_semicolon + 1),
            Some("SELECT count(*) FROM orders")
        );
        assert!(
            statement_under(BUFFER, BUFFER.len())
                .is_some_and(|statement| statement.starts_with("SELECT c.country"))
        );
    }

    #[test]
    fn a_buffer_with_a_procedure_body_runs_whole() {
        let buffer = "CREATE PROCEDURE purge_logs()\nBEGIN\n  DELETE FROM logs WHERE created_at < NOW() - INTERVAL 30 DAY;\n  INSERT INTO audit (action) VALUES ('purge');\nEND;\nSELECT 1;";
        let on_delete = buffer.find("DELETE").expect("delete line");

        assert_eq!(
            cursor_statement(&QueryLanguage::Sql, Default::default(), buffer, on_delete),
            None
        );

        let transaction = "BEGIN;\nDELETE FROM logs;\nCOMMIT;";
        let on_delete = transaction.find("DELETE").expect("delete line");
        let range = cursor_statement(
            &QueryLanguage::Sql,
            Default::default(),
            transaction,
            on_delete,
        )
        .expect("a transaction is not a compound block");
        assert_eq!(&transaction[range], "DELETE FROM logs");
    }

    #[test]
    fn statement_at_cursor_above_every_statement_runs_the_first() {
        let buffer = "\n\nSELECT 1;\nSELECT 2;";
        assert_eq!(statement_under(buffer, 0), Some("SELECT 1"));
    }

    #[test]
    fn statement_at_cursor_leaves_a_single_statement_to_the_whole_buffer_run() {
        assert_eq!(statement_under("SELECT 1;", 2), None);
        assert_eq!(statement_under("", 0), None);
    }

    #[test]
    fn run_summary_shows_only_the_statement_count() {
        assert_eq!(run_summary_label(Some(3)).as_deref(), Some("3 statements"));
        assert_eq!(run_summary_label(Some(1)).as_deref(), Some("1 statement"));
        assert_eq!(run_summary_label(None), None);
    }

    #[test]
    fn a_single_statement_run_names_its_lines_and_tables() {
        let query = "SELECT c.country,\n       o.total\nFROM orders o\nJOIN customers c ON c.id = o.customer_id";
        let origin = BUFFER.find("SELECT c.country");

        let captions = result_statement_captions(
            &QueryLanguage::Sql,
            Default::default(),
            BUFFER,
            query,
            origin,
            1,
        );

        assert_eq!(
            captions,
            vec![Some("Statement L3–6 · orders, customers".to_string())]
        );
    }

    #[test]
    fn a_whole_buffer_run_pairs_statements_with_result_sets() {
        let captions = result_statement_captions(
            &QueryLanguage::Sql,
            Default::default(),
            BUFFER,
            BUFFER,
            Some(0),
            2,
        );

        assert_eq!(
            captions,
            vec![
                Some("Statement L1–1 · orders".to_string()),
                Some("Statement L3–6 · orders, customers".to_string()),
            ]
        );
    }

    #[test]
    fn a_caption_starts_at_the_first_sql_line_after_leading_comments() {
        let buffer = "-- totals\n/* per\n   order */\nSELECT total\nFROM orders";

        let captions = result_statement_captions(
            &QueryLanguage::Sql,
            Default::default(),
            buffer,
            buffer,
            Some(0),
            1,
        );

        assert_eq!(captions, vec![Some("Statement L4–5 · orders".to_string())]);
    }

    const NESTED: &str = "/* outer\n/* inner */\nouter */\nSELECT 1;";

    #[test]
    fn a_nested_block_comment_keeps_the_marker_on_the_sql_line() {
        let ranges = QueryLanguage::Sql
            .statement_ranges(NESTED)
            .expect("SQL has a splitter");
        let range = ranges.first().expect("one statement");

        assert_eq!(Some(marker_offset(NESTED, range)), NESTED.find("SELECT 1"));
    }

    #[test]
    fn a_nested_block_comment_keeps_the_caption_on_the_sql_line() {
        let captions = result_statement_captions(
            &QueryLanguage::Sql,
            Default::default(),
            NESTED,
            NESTED,
            Some(0),
            1,
        );

        assert_eq!(captions, vec![Some("Statement L4–4".to_string())]);
    }

    #[test]
    fn the_marker_skips_flat_comments_and_stays_put_without_sql() {
        let buffer = "-- a\n/* b */\n  SELECT 1";
        let range = 0..buffer.len();
        assert_eq!(Some(marker_offset(buffer, &range)), buffer.find("SELECT"));

        let only_comments = "-- a\n/* b */";
        assert_eq!(marker_offset(only_comments, &(0..only_comments.len())), 0);

        let unterminated = "SELECT 1;\n/* open";
        let range = 10..unterminated.len();
        assert_eq!(marker_offset(unterminated, &range), 10);
    }

    #[test]
    fn mismatched_counts_leave_every_result_unnamed() {
        let captions = result_statement_captions(
            &QueryLanguage::Sql,
            Default::default(),
            BUFFER,
            BUFFER,
            Some(0),
            1,
        );

        assert_eq!(captions, vec![None]);
    }

    #[test]
    fn a_language_without_a_splitter_gets_no_caption() {
        let query = "db.orders.find()";

        let captions = result_statement_captions(
            &QueryLanguage::MongoQuery,
            Default::default(),
            query,
            query,
            Some(0),
            1,
        );

        assert_eq!(captions, vec![None]);
    }

    #[test]
    fn a_stale_origin_falls_back_to_the_first_occurrence() {
        let query = "SELECT count(*) FROM orders";

        let captions = result_statement_captions(
            &QueryLanguage::Sql,
            Default::default(),
            BUFFER,
            query,
            Some(40),
            1,
        );

        assert_eq!(captions, vec![Some("Statement L1–1 · orders".to_string())]);
    }
}

#[cfg(test)]
mod gutter_tests {
    // Explicit imports rather than the parent glob: combining `use super::*`
    // with `#[gpui::test]` sends the gpui_macros expansion into unbounded
    // recursion.
    use crate::code::CodeDocument;
    use dbflux_components::theme;
    use dbflux_components::tokens::EditorMetrics;
    use dbflux_core::{QueryLanguage, SqlSplitOptions};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::modals::test_host::host_modal;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{AppContext as _, Entity, Modifiers, TestAppContext, VisualTestContext, point};

    const SCRIPT: &str = "SELECT 1;\n\nSELECT name\nFROM people;\n";

    /// A SQL editor with no connection holding `SCRIPT`. Running anything in
    /// it ends in the "no active connection" toast, which tells a run apart.
    fn open_editor(
        cx: &mut TestAppContext,
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &mut VisualTestContext,
    ) {
        open_editor_with(cx, SCRIPT)
    }

    fn open_editor_with<'a>(
        cx: &'a mut TestAppContext,
        script: &'static str,
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &'a mut VisualTestContext,
    ) {
        cx.update(theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let toasts = cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host: host.clone() });
            host
        });
        let app_state = cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("in-memory storage"),
            )
            .expect("app state")
        });

        let (document, _outside, window) = host_modal(cx, move |window, cx| {
            CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx)
        });

        window.update(|window, cx| {
            document.update(cx, |document, cx| document.set_content(script, window, cx));
        });
        window.run_until_parked();

        (document, toasts, window)
    }

    fn ran_a_query(window: &mut VisualTestContext, toasts: &Entity<ToastHost>) -> bool {
        let expected = dbflux_i18n::t!("document.code.execution.toast.no_active_connection");
        window.update(|_, cx| toasts.read(cx).last_toast_title()) == Some(expected)
    }

    #[gpui::test]
    fn every_statement_gets_a_run_marker(cx: &mut TestAppContext) {
        let (document, _toasts, window) = open_editor(cx);

        window.update(|_, cx| {
            let document = document.read(cx);
            let editor = document.editor.input_state.read(cx);
            let gutter = editor
                .gutter_statements()
                .expect("a SQL buffer carries the statement gutter");

            let statements: Vec<&str> = gutter
                .ranges
                .iter()
                .filter_map(|range| SCRIPT.get(range.clone()))
                .collect();
            assert_eq!(statements, vec!["SELECT 1", "SELECT name\nFROM people"]);
            assert_eq!(document.statement_count(), Some(2));
            assert_eq!(
                editor.line_height(),
                Some(dbflux_components::fonts::editor_line_height(cx)),
                "code rows follow the editor line height (22 px at the default size)"
            );
        });
    }

    #[gpui::test]
    fn the_statement_under_the_cursor_is_the_active_one(cx: &mut TestAppContext) {
        let (document, _toasts, window) = open_editor(cx);

        window.update(|_, cx| {
            let editor = document.read(cx).editor.input_state.read(cx);
            let gutter = editor.gutter_statements().expect("statement gutter");
            let text = editor.text();

            let inside_second = SCRIPT.find("FROM").expect("second statement");
            let after_first_separator = SCRIPT.find(';').expect("first separator") + 1;
            let blank_line = after_first_separator + 1;

            assert_eq!(
                gutter
                    .statement_at(text, inside_second)
                    .and_then(|range| SCRIPT.get(range)),
                Some("SELECT name\nFROM people")
            );
            assert_eq!(
                gutter
                    .statement_at(text, after_first_separator)
                    .and_then(|range| SCRIPT.get(range)),
                Some("SELECT 1"),
                "a cursor right after the `;` still belongs to its statement"
            );
            assert_eq!(gutter.statement_at(text, blank_line), None);
        });
    }

    #[gpui::test]
    fn clicking_a_run_marker_runs_its_statement(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_editor(cx);

        let (second_start, marker) = window.update(|_, cx| {
            let editor = document.read(cx).editor.input_state.read(cx);
            let gutter = editor.gutter_statements().expect("statement gutter");
            let second = gutter.ranges.get(1).cloned().expect("second statement");

            let line = editor
                .range_to_bounds(&(second.start..second.start))
                .expect("the second statement is laid out");
            let line_height = editor.line_height().expect("the editor is laid out");
            let gutter_left = editor.input_bounds().origin.x;

            (
                second.start,
                point(
                    gutter_left + EditorMetrics::GUTTER_MARKER_SLOT / 2.0,
                    line.origin.y + line_height / 2.0,
                ),
            )
        });

        window.simulate_click(marker, Modifiers::default());
        window.run_until_parked();

        assert!(ran_a_query(window, &toasts), "the marker ran a query");
        assert_eq!(
            window.update(|_, cx| document.read(cx).execution.query_origin),
            Some(second_start),
            "the marker ran the statement it stands beside"
        );
    }

    #[gpui::test]
    fn editing_a_comment_moves_the_marker_even_when_the_ranges_are_unchanged(
        cx: &mut TestAppContext,
    ) {
        let (document, _toasts, window) = open_editor_with(cx, "-- x\nSELECT   1;\nSELECT 2;");
        const EDITED: &str = "-- xxx\nSELECT 1;\nSELECT 2;";

        window.update(|window, cx| {
            document.update(cx, |document, cx| document.set_content(EDITED, window, cx));
        });
        window.run_until_parked();

        window.update(|_, cx| {
            let editor = document.read(cx).editor.input_state.read(cx);
            let gutter = editor.gutter_statements().expect("statement gutter");

            assert_eq!(gutter.marker_offset(0), EDITED.find("SELECT 1"));
        });
    }

    #[gpui::test]
    fn a_leading_comment_keeps_the_run_marker_on_the_first_sql_line(cx: &mut TestAppContext) {
        const COMMENTED: &str =
            "SELECT 1;\n\n-- every person\n/* by name */\nSELECT name\nFROM people;\n";
        let (document, toasts, window) = open_editor_with(cx, COMMENTED);

        let (second_start, marker) = window.update(|_, cx| {
            let editor = document.read(cx).editor.input_state.read(cx);
            let gutter = editor.gutter_statements().expect("statement gutter");
            let second = gutter.ranges.get(1).cloned().expect("second statement");
            let marker_offset = gutter.marker_offset(1).expect("second marker");

            assert_eq!(
                COMMENTED.get(second.clone()),
                Some("-- every person\n/* by name */\nSELECT name\nFROM people"),
                "the statement still runs with its comments"
            );
            assert_eq!(Some(marker_offset), COMMENTED.find("SELECT name"));

            let line = editor
                .range_to_bounds(&(marker_offset..marker_offset))
                .expect("the marker line is laid out");
            let line_height = editor.line_height().expect("the editor is laid out");
            let gutter_left = editor.input_bounds().origin.x;

            (
                second.start,
                point(
                    gutter_left + EditorMetrics::GUTTER_MARKER_SLOT / 2.0,
                    line.origin.y + line_height / 2.0,
                ),
            )
        });

        window.simulate_click(marker, Modifiers::default());
        window.run_until_parked();

        assert!(
            ran_a_query(window, &toasts),
            "the marker beside the SQL line ran a query"
        );
        assert_eq!(
            window.update(|_, cx| document.read(cx).execution.query_origin),
            Some(second_start),
            "the marker ran the statement it stands beside"
        );
    }

    #[gpui::test]
    fn a_language_without_a_splitter_has_no_gutter(cx: &mut TestAppContext) {
        cx.update(theme::init);
        let app_state = cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("in-memory storage"),
            )
            .expect("app state")
        });

        let (document, _outside, window) = host_modal(cx, move |window, cx| {
            CodeDocument::new_with_language(app_state, None, QueryLanguage::MongoQuery, window, cx)
        });

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.set_content("db.people.find()", window, cx)
            });
        });
        window.run_until_parked();

        window.update(|_, cx| {
            let document = document.read(cx);
            assert!(
                document
                    .editor
                    .input_state
                    .read(cx)
                    .gutter_statements()
                    .is_none()
            );
            assert_eq!(document.statement_count(), None);
        });
    }
}

#[cfg(test)]
mod transaction_guard_tests {
    // Explicit imports rather than the parent glob: combining `use super::*`
    // with `#[gpui::test]` sends the gpui_macros expansion into unbounded
    // recursion.
    use crate::code::CodeDocument;
    use dbflux_components::controls::InputPosition;
    use dbflux_components::theme;
    use dbflux_core::{QueryLanguage, SqlSplitOptions};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::modals::test_host::host_modal;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};

    const SCRIPT: &str = "BEGIN;\n\nUPDATE device\nSET is_linked = false\nWHERE device_id = 'c0c72c29';\n\n-- Must return one row.\nSELECT device_id FROM device;\n\nCOMMIT;\n";

    /// A SQL editor with no connection holding `SCRIPT`, its cursor on the
    /// line `cursor_line` (zero-based). Running anything in it ends in the
    /// "no active connection" toast, which tells a run apart.
    fn open_editor(
        cx: &mut TestAppContext,
        cursor_line: u32,
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &mut VisualTestContext,
    ) {
        cx.update(theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let toasts = cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host: host.clone() });
            host
        });
        let app_state = cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("in-memory storage"),
            )
            .expect("app state")
        });

        let (document, _outside, window) = host_modal(cx, move |window, cx| {
            CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx)
        });

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.set_content(SCRIPT, window, cx);
                document.editor.input_state.update(cx, |state, cx| {
                    state.set_cursor_position(InputPosition::new(cursor_line, 0), window, cx);
                });
            });
        });
        window.run_until_parked();

        (document, toasts, window)
    }

    fn run(window: &mut VisualTestContext, document: &Entity<CodeDocument>) {
        window.update(|window, cx| {
            document.update(cx, |document, cx| document.run_query(window, cx));
        });
        window.run_until_parked();
    }

    fn ran_a_query(window: &mut VisualTestContext, toasts: &Entity<ToastHost>) -> bool {
        let expected = dbflux_i18n::t!("document.code.execution.toast.no_active_connection");
        window.update(|_, cx| toasts.read(cx).last_toast_title()) == Some(expected)
    }

    /// The transaction boundary the open confirmation offers to run alone,
    /// with its one-based line.
    fn guarded_statement(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
    ) -> Option<(String, usize)> {
        window.update(|_, cx| {
            let pending = document.read(cx).pending.script_confirm.as_ref()?;
            let statement = pending.cursor_statement.as_ref()?;
            Some((statement.text.clone(), statement.line))
        })
    }

    fn query_origin(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
    ) -> Option<usize> {
        window.update(|_, cx| document.read(cx).execution.query_origin)
    }

    const COMMIT_LINE: u32 = 9;

    #[gpui::test]
    fn a_commit_under_the_cursor_asks_before_running_alone(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_editor(cx, COMMIT_LINE);

        run(window, &document);

        assert_eq!(
            guarded_statement(window, &document),
            Some(("COMMIT".to_string(), 10))
        );
        assert_eq!(
            window.update(|_, cx| document
                .read(cx)
                .pending
                .script_confirm
                .as_ref()
                .map(|pending| pending.statement_count)),
            Some(4)
        );
        assert!(
            !ran_a_query(window, &toasts),
            "nothing runs before the answer"
        );
    }

    #[gpui::test]
    fn a_begin_under_the_cursor_asks_before_running_alone(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_editor(cx, 0);

        run(window, &document);

        assert_eq!(
            guarded_statement(window, &document),
            Some(("BEGIN".to_string(), 1))
        );
        assert!(!ran_a_query(window, &toasts));
    }

    #[gpui::test]
    fn confirming_runs_the_whole_script(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_editor(cx, COMMIT_LINE);
        run(window, &document);

        window.simulate_keystrokes("enter");

        assert!(guarded_statement(window, &document).is_none());
        assert!(ran_a_query(window, &toasts));
        assert_eq!(query_origin(window, &document), Some(0));
    }

    #[gpui::test]
    fn the_statement_option_runs_only_the_boundary(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_editor(cx, COMMIT_LINE);
        run(window, &document);
        assert!(guarded_statement(window, &document).is_some());

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.confirm_cursor_statement(window, cx)
            });
        });
        window.run_until_parked();

        assert!(guarded_statement(window, &document).is_none());
        assert!(ran_a_query(window, &toasts));
        assert_eq!(
            query_origin(window, &document),
            Some(SCRIPT.find("COMMIT").expect("COMMIT in the script"))
        );
    }

    #[gpui::test]
    fn without_batch_support_enter_runs_only_the_boundary(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_editor(cx, COMMIT_LINE);
        run(window, &document);
        window.update(|_, cx| {
            document.update(cx, |document, _| {
                if let Some(statement) = document
                    .pending
                    .script_confirm
                    .as_mut()
                    .and_then(|pending| pending.cursor_statement.as_mut())
                {
                    statement.offers_script = false;
                }
            });
        });

        window.simulate_keystrokes("enter");

        assert!(guarded_statement(window, &document).is_none());
        assert!(ran_a_query(window, &toasts));
        assert_eq!(
            query_origin(window, &document),
            Some(SCRIPT.find("COMMIT").expect("COMMIT in the script")),
            "a driver without batches never receives the whole script"
        );
    }

    #[gpui::test]
    fn escape_runs_nothing(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_editor(cx, COMMIT_LINE);
        run(window, &document);

        window.simulate_keystrokes("escape");

        assert!(guarded_statement(window, &document).is_none());
        assert!(!ran_a_query(window, &toasts));
    }

    #[gpui::test]
    fn any_other_statement_under_the_cursor_runs_without_asking(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_editor(cx, 3);

        run(window, &document);

        assert!(window.update(|_, cx| document.read(cx).pending.script_confirm.is_none()));
        assert!(ran_a_query(window, &toasts));
        assert_eq!(
            query_origin(window, &document),
            Some(SCRIPT.find("UPDATE").expect("UPDATE in the script"))
        );
    }
}
