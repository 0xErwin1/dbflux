//! The read check a chart passes before every run.
//!
//! A chart re-runs its query on open, on manual refresh, on an interval and on
//! a time-range change, with nobody looking at the text. So the text that is
//! about to be sent must be one statement that only reads, whatever the
//! profile allows for the editor's Run.

use dbflux_core::{
    ExecutionClassification, LanguageService, QueryLanguage, SqlSplitOptions,
    classify_query_for_language_with_service,
};

/// Why a chart refuses to run its query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChartQueryRefusal {
    SeveralStatements(usize),
    NotARead,
}

impl ChartQueryRefusal {
    pub(super) fn message(self) -> String {
        match self {
            Self::SeveralStatements(count) => {
                dbflux_i18n::t!("document.chart.error.several_statements", count = count)
            }
            Self::NotARead => dbflux_i18n::t!("document.chart.error.not_a_read"),
        }
    }
}

/// `None` when `text` may run: empty (the source runs through its execution
/// context, not through text), or a single statement classified as a read or
/// metadata query by the connection's own language service.
pub(super) fn refusal(
    language: &QueryLanguage,
    options: SqlSplitOptions,
    service: Option<&dyn LanguageService>,
    text: &str,
) -> Option<ChartQueryRefusal> {
    if text.trim().is_empty() {
        return None;
    }

    let count = language.statement_count_with(text, options);
    if count > 1 {
        return Some(ChartQueryRefusal::SeveralStatements(count));
    }

    match classify_query_for_language_with_service(language, text, service) {
        ExecutionClassification::Read | ExecutionClassification::Metadata => None,
        _ => Some(ChartQueryRefusal::NotARead),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chart_document::ChartDocument;
    use crate::keyboard_test_support::{connected_app_state, host_document, init_keyboard_runtime};
    use dbflux_core::{ColumnKind, ColumnMeta, DbKind, QueryResult, Value};
    use dbflux_test_support::FakeDriver;
    use gpui::{AppContext as _, TestAppContext};
    use std::time::Duration;

    fn rows() -> QueryResult {
        let column = |name: &str, kind| ColumnMeta {
            name: name.to_string(),
            type_name: String::new(),
            kind,
            nullable: true,
            is_primary_key: false,
        };

        QueryResult::table(
            vec![
                column("ts", ColumnKind::Timestamp),
                column("v", ColumnKind::Float),
            ],
            vec![vec![Value::Int(0), Value::Float(1.0)]],
            None,
            Duration::ZERO,
        )
    }

    /// Opens a chart on `query` (which runs on its first render) and returns
    /// the SQL the driver received and whether the chart shows its error state.
    fn open_chart(cx: &mut TestAppContext, query: &str) -> (Vec<String>, bool) {
        init_keyboard_runtime(cx);
        let driver = FakeDriver::new(DbKind::SQLite).with_default_result(rows());
        let (app_state, profile_id) = connected_app_state(cx, &driver, "shop");
        let query = query.to_string();

        let (host, window) = host_document(
            cx,
            move |window, cx| {
                cx.new(|cx| ChartDocument::new(Some(profile_id), query, app_state, window, cx))
            },
            |chart, _| chart.active_context(),
            ChartDocument::dispatch_command,
        );
        window.run_until_parked();

        let chart = window.update(|_, cx| host.read(cx).document.clone());
        let errored = window.update(|_, cx| chart.read(cx).is_in_error_state());
        let sent = driver
            .stats()
            .executed_requests
            .into_iter()
            .map(|request| request.sql)
            .collect();

        (sent, errored)
    }

    #[gpui::test]
    fn opening_a_chart_on_a_write_sends_nothing(cx: &mut TestAppContext) {
        let (sent, errored) = open_chart(cx, "DELETE FROM t WHERE id = 2");

        assert!(sent.is_empty(), "sent: {sent:?}");
        assert!(errored);
    }

    #[gpui::test]
    fn opening_a_chart_on_several_statements_sends_nothing(cx: &mut TestAppContext) {
        let (sent, errored) = open_chart(cx, "SELECT ts, v FROM t; DELETE FROM t WHERE id = 1");

        assert!(sent.is_empty(), "sent: {sent:?}");
        assert!(errored);
    }

    #[gpui::test]
    fn opening_a_chart_on_a_select_runs_it_as_before(cx: &mut TestAppContext) {
        let (sent, errored) = open_chart(cx, "SELECT ts, v FROM t");

        assert!(!sent.is_empty(), "the chart ran nothing");
        assert!(
            sent.iter().all(|sql| sql == "SELECT ts, v FROM t"),
            "sent: {sent:?}"
        );
        assert!(!errored);
    }

    fn check(text: &str) -> Option<ChartQueryRefusal> {
        refusal(&QueryLanguage::Sql, SqlSplitOptions::default(), None, text)
    }

    #[test]
    fn a_plain_select_may_run() {
        assert_eq!(check("SELECT ts, v FROM t"), None);
    }

    #[test]
    fn a_write_is_refused() {
        assert_eq!(
            check("DELETE FROM t WHERE id = 2"),
            Some(ChartQueryRefusal::NotARead)
        );
    }

    #[test]
    fn several_statements_are_refused_even_when_the_first_reads() {
        assert_eq!(
            check("SELECT ts, v FROM t; DELETE FROM t WHERE id = 1"),
            Some(ChartQueryRefusal::SeveralStatements(2))
        );
    }

    #[test]
    fn a_second_read_is_refused_too() {
        assert_eq!(
            check("SELECT 1; SELECT 2"),
            Some(ChartQueryRefusal::SeveralStatements(2))
        );
    }

    #[test]
    fn text_that_is_empty_runs_through_its_source_context() {
        assert_eq!(check("  "), None);
    }

    #[test]
    fn the_refusal_messages_name_the_reason() {
        assert_eq!(
            ChartQueryRefusal::NotARead.message(),
            "A chart only runs statements that read data."
        );
        assert_eq!(
            ChartQueryRefusal::SeveralStatements(2).message(),
            "A chart runs one statement; this query has 2."
        );
    }
}
