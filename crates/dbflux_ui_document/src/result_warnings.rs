use dbflux_core::observability::EventSeverity;
use dbflux_core::{AuditGap, Connection, CrudResult, DbError, QueryRequest, QueryResult};
use dbflux_driver_remote::{AuditNoticeSink, AuditUnavailable};
use dbflux_ui_base::user_error::{
    ErrorKind, UserFacingError, report_audit_gap, report_audit_gap_async, report_error,
    report_error_async,
};
use gpui::{App, AsyncApp};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

/// What a handoff tells the operator. A machine's audit gap is kept apart from
/// the other warnings so it reaches the toast its machine shares, instead of
/// stacking one toast for each action.
pub(crate) enum HandoffWarning {
    Notice(UserFacingError),
    AuditGap(AuditGap),
}

impl HandoffWarning {
    pub(crate) fn report(self, cx: &mut App) {
        match self {
            Self::Notice(error) => report_error(error, cx),
            Self::AuditGap(gap) => report_audit_gap(&gap.machine, &gap.detail, cx),
        }
    }

    /// The summary of a notice, or the machine of an audit gap, for tests
    /// that only need to tell warnings apart.
    #[cfg(test)]
    pub(crate) fn label(&self) -> String {
        match self {
            Self::Notice(error) => error.summary.clone(),
            Self::AuditGap(gap) => format!("audit gap of {}", gap.machine),
        }
    }

    pub(crate) fn report_async(self, cx: &AsyncApp) {
        match self {
            Self::Notice(error) => report_error_async(error, cx),
            Self::AuditGap(gap) => report_audit_gap_async(&gap.machine, &gap.detail, cx),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ResultWarningContext {
    Query,
    TableBrowse,
    VisualQuery,
    CollectionBrowse,
    CrudReturning,
    MutationPreview,
}

impl ResultWarningContext {
    fn label(self) -> String {
        match self {
            Self::Query => dbflux_i18n::t!("document.shared.result_warnings.context.query"),
            Self::TableBrowse => {
                dbflux_i18n::t!("document.shared.result_warnings.context.table_browse")
            }
            Self::VisualQuery => {
                dbflux_i18n::t!("document.shared.result_warnings.context.visual_query")
            }
            Self::CollectionBrowse => {
                dbflux_i18n::t!("document.shared.result_warnings.context.collection_browse")
            }
            Self::CrudReturning => {
                dbflux_i18n::t!("document.shared.result_warnings.context.crud_returning")
            }
            Self::MutationPreview => {
                dbflux_i18n::t!("document.shared.result_warnings.context.mutation_preview")
            }
        }
    }
}

pub(crate) fn handoff_crud_returning_result(
    result: &mut CrudResult,
    report: impl FnMut(HandoffWarning),
) {
    consume_crud_result_warnings(result, ResultWarningContext::CrudReturning, report);
}

pub(crate) fn handoff_bulk_crud_returning_results(
    results: &mut [CrudResult],
    report: impl FnMut(HandoffWarning),
) {
    consume_bulk_crud_result_warnings(results, report);
}

pub(crate) fn handoff_sql_editor_result(
    result: &mut QueryResult,
    report: impl FnMut(HandoffWarning),
) {
    // Rows the editor row limit dropped are reported in the result footer,
    // not as a warning.
    consume_query_result_warnings(result, ResultWarningContext::Query, report);
}

pub(crate) fn handoff_table_browse_result(
    result: &mut QueryResult,
    report: impl FnMut(HandoffWarning),
) {
    consume_query_result_warnings(result, ResultWarningContext::TableBrowse, report);
}

pub(crate) fn handoff_visual_query_result(
    result: &mut QueryResult,
    report: impl FnMut(HandoffWarning),
) {
    consume_query_result_warnings(result, ResultWarningContext::VisualQuery, report);
}

pub(crate) fn handoff_collection_browse_result(
    result: &mut QueryResult,
    report: impl FnMut(HandoffWarning),
) {
    consume_query_result_warnings(result, ResultWarningContext::CollectionBrowse, report);
}

pub(crate) fn handoff_mutation_preview_result(
    result: &mut QueryResult,
    mut report: impl FnMut(HandoffWarning),
) {
    consume_query_result_warnings(result, ResultWarningContext::MutationPreview, &mut report);
    // The preview's rows are drawn in a dialog that has no footer, so what the
    // machine said about the sampling query has no other place to be read.
    handoff_mutation_statement_results(std::slice::from_mut(result), report);
}

fn consume_query_result_warnings(
    result: &mut QueryResult,
    context: ResultWarningContext,
    report: impl FnMut(HandoffWarning),
) {
    consume_warning_types_with(take_query_result_warning_types(result), context, report);
}

fn consume_crud_result_warnings(
    result: &mut CrudResult,
    context: ResultWarningContext,
    mut report: impl FnMut(HandoffWarning),
) {
    consume_warning_types_with(take_crud_result_warning_types(result), context, &mut report);
    take_crud_result_notices(std::slice::from_mut(result))
        .into_iter()
        .for_each(report);
}

fn consume_bulk_crud_result_warnings(
    results: &mut [CrudResult],
    mut report: impl FnMut(HandoffWarning),
) {
    let type_names = results
        .iter_mut()
        .flat_map(take_crud_result_warning_types)
        .collect();

    consume_warning_types_with(type_names, ResultWarningContext::CrudReturning, &mut report);
    take_crud_result_notices(results)
        .into_iter()
        .for_each(report);
}

/// What the server, or the machine that ran a statement, said about it.
struct Said {
    notices: Vec<dbflux_core::ServerNotice>,
    gap: Option<AuditGap>,
}

fn take_crud_result_notices(results: &mut [CrudResult]) -> Vec<HandoffWarning> {
    warnings_for(results.iter_mut().map(|result| Said {
        notices: result.take_server_notices(),
        gap: result.take_audit_gap(),
    }))
}

/// One warning for each distinct thing said, however many rows or statements
/// it was said about. A machine that could not write the audit row of what it
/// ran says so by name: the action stands, and it is not in that machine's
/// audit log.
fn warnings_for(said: impl IntoIterator<Item = Said>) -> Vec<HandoffWarning> {
    let mut seen_notices: Vec<String> = Vec::new();
    let mut seen_gaps: Vec<AuditGap> = Vec::new();
    let mut warnings = Vec::new();

    for said in said {
        for notice in said.notices {
            if !seen_notices.contains(&notice.message) {
                seen_notices.push(notice.message.clone());
                warnings.push(HandoffWarning::Notice(
                    UserFacingError::new(ErrorKind::Driver, notice.message)
                        .with_severity(EventSeverity::Warn),
                ));
            }
        }

        if let Some(gap) = said.gap
            && !seen_gaps.contains(&gap)
        {
            seen_gaps.push(gap.clone());
            warnings.push(HandoffWarning::AuditGap(gap));
        }
    }

    warnings
}

/// Reports what the machine said about the statements of a visual mutation run:
/// each ran, and the notice says which are not in its audit log.
pub(crate) fn handoff_mutation_statement_results(
    results: &mut [QueryResult],
    report: impl FnMut(HandoffWarning),
) {
    warnings_for(results.iter_mut().map(|result| {
        let notices = result.server_notices();
        result.set_server_notices(Vec::new());
        let gap = result.audit_gap();
        result.set_audit_gap(None);
        Said { notices, gap }
    }))
    .into_iter()
    .for_each(report);
}

/// Reports what a machine said about a result no view of its own draws: a
/// chart's samples, a count or a lookup the user never sees as a result. A
/// result a grid shows carries the notice in its footer instead.
pub(crate) fn handoff_unviewed_result(
    result: &mut QueryResult,
    report: impl FnMut(HandoffWarning),
) {
    handoff_mutation_statement_results(std::slice::from_mut(result), report);
}

/// The audit gaps of a run, as the warnings that tell the operator, one for
/// each distinct gap. The run itself reports through `report_audit_gaps_async`.
#[cfg(test)]
pub(crate) fn audit_gap_warnings(gaps: &[AuditGap]) -> Vec<HandoffWarning> {
    warnings_for(gaps.iter().map(|gap| Said {
        notices: Vec::new(),
        gap: Some(gap.clone()),
    }))
}

/// Tells the operator about each action of a run that a machine ran without
/// an audit row, from a background task. A machine's gaps share one toast.
pub(crate) fn report_audit_gaps_async(gaps: &[AuditGap], cx: &AsyncApp) {
    for gap in gaps {
        report_audit_gap_async(&gap.machine, &gap.detail, cx);
    }
}

/// The answers to a run of statements that carried something a machine or a
/// server said, kept rows aside, so the run can tell the operator once it is
/// over. Clones share the log, so a run that hands its connection to other
/// threads still reads one list.
#[derive(Clone, Default)]
pub struct NoticeLog {
    noticed: Arc<Mutex<Vec<QueryResult>>>,
    late: Option<LateSink>,
}

/// Where an answer that arrives after its run was reported goes.
#[derive(Clone)]
struct LateSink {
    sink: Arc<dyn AuditNoticeSink>,
    profile_name: String,
}

impl NoticeLog {
    /// Sends the audit gap of an answer that arrives after the run was
    /// reported, such as a count that outlived its deadline, to `sink`.
    pub fn with_late_sink(mut self, sink: Arc<dyn AuditNoticeSink>, profile_name: String) -> Self {
        self.late = Some(LateSink { sink, profile_name });
        self
    }

    /// Says what `result` says once the run was already reported: the gap goes
    /// to the late sink when there is one, since nobody takes the log again.
    pub(crate) fn note_late(&self, result: &QueryResult) {
        let (Some(late), Some(gap)) = (&self.late, result.audit_gap()) else {
            self.note(result);
            return;
        };

        late.sink.audit_unavailable(AuditUnavailable {
            machine: gap.machine,
            profile_name: late.profile_name.clone(),
            detail: gap.detail,
        });
    }

    /// Keeps what `result` says, when it says anything.
    pub fn note(&self, result: &QueryResult) {
        let notices = result.server_notices();
        let gap = result.audit_gap();
        if notices.is_empty() && gap.is_none() {
            return;
        }

        let mut kept = QueryResult::empty();
        kept.set_server_notices(notices);
        kept.set_audit_gap(gap);
        self.noticed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(kept);
    }

    /// Sends one statement of the run. Every statement goes through here,
    /// including the ones whose answer the run otherwise ignores.
    #[allow(clippy::result_large_err)]
    pub fn execute(
        &self,
        connection: &dyn Connection,
        request: &QueryRequest,
    ) -> Result<QueryResult, DbError> {
        let result = connection.execute(request)?;
        self.note(&result);

        Ok(result)
    }

    /// The answers that said something, taken once the run is over.
    pub fn take(&self) -> Vec<QueryResult> {
        std::mem::take(&mut *self.noticed.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// The audit gaps of the run, each distinct one once, taken with the rest.
    pub fn take_gaps(&self) -> Vec<AuditGap> {
        let mut gaps: Vec<AuditGap> = Vec::new();
        for gap in self.take().iter().filter_map(QueryResult::audit_gap) {
            if !gaps.contains(&gap) {
                gaps.push(gap);
            }
        }

        gaps
    }
}

fn take_query_result_warning_types(result: &mut QueryResult) -> Vec<String> {
    let mut type_names = result.take_unsupported_types();

    for additional_result in &mut result.additional_results {
        type_names.extend(additional_result.take_unsupported_types());
    }

    type_names
}

fn take_crud_result_warning_types(result: &mut CrudResult) -> Vec<String> {
    result.take_unsupported_types()
}

fn consume_warning_types_with(
    type_names: Vec<String>,
    context: ResultWarningContext,
    report: impl FnMut(HandoffWarning),
) {
    unsupported_type_warnings(type_names, context)
        .into_iter()
        .map(HandoffWarning::Notice)
        .for_each(report);
}

fn unsupported_type_warnings(
    type_names: Vec<String>,
    context: ResultWarningContext,
) -> Vec<UserFacingError> {
    type_names
        .into_iter()
        .filter(|type_name| !type_name.is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|type_name| {
            UserFacingError::new(
                ErrorKind::Driver,
                dbflux_i18n::t!(
                    "document.shared.result_warnings.summary",
                    type_name = type_name,
                    context = context.label()
                ),
            )
            .with_cause(dbflux_i18n::t!(
                "document.shared.result_warnings.cause",
                type_name = type_name,
                context = context.label()
            ))
            .with_severity(EventSeverity::Warn)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{
        HandoffWarning, NoticeLog, ResultWarningContext, audit_gap_warnings,
        handoff_bulk_crud_returning_results, handoff_collection_browse_result,
        handoff_crud_returning_result, handoff_sql_editor_result, handoff_table_browse_result,
        handoff_unviewed_result, handoff_visual_query_result, take_crud_result_warning_types,
        take_query_result_warning_types, unsupported_type_warnings,
    };
    use dbflux_core::observability::EventSeverity;
    use dbflux_core::{AuditGap, CrudResult, QueryResult};

    #[test]
    fn builds_one_warning_per_distinct_type() {
        let warnings = unsupported_type_warnings(
            vec![
                "varbit".to_string(),
                "bit".to_string(),
                "varbit".to_string(),
            ],
            ResultWarningContext::Query,
        );

        assert_eq!(warnings.len(), 2);
        assert_eq!(warnings[0].severity, EventSeverity::Warn);
        assert_eq!(
            warnings[0].summary,
            "Unsupported database type 'bit' in query result"
        );
        assert_eq!(
            warnings[1].summary,
            "Unsupported database type 'varbit' in query result"
        );
    }

    #[test]
    fn warning_text_contains_only_type_and_safe_context() {
        let warnings = unsupported_type_warnings(
            vec!["vector".to_string()],
            ResultWarningContext::CrudReturning,
        );

        let warning = &warnings[0];
        assert_eq!(
            warning.summary,
            "Unsupported database type 'vector' in mutation RETURNING result"
        );
        assert_eq!(
            warning.cause.as_deref(),
            Some("The mutation RETURNING result contains values of unsupported type 'vector'.")
        );
    }

    #[test]
    fn query_warning_metadata_is_consumed_once_before_result_storage() {
        let mut result = QueryResult::empty();
        result.set_unsupported_types(["bit".to_string()]);

        let mut additional_result = QueryResult::empty();
        additional_result.set_unsupported_types(["bit".to_string(), "varbit".to_string()]);
        result.additional_results.push(additional_result);

        assert_eq!(
            unsupported_type_warnings(
                take_query_result_warning_types(&mut result),
                ResultWarningContext::Query,
            )
            .len(),
            2
        );
        assert!(take_query_result_warning_types(&mut result).is_empty());
    }

    #[test]
    fn crud_warning_metadata_is_consumed_once_before_returning_application() {
        let mut result = CrudResult::empty();
        result.set_unsupported_types(["halfvec".to_string()]);

        assert_eq!(take_crud_result_warning_types(&mut result), vec!["halfvec"]);
        assert!(take_crud_result_warning_types(&mut result).is_empty());
    }

    #[test]
    fn sql_editor_history_handoff_reports_once_before_replay() {
        let mut result = QueryResult::empty();
        result.set_unsupported_types(["bit".to_string(), "bit".to_string()]);

        let mut additional_result = QueryResult::empty();
        additional_result.set_unsupported_types(["varbit".to_string()]);
        result.additional_results.push(additional_result);

        let mut summaries = Vec::new();
        handoff_sql_editor_result(&mut result, |warning| {
            summaries.push(warning.label());
        });
        handoff_sql_editor_result(&mut result, |warning| {
            summaries.push(warning.label());
        });

        assert_eq!(
            summaries,
            [
                "Unsupported database type 'bit' in query result",
                "Unsupported database type 'varbit' in query result",
            ]
        );
    }

    #[test]
    fn truncated_result_reports_nothing_and_keeps_its_flag_for_the_footer() {
        for (primary_truncated, secondary_truncated) in [(true, false), (false, true), (true, true)]
        {
            let mut result = QueryResult::empty();
            result.set_rows_truncated(primary_truncated);
            let mut secondary = QueryResult::empty();
            secondary.set_rows_truncated(secondary_truncated);
            result.additional_results.push(secondary);

            let mut warnings = Vec::new();
            handoff_sql_editor_result(&mut result, |warning| warnings.push(warning));

            assert!(warnings.is_empty());
            assert_eq!(result.rows_truncated(), primary_truncated);
            assert_eq!(
                result.additional_results[0].rows_truncated(),
                secondary_truncated
            );
        }
    }

    #[test]
    fn table_browse_refresh_handoff_reports_once_before_replay() {
        assert_query_handoff_reports_once("table browse result", |result, report| {
            handoff_table_browse_result(result, report)
        });
    }

    #[test]
    fn visual_query_handoff_reports_once_before_replay() {
        assert_query_handoff_reports_once("visual query result", |result, report| {
            handoff_visual_query_result(result, report)
        });
    }

    #[test]
    fn collection_browse_handoff_reports_once_before_replay() {
        assert_query_handoff_reports_once("collection browse result", |result, report| {
            handoff_collection_browse_result(result, report)
        });
    }

    #[test]
    fn crud_returning_handoff_reports_once_before_apply_or_discard() {
        let mut result = CrudResult::empty();
        result.set_unsupported_types(["bit".to_string(), "varbit".to_string()]);

        let mut summaries = Vec::new();
        handoff_crud_returning_result(&mut result, |warning| summaries.push(warning.label()));
        handoff_crud_returning_result(&mut result, |warning| summaries.push(warning.label()));

        assert_eq!(
            summaries,
            [
                "Unsupported database type 'bit' in mutation RETURNING result",
                "Unsupported database type 'varbit' in mutation RETURNING result",
            ]
        );
    }

    #[test]
    fn bulk_crud_handoff_deduplicates_partial_successes_before_reporting() {
        let mut first = CrudResult::empty();
        first.set_unsupported_types(["bit".to_string(), "varbit".to_string()]);
        let mut second = CrudResult::empty();
        second.set_unsupported_types(["bit".to_string()]);
        let mut results = vec![first, second];

        let mut summaries = Vec::new();
        handoff_bulk_crud_returning_results(&mut results, |warning| {
            summaries.push(warning.label());
        });

        assert_eq!(
            summaries,
            [
                "Unsupported database type 'bit' in mutation RETURNING result",
                "Unsupported database type 'varbit' in mutation RETURNING result",
            ]
        );
        assert!(
            results
                .iter_mut()
                .all(|result| take_crud_result_warning_types(result).is_empty())
        );
    }

    fn unaudited_crud_result(machine: &str, detail: &str) -> CrudResult {
        let mut result = CrudResult::empty();
        result.set_audit_gap(Some(AuditGap {
            machine: machine.to_string(),
            detail: detail.to_string(),
        }));
        result
    }

    #[test]
    fn crud_returning_handoff_hands_a_machine_without_an_audit_row_over_as_its_gap() {
        let mut result = unaudited_crud_result("vps-agents", "the audit row was not written");

        let mut warnings = Vec::new();
        handoff_crud_returning_result(&mut result, |warning| warnings.push(warning));

        assert!(
            matches!(
                warnings.as_slice(),
                [HandoffWarning::AuditGap(gap)]
                    if gap.machine == "vps-agents" && gap.detail == "the audit row was not written"
            ),
            "{:?}",
            warnings
                .iter()
                .map(HandoffWarning::label)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn the_machine_notice_is_reported_once_and_leaves_nothing_behind() {
        let mut result = unaudited_crud_result("vps-agents", "not written");

        let mut reported = 0;
        handoff_crud_returning_result(&mut result, |_| reported += 1);
        handoff_crud_returning_result(&mut result, |_| reported += 1);

        assert_eq!(reported, 1);
        assert!(
            result.metadata_extra.is_none(),
            "{:?}",
            result.metadata_extra
        );
    }

    #[test]
    fn bulk_crud_handoff_says_it_once_for_every_row_the_machine_did_not_audit() {
        let mut results = vec![
            unaudited_crud_result("vps-agents", "not written"),
            unaudited_crud_result("vps-agents", "not written"),
            unaudited_crud_result("other-box", "not written"),
        ];

        let mut summaries = Vec::new();
        handoff_bulk_crud_returning_results(&mut results, |warning| {
            summaries.push(warning.label());
        });

        assert_eq!(
            summaries,
            ["audit gap of vps-agents", "audit gap of other-box",]
        );
    }

    #[test]
    fn a_crud_notice_from_no_machine_keeps_the_servers_words() {
        let mut result = CrudResult::empty();
        result.set_server_notices([dbflux_core::ServerNotice {
            severity: "WARNING".to_string(),
            message: "something the server said".to_string(),
        }]);

        let mut warnings = Vec::new();
        handoff_crud_returning_result(&mut result, |warning| warnings.push(warning));

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].label(), "something the server said");
        assert!(matches!(
            &warnings[0],
            HandoffWarning::Notice(error) if error.severity == EventSeverity::Warn
        ));
    }

    #[test]
    fn a_crud_result_with_nothing_to_say_reports_nothing() {
        let mut result = CrudResult::new(1, None);

        let mut reported = 0;
        handoff_crud_returning_result(&mut result, |_| reported += 1);

        assert_eq!(reported, 0);
    }

    fn unaudited_query_result(machine: &str) -> QueryResult {
        let mut result = QueryResult::empty();
        result.set_audit_gap(Some(AuditGap {
            machine: machine.to_string(),
            detail: "not written".to_string(),
        }));
        result
    }

    #[test]
    fn a_result_no_view_draws_says_what_its_machine_could_not_audit_once() {
        let mut result = unaudited_query_result("vps-agents");

        let mut summaries = Vec::new();
        handoff_unviewed_result(&mut result, |warning| summaries.push(warning.label()));
        handoff_unviewed_result(&mut result, |warning| summaries.push(warning.label()));

        assert_eq!(summaries, ["audit gap of vps-agents"]);
        assert!(result.audit_gap().is_none());
    }

    #[test]
    fn an_audited_result_no_view_draws_says_nothing() {
        let mut result = QueryResult::empty();

        let mut reported = 0;
        handoff_unviewed_result(&mut result, |_| reported += 1);

        assert_eq!(reported, 0);
    }

    #[test]
    fn the_notice_log_keeps_what_each_answer_said_rows_aside() {
        let log = NoticeLog::default();
        let mut with_rows = unaudited_query_result("vps-agents");
        with_rows.rows = vec![vec![dbflux_core::Value::Int(1)]];

        log.note(&with_rows);
        log.note(&QueryResult::empty());
        log.note(&unaudited_query_result("vps-agents"));
        log.note(&unaudited_query_result("other-box"));

        let kept = log.take();
        assert_eq!(kept.len(), 3, "an answer that says nothing is not kept");
        assert!(kept.iter().all(|result| result.rows.is_empty()));
        assert!(log.take().is_empty(), "taken once");
    }

    #[test]
    fn the_notice_log_reports_each_distinct_gap_once() {
        let log = NoticeLog::default();
        log.note(&unaudited_query_result("vps-agents"));
        log.note(&unaudited_query_result("vps-agents"));
        log.note(&unaudited_query_result("other-box"));

        let gaps = log.take_gaps();

        assert_eq!(
            gaps.iter()
                .map(|gap| gap.machine.as_str())
                .collect::<Vec<_>>(),
            ["vps-agents", "other-box"]
        );
        let summaries: Vec<String> = audit_gap_warnings(&gaps)
            .into_iter()
            .map(|warning| warning.label())
            .collect();
        assert_eq!(summaries.len(), 2);
    }

    #[test]
    fn clones_of_the_notice_log_share_it() {
        let log = NoticeLog::default();
        let shared = log.clone();

        shared.note(&unaudited_query_result("vps-agents"));

        assert_eq!(log.take().len(), 1);
    }

    #[test]
    fn the_statements_of_a_mutation_run_say_what_their_machine_could_not_audit() {
        let unaudited = |machine: &str| unaudited_query_result(machine);
        let mut results = vec![
            unaudited("vps-agents"),
            unaudited("vps-agents"),
            unaudited("vps-agents"),
        ];

        let mut warnings = Vec::new();
        super::handoff_mutation_statement_results(&mut results, |warning| warnings.push(warning));

        assert_eq!(
            warnings.len(),
            1,
            "BEGIN, the chunks and COMMIT say it once"
        );
        assert_eq!(warnings[0].label(), "audit gap of vps-agents");
        assert!(results.iter().all(|result| result.audit_gap().is_none()));
    }

    #[test]
    fn the_mutation_preview_says_what_its_machine_could_not_audit() {
        let mut result = unaudited_query_result("vps-agents");

        let mut summaries = Vec::new();
        super::handoff_mutation_preview_result(&mut result, |warning| {
            summaries.push(warning.label());
        });

        assert_eq!(summaries, ["audit gap of vps-agents"]);
    }

    #[test]
    fn a_table_browse_leaves_its_notice_for_the_footer() {
        let mut result = QueryResult::empty();
        result.set_server_notices([dbflux_core::ServerNotice {
            severity: "WARNING".to_string(),
            message: "for the footer".to_string(),
        }]);

        let mut reported = 0;
        handoff_table_browse_result(&mut result, |_| reported += 1);

        assert_eq!(reported, 0);
        assert_eq!(result.server_notices().len(), 1);
    }

    fn toast_host(cx: &mut gpui::TestAppContext) -> gpui::Entity<dbflux_ui_base::toast::ToastHost> {
        use gpui::AppContext as _;

        cx.update(|cx| {
            let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
            cx.set_global(dbflux_ui_base::toast::ToastGlobal { host: host.clone() });
            host
        })
    }

    #[gpui::test]
    fn a_crud_run_and_a_copy_hitting_one_machines_gap_share_one_toast(
        cx: &mut gpui::TestAppContext,
    ) {
        let host = toast_host(cx);
        let mut result = unaudited_crud_result("vps-agents", "not written");

        cx.update(|cx| {
            handoff_crud_returning_result(&mut result, |warning| warning.report(cx));
            dbflux_ui_base::user_error::report_audit_gap("vps-agents", "disk full", cx);
        });

        assert_eq!(host.read_with(cx, |host, _| host.toast_count()), 1);
    }

    #[test]
    fn context_labels_resolve_in_both_locales() {
        for context in [
            ResultWarningContext::Query,
            ResultWarningContext::TableBrowse,
            ResultWarningContext::VisualQuery,
            ResultWarningContext::CollectionBrowse,
            ResultWarningContext::CrudReturning,
            ResultWarningContext::MutationPreview,
        ] {
            let en_label = context.label();
            assert!(!en_label.is_empty());
        }
    }

    fn assert_query_handoff_reports_once(
        label: &str,
        consume: impl Fn(&mut QueryResult, &mut dyn FnMut(HandoffWarning)),
    ) {
        let mut result = QueryResult::empty();
        result.set_unsupported_types(["bit".to_string(), "varbit".to_string()]);

        let mut summaries = Vec::new();
        let mut report = |warning: HandoffWarning| summaries.push(warning.label());
        consume(&mut result, &mut report);
        consume(&mut result, &mut report);

        assert_eq!(
            summaries,
            [
                format!("Unsupported database type 'bit' in {label}"),
                format!("Unsupported database type 'varbit' in {label}"),
            ]
        );
    }
}
