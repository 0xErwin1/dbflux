//! The rating of the queries a user runs, and what keeps agents and the
//! headless gate on the stricter one.

use crate::{
    DangerousQueryKind, ExecutionClassification, LanguageService, QueryLanguage, ValidationResult,
    classify_log_pipeline, classify_query_for_governance, classify_query_for_language_with_service,
    classify_user_query,
};

struct PipelineService;

impl LanguageService for PipelineService {
    fn validate(&self, _query: &str) -> ValidationResult {
        ValidationResult::Valid
    }

    fn detect_dangerous(&self, _query: &str) -> Option<DangerousQueryKind> {
        None
    }

    fn classify_execution(&self, _query: &str) -> Option<ExecutionClassification> {
        Some(ExecutionClassification::Read)
    }

    fn classify_non_sql_text(&self, query: &str) -> Option<ExecutionClassification> {
        classify_log_pipeline(query)
    }
}

/// MCP tools and the agent socket rate through `classify_query_for_governance`,
/// the headless gate through `classify_query_for_language_with_service`.
#[test]
fn agents_and_the_headless_gate_do_not_take_the_lower_rating() {
    let query = "fields @timestamp";

    assert_eq!(
        classify_user_query(&QueryLanguage::Sql, query, Some(&PipelineService)),
        ExecutionClassification::Read
    );
    for rated in [
        classify_query_for_governance(&QueryLanguage::Sql, query, Some(&PipelineService)),
        classify_query_for_language_with_service(
            &QueryLanguage::Sql,
            query,
            Some(&PipelineService),
        ),
    ] {
        assert_eq!(rated, ExecutionClassification::Admin);
    }
}

#[test]
fn only_text_that_starts_with_a_pipeline_command_is_a_pipeline() {
    for sql in [
        "SELECT * FROM t",
        "DELETE FROM t",
        "set @x = 1",
        "rename table a to b",
        "fieldsx",
        "fields1",
        "fields: DELETE FROM t",
        "stats(); DELETE FROM t",
        "# only a comment",
        "",
    ] {
        assert_eq!(classify_log_pipeline(sql), None, "{sql:?}");
    }
}

#[test]
fn a_pipeline_command_ends_at_whitespace_or_the_end() {
    for pipeline in [
        "fields\t@timestamp",
        "dedup",
        "stats\ncount(*)",
        "source=logs | head 5",
        "source = logs",
    ] {
        assert_eq!(
            classify_log_pipeline(pipeline),
            Some(ExecutionClassification::Read),
            "{pipeline:?}"
        );
    }
}
