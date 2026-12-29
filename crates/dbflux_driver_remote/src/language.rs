//! The language service of a remote connection.
//!
//! The machine decides which statements need a confirmation and challenges
//! them, so the desktop does not flag a second time and ask twice. The text is
//! rated as the machine rates it where the metadata says which dialect it is,
//! and checked for its syntax only when it is SQL.

use dbflux_core::{
    DangerousQueryKind, DatabaseCategory, DriverMetadata, ExecutionClassification, LanguageService,
    QueryLanguage, SqlLanguageService, ValidationResult, classify_influx_query,
    classify_influx_query_in_mode, classify_log_pipeline,
};

pub(crate) struct RemoteLanguageService {
    sql: bool,
    influx: bool,
    log_pipelines: bool,
}

impl RemoteLanguageService {
    pub(crate) fn for_metadata(metadata: &DriverMetadata) -> Self {
        let sql = metadata.query_language == QueryLanguage::Sql;

        Self {
            sql,
            influx: matches!(
                metadata.query_language,
                QueryLanguage::InfluxQuery | QueryLanguage::Flux
            ),
            log_pipelines: sql && metadata.category == DatabaseCategory::LogStream,
        }
    }
}

impl LanguageService for RemoteLanguageService {
    fn validate(&self, query: &str) -> ValidationResult {
        if self.sql && self.classify_non_sql_text(query).is_none() {
            SqlLanguageService.validate(query)
        } else {
            ValidationResult::Valid
        }
    }

    fn detect_dangerous(&self, _query: &str) -> Option<DangerousQueryKind> {
        None
    }

    fn classify_execution(&self, query: &str) -> Option<ExecutionClassification> {
        self.influx.then(|| classify_influx_query(query))
    }

    fn classify_in_mode(&self, query: &str, mode: &str) -> Option<ExecutionClassification> {
        self.influx
            .then(|| classify_influx_query_in_mode(query, mode))
            .flatten()
    }

    fn classify_non_sql_text(&self, query: &str) -> Option<ExecutionClassification> {
        self.log_pipelines
            .then(|| classify_log_pipeline(query))
            .flatten()
    }
}
