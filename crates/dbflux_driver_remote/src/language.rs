//! The language service of a remote connection.
//!
//! The machine decides which statements need a confirmation and challenges
//! them, so the desktop does not flag a second time and ask twice. The text
//! is only checked for its syntax when it is SQL: the other languages have no
//! validator on this side.

use dbflux_core::{
    DangerousQueryKind, DriverMetadata, LanguageService, QueryLanguage, SqlLanguageService,
    ValidationResult,
};

pub(crate) struct RemoteLanguageService {
    sql: bool,
}

impl RemoteLanguageService {
    pub(crate) fn for_metadata(metadata: &DriverMetadata) -> Self {
        Self {
            sql: metadata.query_language == QueryLanguage::Sql,
        }
    }
}

impl LanguageService for RemoteLanguageService {
    fn validate(&self, query: &str) -> ValidationResult {
        if self.sql {
            SqlLanguageService.validate(query)
        } else {
            ValidationResult::Valid
        }
    }

    fn detect_dangerous(&self, _query: &str) -> Option<DangerousQueryKind> {
        None
    }
}
