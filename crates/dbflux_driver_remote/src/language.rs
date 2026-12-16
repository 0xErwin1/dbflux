//! The language service of a remote connection.
//!
//! The machine decides which statements need a confirmation and challenges
//! them, so the desktop does not flag a second time and ask twice.

use dbflux_core::{DangerousQueryKind, LanguageService, SqlLanguageService, ValidationResult};

pub(crate) struct RemoteLanguageService;

impl LanguageService for RemoteLanguageService {
    fn validate(&self, query: &str) -> ValidationResult {
        SqlLanguageService.validate(query)
    }

    fn detect_dangerous(&self, _query: &str) -> Option<DangerousQueryKind> {
        None
    }
}
