use dbflux_core::{
    DangerousQueryKind, EditorDiagnostic, ExecutionClassification, LanguageService,
    SqlFormatDialect, ValidationResult, detect_dangerous_sql, format_sql_text,
};

use crate::classify::classify_tsql_execution;

/// Language service for T-SQL (Microsoft SQL Server).
///
/// Behaves like the generic `SqlLanguageService` for dangerous-query detection
/// (the destructive keywords DROP/TRUNCATE/DELETE are spelled identically), but
/// suppresses live parse diagnostics entirely. The bundled `tree-sitter-sequel`
/// grammar follows generic ANSI SQL and flags T-SQL-only constructs as errors —
/// `SELECT TOP n`, `OUTPUT INSERTED.*`, `MERGE`, `CROSS APPLY / OUTER APPLY`,
/// table hints like `WITH (NOLOCK)`, `OFFSET … ROWS FETCH NEXT … ROWS ONLY`,
/// etc. The server is the source of truth for syntax validity; surfacing parser
/// false-positives in the editor only adds noise.
///
/// Execution classification uses a T-SQL lexer (`classify`) because T-SQL needs
/// no `;` between statements and runs the rest of a batch after an unknown
/// first word fails.
pub struct TSqlLanguageService;

impl LanguageService for TSqlLanguageService {
    fn validate(&self, _query: &str) -> ValidationResult {
        ValidationResult::Valid
    }

    fn detect_dangerous(&self, query: &str) -> Option<DangerousQueryKind> {
        detect_dangerous_sql(query)
    }

    fn classify_execution(&self, query: &str) -> Option<ExecutionClassification> {
        Some(classify_tsql_execution(query))
    }

    fn editor_diagnostics(&self, _query: &str) -> Vec<EditorDiagnostic> {
        Vec::new()
    }

    fn can_format(&self) -> bool {
        true
    }

    fn format(&self, text: &str) -> Option<String> {
        format_sql_text(text, SqlFormatDialect::SqlServer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_with_the_editor_rules() {
        let svc = TSqlLanguageService;
        assert!(svc.can_format());
        assert_eq!(
            svc.format("select [id] from t where x=@id").as_deref(),
            Some("SELECT\n  [id]\nFROM\n  t\nWHERE\n  x = @id")
        );
    }

    #[test]
    fn validate_returns_valid_for_any_input() {
        let svc = TSqlLanguageService;

        assert!(matches!(
            svc.validate("SELECT TOP 10 * FROM sys.tables"),
            ValidationResult::Valid
        ));
        assert!(matches!(svc.validate(""), ValidationResult::Valid));
        assert!(matches!(
            svc.validate("SELECT FROM WHERE"),
            ValidationResult::Valid
        ));
    }

    #[test]
    fn editor_diagnostics_returns_empty() {
        let svc = TSqlLanguageService;

        assert!(
            svc.editor_diagnostics("SELECT TOP 1 id FROM dbo.users WITH (NOLOCK)")
                .is_empty()
        );
        assert!(svc.editor_diagnostics("EXEC sp_helpdb 'master'").is_empty());
        assert!(svc.editor_diagnostics("").is_empty());
    }

    #[test]
    fn detect_dangerous_drops_table() {
        let svc = TSqlLanguageService;

        assert_eq!(
            svc.detect_dangerous("DROP TABLE dbo.orders"),
            Some(DangerousQueryKind::Drop)
        );
        assert_eq!(svc.detect_dangerous("SELECT * FROM dbo.orders"), None);
    }
}
