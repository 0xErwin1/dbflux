use dbflux_core::{ConnectionErrorFormatter, DbError, FormattedError, QueryErrorFormatter};

use crate::protocol::{ProtocolError, QueryFailure};

use crate::product::{Product, TRINO, is_missing_object_message};

/// Turns protocol failures into the user-facing errors of one product, named
/// after it.
#[derive(Clone, Copy)]
pub struct CoordinatorErrors {
    product: &'static Product,
}

impl CoordinatorErrors {
    pub const fn new(product: &'static Product) -> Self {
        Self { product }
    }

    pub(crate) fn format_protocol_error(&self, error: &ProtocolError) -> FormattedError {
        let name = self.product.name;
        match error {
            ProtocolError::Query(failure) => format_query_failure(failure),
            ProtocolError::Http { status, body } => {
                let message = if body.is_empty() {
                    format!("{name} returned HTTP {status}")
                } else {
                    format!("{name} returned HTTP {status}: {body}")
                };
                FormattedError::new(message).with_retriable(matches!(status, 429 | 502 | 503 | 504))
            }
            ProtocolError::Transport(message) => {
                FormattedError::new(format!("{name} request failed: {message}"))
                    .with_retriable(true)
            }
            ProtocolError::Cancelled => FormattedError::new(format!("{name} query cancelled")),
            other => FormattedError::new(format!("{name}: {other}")),
        }
    }

    /// Maps a failure of a running statement to the matching `DbError`.
    pub(crate) fn into_query_error(self, error: &ProtocolError) -> DbError {
        let formatted = self.format_protocol_error(error);
        match error {
            ProtocolError::Cancelled => DbError::Cancelled,
            ProtocolError::Http { status: 401, .. } => DbError::AuthFailed(formatted),
            ProtocolError::Http { status: 403, .. } => DbError::PermissionDenied(formatted),
            ProtocolError::Query(failure) => match failure.error_name.as_deref().map(error_class) {
                Some(ErrorClass::Syntax) if self.is_missing_object(failure) => {
                    DbError::ObjectNotFound(formatted)
                }
                Some(ErrorClass::Syntax) => DbError::SyntaxError(formatted),
                Some(ErrorClass::NotFound) => DbError::ObjectNotFound(formatted),
                Some(ErrorClass::Permission) => DbError::PermissionDenied(formatted),
                Some(ErrorClass::Timeout) => DbError::Timeout,
                Some(ErrorClass::Cancelled) => DbError::Cancelled,
                Some(ErrorClass::Other) | None => DbError::QueryFailed(formatted),
            },
            _ => DbError::QueryFailed(formatted),
        }
    }

    pub(crate) fn into_connection_error(self, error: &ProtocolError) -> DbError {
        let formatted = self.format_protocol_error(error);
        match error {
            ProtocolError::Http {
                status: 401 | 403, ..
            } => DbError::AuthFailed(formatted),
            ProtocolError::InvalidEndpoint(message) => DbError::InvalidProfile(message.clone()),
            _ => formatted.into_connection_error(),
        }
    }

    fn is_missing_object(&self, failure: &QueryFailure) -> bool {
        self.product.missing_objects_are_syntax_errors
            && is_missing_object_message(&failure.message)
    }
}

/// The error formatter of the Trino driver.
pub struct TrinoErrorFormatter;

impl TrinoErrorFormatter {
    const ERRORS: CoordinatorErrors = CoordinatorErrors::new(&TRINO);

    #[cfg(test)]
    pub(crate) fn format_protocol_error(error: &ProtocolError) -> FormattedError {
        Self::ERRORS.format_protocol_error(error)
    }

    #[cfg(test)]
    pub(crate) fn into_query_error(error: &ProtocolError) -> DbError {
        Self::ERRORS.into_query_error(error)
    }

    #[cfg(test)]
    pub(crate) fn into_connection_error(error: &ProtocolError) -> DbError {
        Self::ERRORS.into_connection_error(error)
    }
}

enum ErrorClass {
    Syntax,
    NotFound,
    Permission,
    Timeout,
    Cancelled,
    Other,
}

fn error_class(error_name: &str) -> ErrorClass {
    match error_name {
        "SYNTAX_ERROR" | "INVALID_FUNCTION_ARGUMENT" | "TYPE_MISMATCH" => ErrorClass::Syntax,
        "TABLE_NOT_FOUND" | "SCHEMA_NOT_FOUND" | "CATALOG_NOT_FOUND" | "COLUMN_NOT_FOUND"
        | "FUNCTION_NOT_FOUND" | "VIEW_NOT_FOUND" => ErrorClass::NotFound,
        "PERMISSION_DENIED" | "ACCESS_DENIED" => ErrorClass::Permission,
        "EXCEEDED_TIME_LIMIT" => ErrorClass::Timeout,
        "USER_CANCELED" => ErrorClass::Cancelled,
        _ => ErrorClass::Other,
    }
}

fn format_query_failure(failure: &QueryFailure) -> FormattedError {
    let mut formatted = FormattedError::new(failure.message.clone());
    if let Some(name) = &failure.error_name {
        formatted = formatted.with_code(name.clone());
    } else if let Some(code) = failure.error_code {
        formatted = formatted.with_code(code.to_string());
    }
    let mut details = Vec::new();
    if let Some(error_type) = &failure.error_type {
        details.push(format!("Error type: {error_type}"));
    }
    if let (Some(line), Some(column)) = (failure.line, failure.column) {
        details.push(format!("Line {line}, column {column}"));
    }
    if !details.is_empty() {
        formatted = formatted.with_detail(details.join(", "));
    }
    if matches!(
        failure.error_type.as_deref(),
        Some("INSUFFICIENT_RESOURCES")
    ) {
        formatted = formatted.with_retriable(true);
    }
    formatted
}

impl QueryErrorFormatter for CoordinatorErrors {
    fn format_query_error(&self, error: &(dyn std::error::Error + 'static)) -> FormattedError {
        error
            .downcast_ref::<ProtocolError>()
            .map(|error| self.format_protocol_error(error))
            .unwrap_or_else(|| FormattedError::new(error.to_string()))
    }
}

impl ConnectionErrorFormatter for CoordinatorErrors {
    fn format_connection_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        host: &str,
        port: u16,
    ) -> FormattedError {
        let name = self.product.name;
        let message = error.to_string();
        if message.contains("401") || message.contains("authentication") {
            FormattedError::new(format!(
                "{name} authentication failed. Check the user and password."
            ))
        } else {
            FormattedError::new(format!(
                "Could not connect to {name} at {host}:{port}: {message}"
            ))
        }
    }

    fn format_uri_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        sanitized_uri: &str,
    ) -> FormattedError {
        let formatted = self.format_query_error(error);
        FormattedError::new(format!(
            "{} connection to {sanitized_uri} failed: {}",
            self.product.name, formatted.message
        ))
        .with_retriable(formatted.retriable)
    }
}

impl QueryErrorFormatter for TrinoErrorFormatter {
    fn format_query_error(&self, error: &(dyn std::error::Error + 'static)) -> FormattedError {
        Self::ERRORS.format_query_error(error)
    }
}

impl ConnectionErrorFormatter for TrinoErrorFormatter {
    fn format_connection_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        host: &str,
        port: u16,
    ) -> FormattedError {
        Self::ERRORS.format_connection_error(error, host, port)
    }

    fn format_uri_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        sanitized_uri: &str,
    ) -> FormattedError {
        Self::ERRORS.format_uri_error(error, sanitized_uri)
    }
}

#[cfg(test)]
mod tests {
    use super::TrinoErrorFormatter;
    use crate::protocol::{ProtocolError, QueryFailure};
    use dbflux_core::DbError;

    fn failure(name: &str) -> ProtocolError {
        ProtocolError::Query(QueryFailure {
            message: "line 1:8: boom".to_string(),
            error_code: Some(7),
            error_name: Some(name.to_string()),
            error_type: Some("USER_ERROR".to_string()),
            line: Some(1),
            column: Some(8),
        })
    }

    #[test]
    fn query_failure_keeps_message_name_type_and_location() {
        let formatted = TrinoErrorFormatter::format_protocol_error(&failure("SYNTAX_ERROR"));

        assert_eq!(formatted.message, "line 1:8: boom");
        assert_eq!(formatted.code.as_deref(), Some("SYNTAX_ERROR"));
        assert_eq!(
            formatted.detail.as_deref(),
            Some("Error type: USER_ERROR, Line 1, column 8")
        );
    }

    #[test]
    fn error_names_select_the_db_error_variant() {
        assert!(matches!(
            TrinoErrorFormatter::into_query_error(&failure("SYNTAX_ERROR")),
            DbError::SyntaxError(_)
        ));
        assert!(matches!(
            TrinoErrorFormatter::into_query_error(&failure("TABLE_NOT_FOUND")),
            DbError::ObjectNotFound(_)
        ));
        assert!(matches!(
            TrinoErrorFormatter::into_query_error(&failure("PERMISSION_DENIED")),
            DbError::PermissionDenied(_)
        ));
        assert!(matches!(
            TrinoErrorFormatter::into_query_error(&failure("EXCEEDED_TIME_LIMIT")),
            DbError::Timeout
        ));
        assert!(matches!(
            TrinoErrorFormatter::into_query_error(&failure("USER_CANCELED")),
            DbError::Cancelled
        ));
        assert!(matches!(
            TrinoErrorFormatter::into_query_error(&failure("GENERIC_INTERNAL_ERROR")),
            DbError::QueryFailed(_)
        ));
    }

    #[test]
    fn http_failures_mark_transient_statuses_retriable() {
        let unavailable = TrinoErrorFormatter::format_protocol_error(&ProtocolError::Http {
            status: 503,
            body: "busy".to_string(),
        });
        assert!(unavailable.retriable);
        assert_eq!(unavailable.message, "Trino returned HTTP 503: busy");

        let unauthorized = TrinoErrorFormatter::format_protocol_error(&ProtocolError::Http {
            status: 401,
            body: String::new(),
        });
        assert!(!unauthorized.retriable);
        assert_eq!(unauthorized.message, "Trino returned HTTP 401");
    }

    #[test]
    fn connection_errors_distinguish_auth_transport_and_bad_profiles() {
        assert!(matches!(
            TrinoErrorFormatter::into_connection_error(&ProtocolError::Http {
                status: 401,
                body: String::new()
            }),
            DbError::AuthFailed(_)
        ));
        assert!(matches!(
            TrinoErrorFormatter::into_connection_error(&ProtocolError::Transport(
                "connection refused".to_string()
            )),
            DbError::ConnectionFailed(_)
        ));
        assert!(matches!(
            TrinoErrorFormatter::into_connection_error(&ProtocolError::InvalidEndpoint(
                "URL is not valid".to_string()
            )),
            DbError::InvalidProfile(_)
        ));
    }

    #[test]
    fn errors_never_echo_credentials() {
        let error = ProtocolError::InvalidEndpoint(
            "credentials must be supplied through the user and password fields".to_string(),
        );
        let text = TrinoErrorFormatter::format_protocol_error(&error).to_display_string();

        assert!(!text.contains("Authorization"));
        assert!(!text.contains("Basic "));
    }
}
