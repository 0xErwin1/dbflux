use dbflux_core::{ConnectionErrorFormatter, FormattedError, QueryErrorFormatter};
use dbflux_driver_trino::CoordinatorErrors;

use crate::driver::PRESTO;

/// The error formatter of the Presto driver.
pub struct PrestoErrorFormatter;

impl PrestoErrorFormatter {
    const ERRORS: CoordinatorErrors = CoordinatorErrors::new(&PRESTO);
}

impl QueryErrorFormatter for PrestoErrorFormatter {
    fn format_query_error(&self, error: &(dyn std::error::Error + 'static)) -> FormattedError {
        Self::ERRORS.format_query_error(error)
    }
}

impl ConnectionErrorFormatter for PrestoErrorFormatter {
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
    use super::PrestoErrorFormatter;
    use dbflux_core::{ConnectionErrorFormatter, QueryErrorFormatter};
    use dbflux_driver_trino::protocol::ProtocolError;

    #[test]
    fn messages_name_presto() {
        let formatter = PrestoErrorFormatter;
        let error = ProtocolError::Http {
            status: 503,
            body: "busy".to_string(),
        };

        let query = formatter.format_query_error(&error);
        assert_eq!(query.message, "Presto returned HTTP 503: busy");
        assert!(query.retriable);

        let connection = formatter.format_connection_error(&error, "host", 8080);
        assert_eq!(
            connection.message,
            "Could not connect to Presto at host:8080: server returned HTTP 503: busy"
        );
        let uri = formatter.format_uri_error(&error, "http://host:8080");
        assert!(
            uri.message
                .starts_with("Presto connection to http://host:8080")
        );
    }
}
