use serde::Deserialize;

use super::QueryFailure;

/// One page of the statement protocol. Fields the client does not use (`id`,
/// `infoUri`, `stats`, `warnings`) are ignored; `stats.state` is deliberately
/// not a completion signal, only the absence of `nextUri` is.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QueryResults {
    pub next_uri: Option<String>,
    pub columns: Option<Vec<WireColumn>>,
    pub data: Option<Vec<Vec<serde_json::Value>>>,
    pub update_count: Option<u64>,
    pub error: Option<WireError>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WireColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub type_name: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WireError {
    #[serde(default)]
    pub message: String,
    pub error_code: Option<i64>,
    pub error_name: Option<String>,
    pub error_type: Option<String>,
    pub error_location: Option<WireLocation>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WireLocation {
    pub line_number: Option<u32>,
    pub column_number: Option<u32>,
}

impl From<WireError> for QueryFailure {
    fn from(error: WireError) -> Self {
        Self {
            message: error.message,
            error_code: error.error_code,
            error_name: error.error_name,
            error_type: error.error_type,
            line: error
                .error_location
                .as_ref()
                .and_then(|location| location.line_number),
            column: error
                .error_location
                .as_ref()
                .and_then(|location| location.column_number),
        }
    }
}
