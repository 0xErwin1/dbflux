//! The JSON the pipeline endpoint reads and writes (sections 5, 6.2, 8 and 9
//! of the protocol).

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum WireValue {
    Null,
    Integer { value: String },
    Float { value: Option<f64> },
    Text { value: String },
    Blob { base64: String },
}

#[derive(Debug, Serialize)]
pub(super) struct WireStatement {
    pub(super) sql: String,
    pub(super) args: Vec<WireValue>,
    /// Always empty: DBFlux binds by position. The server expects the key.
    pub(super) named_args: [(); 0],
    pub(super) want_rows: bool,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum BatchCondition {
    Ok { step: u32 },
}

#[derive(Debug, Serialize)]
pub(super) struct BatchStep {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) condition: Option<BatchCondition>,
    pub(super) stmt: WireStatement,
}

#[derive(Debug, Serialize)]
pub(super) struct Batch {
    pub(super) steps: Vec<BatchStep>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum StreamRequest {
    Batch { batch: Batch },
    GetAutocommit,
    Close,
}

#[derive(Debug, Serialize)]
pub(super) struct PipelineRequest {
    pub(super) baton: Option<String>,
    pub(super) requests: Vec<StreamRequest>,
}

#[derive(Debug, Deserialize)]
pub(super) struct ProtoError {
    pub(super) message: String,
    #[serde(default)]
    pub(super) code: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct ProtoColumn {
    #[serde(default)]
    pub(super) name: Option<String>,
    #[serde(default)]
    pub(super) decltype: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct StatementResult {
    #[serde(default)]
    pub(super) cols: Vec<ProtoColumn>,
    #[serde(default)]
    pub(super) rows: Vec<Vec<WireValue>>,
    #[serde(default)]
    pub(super) affected_row_count: u64,
    #[serde(default)]
    pub(super) last_insert_rowid: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct BatchResult {
    pub(super) step_results: Vec<Option<StatementResult>>,
    pub(super) step_errors: Vec<Option<ProtoError>>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum StreamResponse {
    Batch {
        result: BatchResult,
    },
    GetAutocommit {
        is_autocommit: bool,
    },
    #[serde(other)]
    Other,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum StreamResult {
    Ok { response: StreamResponse },
    Error { error: ProtoError },
}

#[derive(Debug, Deserialize)]
pub(super) struct PipelineResponse {
    #[serde(default)]
    pub(super) baton: Option<String>,
    #[serde(default)]
    pub(super) base_url: Option<String>,
    #[serde(default)]
    pub(super) results: Vec<StreamResult>,
}
