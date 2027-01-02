//! What a machine answers, said with this desktop's ids.

use rmcp::{
    ErrorData,
    model::{CallToolResult, ContentBlock, ErrorCode},
};
use serde_json::Value;

use super::RemoteError;
use super::session::CallError;

/// An id of the machine and the one this desktop gives for it.
pub(super) struct IdSwap<'a> {
    pub theirs: &'a str,
    pub ours: &'a str,
}

impl IdSwap<'_> {
    fn in_text(&self, text: &str) -> String {
        text.replace(self.theirs, self.ours)
    }

    /// Rewrites the fields of a result that name the connection. Data below
    /// them, such as rows, is the machine's and stays as it is.
    fn in_fields(&self, value: &mut Value) -> bool {
        let mut changed = false;
        for key in ["connection_id", "id"] {
            if let Some(field) = value.get_mut(key)
                && field.as_str() == Some(self.theirs)
            {
                *field = Value::String(self.ours.to_string());
                changed = true;
            }
        }
        changed
    }
}

/// The result of a tool that ran on the machine.
pub(super) fn result(mut result: CallToolResult, connection: &IdSwap<'_>) -> CallToolResult {
    let failed = result.is_error == Some(true);

    for block in &mut result.content {
        let Some(text) = block.as_text().map(|text| text.text.clone()) else {
            continue;
        };

        if failed {
            *block = ContentBlock::text(connection.in_text(&text));
        } else if let Ok(mut value) = serde_json::from_str::<Value>(&text)
            && connection.in_fields(&mut value)
        {
            *block = ContentBlock::text(format!("{value:#}"));
        }
    }

    if let Some(content) = &mut result.structured_content {
        connection.in_fields(content);
    }

    result
}

/// Replaces every string that is exactly one of the machine's ids. Only for
/// answers about approvals, which carry no data of the connection.
pub(super) fn everywhere(value: &mut Value, swaps: &[IdSwap<'_>]) {
    match value {
        Value::String(text) => {
            if let Some(swap) = swaps.iter().find(|swap| swap.theirs == text) {
                *text = swap.ours.to_string();
            }
        }
        Value::Array(items) => items.iter_mut().for_each(|item| everywhere(item, swaps)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| everywhere(field, swaps)),
        _ => {}
    }
}

impl From<RemoteError> for ErrorData {
    fn from(error: RemoteError) -> Self {
        let code = match error {
            RemoteError::NotLinked(_) | RemoteError::Refused { .. } => ErrorCode::INVALID_REQUEST,
            _ => ErrorCode::INTERNAL_ERROR,
        };
        ErrorData::new(code, error.to_string(), None)
    }
}

/// The error a client gets for a call that has no result.
pub(super) fn error(error: CallError, swaps: &[IdSwap<'_>]) -> ErrorData {
    match error {
        CallError::Machine(mut error) => {
            let message = swaps
                .iter()
                .fold(error.message.to_string(), |text, swap| swap.in_text(&text));
            error.message = message.into();
            if let Some(data) = &mut error.data {
                everywhere(data, swaps);
            }
            error
        }
        CallError::Link(reason) => reason.into(),
        CallError::Lost => ErrorData::internal_error(
            "the connection to the machine was lost after the call was sent; it may have run, \
             so check before repeating it",
            None,
        ),
        CallError::Cancelled => ErrorData::internal_error(
            "the call was cancelled; if it had already reached the machine it may have run",
            None,
        ),
    }
}
