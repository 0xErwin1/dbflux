//! From a status and an error body to what to do next.

use std::time::Duration;

use dbflux_sync_protocol::{Head, RecordId};
use serde::Deserialize;

use super::{ApiError, Moved, NetworkFault, Refusal, ServerFault, SpaceKeys};

/// No server makes the client wait longer than this for one request.
const MAX_WAIT: Duration = Duration::from_secs(3600);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    error: String,
    head: Option<Head>,
    missing_keys: Option<Vec<SpaceKeys>>,
    records_left: Option<u64>,
    record_ids: Option<Vec<RecordId>>,
}

pub(crate) fn from_answer(status: u16, retry_after: Option<&str>, body: &[u8]) -> ApiError {
    if (300..400).contains(&status) {
        return ApiError::Server(ServerFault::Redirect);
    }

    serde_json::from_slice(body)
        .ok()
        .and_then(|body| from_code(status, retry_after, body))
        .unwrap_or(ApiError::Server(ServerFault::Status(status)))
}

fn from_code(status: u16, retry_after: Option<&str>, body: Body) -> Option<ApiError> {
    let refused = |refusal| Some(ApiError::Refused(refusal));
    let wait = || {
        let retry_after = retry_after
            .and_then(|seconds| seconds.parse().ok())
            .map(|seconds| Duration::from_secs(seconds).min(MAX_WAIT));
        Some(ApiError::Wait {
            retry_after,
            status,
        })
    };
    let pull_first = |moved, head: Option<Head>| {
        let head = head?;
        Some(ApiError::PullFirst { moved, head })
    };

    match (status, body.error.as_str()) {
        (400, "malformed") => refused(Refusal::Malformed),
        (400, "body_unreadable") => Some(ApiError::Network(NetworkFault::Interrupted)),
        (401, "session_required") => Some(ApiError::SessionEnded),
        (401, "login_failed") => Some(ApiError::LoginFailed),
        (403, "not_allowed") => refused(Refusal::NotAllowed),
        (403, "invite_invalid") => refused(Refusal::InviteInvalid),
        (404, "not_found") => refused(Refusal::NotFound),
        (409, "already_exists") => refused(Refusal::AlreadyExists),
        (409, "head_moved") => pull_first(Moved::Appended, body.head),
        (409, "space_head_moved") => pull_first(Moved::SpaceChain, body.head),
        (413, "body_too_large") => refused(Refusal::BodyTooLarge),
        (422, "rejected") => refused(Refusal::Rejected),
        (422, "recovery_keys_missing") => refused(Refusal::RecoveryKeysMissing(body.missing_keys?)),
        (422, "key_in_use") => refused(Refusal::KeyInUse {
            records_left: body.records_left?,
            record_ids: body.record_ids?,
        }),
        (422, "space_full") => refused(Refusal::SpaceFull),
        (422, "account_full") => refused(Refusal::AccountFull),
        (408, "request_timeout") => Some(ApiError::Network(NetworkFault::Timeout)),
        (429, "too_many_requests") | (500, "internal") | (503, "database_unavailable" | "busy") => {
            wait()
        }
        _ => None,
    }
}
