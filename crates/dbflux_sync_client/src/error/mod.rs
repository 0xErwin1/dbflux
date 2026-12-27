//! What a request can end in, sorted by what to do next.

mod answer;
#[cfg(test)]
mod tests;

use std::time::Duration;

use dbflux_sync_protocol::{Head, KeyId, RecordId, SpaceId};
use serde::{Deserialize, Serialize};

pub(crate) use answer::from_answer;

/// The chain a refused write was not at the head of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moved {
    /// The chain or feed the request appends to.
    Appended,
    /// The space chain of the space a commit was pushed to.
    SpaceChain,
}

/// Keys of one space, as `recovery_keys_missing` lists them and
/// `abandoned_keys` names them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpaceKeys {
    pub space_id: SpaceId,
    pub key_ids: Vec<KeyId>,
}

/// The server will not do this: repeating it does not help.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    Malformed,
    NotAllowed,
    NotFound,
    AlreadyExists,
    BodyTooLarge,
    Rejected,
    RecoveryKeysMissing(Vec<SpaceKeys>),
    KeyInUse {
        records_left: u64,
        record_ids: Vec<RecordId>,
    },
    SpaceFull,
    AccountFull,
    InviteInvalid,
}

/// The server did not keep to its API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerFault {
    Redirect,
    AnswerTooLarge,
    /// A status, code or body the API does not have.
    Unexpected,
    /// An answer whose status and body the API does not name, with that
    /// status.
    Status(u16),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkFault {
    Unreachable,
    /// Here, or at the server, which says so when a body does not arrive.
    Timeout,
    /// The connection broke while a body travelled.
    Interrupted,
}

/// A failed request. No variant carries a token, an email, a code or a body.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApiError {
    #[error("the session ended")]
    SessionEnded,

    #[error("the server refused the login")]
    LoginFailed,

    #[error("the server asks to try again later")]
    Wait {
        retry_after: Option<Duration>,
        /// The HTTP status of the answer.
        status: u16,
    },

    #[error("the {moved:?} head moved to seq {}: pull first", head.seq)]
    PullFirst { moved: Moved, head: Head },

    #[error("the server refused the request: {0:?}")]
    Refused(Refusal),

    #[error("the server did not keep to its API: {0:?}")]
    Server(ServerFault),

    #[error("the network failed: {0:?}")]
    Network(NetworkFault),

    #[error("the request could not be built")]
    Request,
}
