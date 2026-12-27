//! What the interface asks of the worker.

use std::fmt;

use dbflux_storage::SyncCollection;
use dbflux_sync::Choice;
use dbflux_sync_client::Notice;
use dbflux_sync_protocol::DeviceId;
use zeroize::Zeroizing;

use super::state::FlowKind;

/// What a person types or is shown and nobody else may see: the 24 words, a
/// code, an email or an invite. It clears itself and does not print.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(Zeroizing<String>);

impl Secret {
    pub fn new(text: impl Into<String>) -> Self {
        Self(Zeroizing::new(text.into()))
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<Zeroizing<String>> for Secret {
    fn from(text: Zeroizing<String>) -> Self {
        Self(text)
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Secret")
    }
}

/// Names a request in the events that answer it. A flow that the request
/// opened keeps its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct RequestId(pub(super) u64);

#[derive(Debug, Clone)]
pub enum Request {
    SyncNow,
    /// Opens a flow.
    Create {
        server: String,
        email: Secret,
        invite: Secret,
        /// Of this device.
        name: String,
    },
    /// Opens a flow. `name` is what the other device shows of this one.
    Join {
        server: String,
        name: String,
    },
    /// Opens a flow.
    Approve {
        code: Secret,
    },
    /// Opens a flow.
    Recover {
        server: String,
        email: Secret,
        words: Secret,
        /// Of this device.
        name: String,
    },
    /// Opens a flow.
    ChangeWords {
        words: Secret,
        seen_by_others: bool,
    },
    /// Opens a flow.
    Revoke {
        device: DeviceId,
    },
    TurnOff {
        delete_local: bool,
        /// Leaves without passing keys on, when the server cannot take them.
        without_server: bool,
    },
    /// Opens a flow: what a first sync of the kinds that wait would do.
    Preview,
    SetKind {
        kind: SyncCollection,
        choice: Choice,
    },
    /// Goes on with something unfinished, which opens a flow.
    Continue(FlowKind),
    Discard(FlowKind),
    /// The person acted on what was told: it is not told again.
    NoticeShown(Notice),
    /// An answer to the step the flow is on.
    Step(RequestId, Step),
    /// The dialog of the flow was closed.
    Cancel(RequestId),
}

#[derive(Debug, Clone)]
pub enum Step {
    /// The words shown were written down.
    WordsWritten,
    /// The words at the positions asked for.
    AskedWords([Secret; 3]),
    CodesMatch,
    CodesDiffer,
    /// The email and invite of a creation, asked for again.
    Details {
        email: Secret,
        invite: Secret,
    },
    /// The 24 words of a recovery that goes on after a restart.
    Words(Secret),
    /// Goes on although this device does not hold every key.
    GiveUpKeys,
    Revoke {
        /// The device deletes its synced data when it connects.
        wipe: bool,
        /// Devices it added that are revoked after it.
        also: Vec<DeviceId>,
    },
    /// Turns on the kinds of the preview.
    Accept,
    TryAgain,
}
