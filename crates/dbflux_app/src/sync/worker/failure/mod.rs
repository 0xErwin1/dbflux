//! What the worker does about an error.

use std::time::Duration;

use dbflux_storage::error::StorageError;
use dbflux_sync::RoundError;
use dbflux_sync_client::{ApiError, FlowError, KeyringError, PullError, Remedy, StoreError};
use dbflux_sync_client::{OpenError, Refusal, ServerFault};
use dbflux_sync_protocol::SpaceId;

use super::state::StoppedReason;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Failure {
    /// The server does not answer, or another try can go better.
    Offline,
    /// The server answers with an error, perhaps with how long to wait.
    Server {
        wait: Option<Duration>,
        status: Option<u16>,
    },
    /// The database of this device failed, and is tried again.
    Storage,
    /// The copy changed under the replica, which is opened again.
    Reopen,
    Stop(StoppedReason),
    Revoked,
    RotationDue(SpaceId),
}

/// A [`Failure`] and what is logged and audited of it. No error of the client,
/// the engine or the storage quotes a secret.
#[derive(Debug)]
pub(super) struct Fault {
    pub(super) failure: Failure,
    pub(super) detail: String,
}

impl Fault {
    pub(super) fn stop(reason: StoppedReason, detail: impl Into<String>) -> Self {
        Self {
            failure: Failure::Stop(reason),
            detail: detail.into(),
        }
    }
}

impl From<FlowError> for Fault {
    fn from(error: FlowError) -> Self {
        Self {
            failure: of_flow(&error),
            detail: error.to_string(),
        }
    }
}

impl From<StoreError> for Fault {
    fn from(error: StoreError) -> Self {
        FlowError::from(error).into()
    }
}

impl From<StorageError> for Fault {
    fn from(error: StorageError) -> Self {
        Self {
            failure: of_storage(&error),
            detail: error.to_string(),
        }
    }
}

impl From<RoundError> for Fault {
    fn from(error: RoundError) -> Self {
        match error {
            RoundError::Flow(error) => error.into(),
            RoundError::Storage(error) => error.into(),
            RoundError::Encode(error) => Self::stop(StoppedReason::BadData, error.to_string()),
        }
    }
}

/// Whether a flow that ended with `error` waits for the person, while rounds go
/// on.
pub(super) fn waits_for_the_person(error: &FlowError) -> bool {
    matches!(
        error.remedy(),
        Remedy::EnterAgain
            | Remedy::EnterAgainOrStartOver
            | Remedy::StartOver
            | Remedy::DecideAboutKeys
            | Remedy::MakeRoom
            | Remedy::Revoke(..)
    )
}

fn of_flow(error: &FlowError) -> Failure {
    match error {
        FlowError::Api(error) | FlowError::Pull(PullError::Api(error)) => of_api(error),
        FlowError::Store(error)
        | FlowError::Pull(PullError::Store(error))
        | FlowError::Open(OpenError::Store(error)) => match error {
            StoreError::Changed => Failure::Reopen,
            StoreError::Failed(_) => Failure::Storage,
            StoreError::Unreadable(_) => Failure::Stop(StoppedReason::Storage),
        },
        FlowError::Keyring(error) => Failure::Stop(StoppedReason::Keyring(*error)),
        FlowError::KeyringNotKept => Failure::Stop(StoppedReason::Keyring(KeyringError::Failed)),
        FlowError::KeysGone | FlowError::MemberKeysGone => Failure::Stop(StoppedReason::KeysGone),
        FlowError::OtherChannel => Failure::Stop(StoppedReason::OtherChannel),
        FlowError::Revoked => Failure::Revoked,
        FlowError::RotationDue(space_id) => Failure::RotationDue(*space_id),
        // A rotation of another device may be halfway.
        FlowError::KeysNotHeld(_)
        | FlowError::StillChanging
        | FlowError::InProgress
        | FlowError::Leaving => Failure::Offline,
        // A rotation of this device waits, as the server had no room for its
        // keys: it is run again with the retry.
        FlowError::RotationPending => Failure::Server {
            wait: None,
            status: None,
        },
        FlowError::Pull(_)
        | FlowError::Open(_)
        | FlowError::Verify(_)
        | FlowError::Crypto(_)
        | FlowError::Protocol(_) => Failure::Stop(StoppedReason::BadData),
        _ => Failure::Stop(StoppedReason::Refused),
    }
}

/// What cannot be read does not get better with another try.
fn of_storage(error: &StorageError) -> Failure {
    match error {
        StorageError::TrackingNewerFormat { .. }
        | StorageError::SyncStateNewerFormat { .. }
        | StorageError::Data(_) => Failure::Stop(StoppedReason::Storage),
        _ => Failure::Storage,
    }
}

fn of_api(error: &ApiError) -> Failure {
    match error {
        ApiError::Network(_) | ApiError::SessionEnded | ApiError::PullFirst { .. } => {
            Failure::Offline
        }
        ApiError::Wait {
            retry_after,
            status,
        } => Failure::Server {
            wait: *retry_after,
            status: Some(*status),
        },
        ApiError::Server(ServerFault::Status(status)) => Failure::Server {
            wait: None,
            status: Some(*status),
        },
        ApiError::Server(_) | ApiError::Refused(Refusal::SpaceFull) => Failure::Server {
            wait: None,
            status: None,
        },
        ApiError::LoginFailed | ApiError::Refused(_) | ApiError::Request => {
            Failure::Stop(StoppedReason::Refused)
        }
    }
}
