//! How a request ended. Reasons, never texts for the person.

use dbflux_sync::{ChoiceError, RoundError};
use dbflux_sync_client::{
    ApiError, FlowError, KeyringError, OpenError, PullError, Refusal, ServerFault, StoreError,
};
use dbflux_sync_protocol::DeviceId;

use super::{
    failure::Failure,
    state::{FlowKind, Status, StoppedReason},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    Done,
    /// The request makes no sense now. Nothing was done and nothing is queued.
    Refused(Refused),
    Failed(Reason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// Not in the state the flow or sync is in.
    NotNow,
    NoAccount,
    AccountExists,
    /// The person has a flow open: one at a time.
    FlowOpen,
    OtherProcess,
    /// Something unfinished comes first.
    Unfinished(FlowKind),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reason {
    Offline,
    /// With the HTTP status, if the answer had one that says it.
    Server(Option<u16>),
    Stopped(StoppedReason),
    /// Running it again can go better.
    TryAgain,
    ServerAddress,
    DeviceName,
    InviteInvalid,
    AccountExists,
    OtherEmail,
    NeedsDetails,
    /// Positions of the asked words that are wrong, from 1.
    WrongWords(Vec<usize>),
    /// Positions of the typed words that are not in the list, from 1.
    UnknownWords(Vec<usize>),
    WordCount(usize),
    WordsRefused,
    OtherWords,
    WordsChanged,
    NeedsWords,
    BadCode,
    NoRequest,
    NotThisCode,
    CodeTaken,
    Expired {
        /// The device that may have been added, to revoke.
        added: Option<DeviceId>,
    },
    ReplyRefused,
    Revoked,
    RevokedWhileJoining,
    AnsweredByOther {
        added: Option<DeviceId>,
        also: Option<DeviceId>,
    },
    DeviceRefused,
    ApprovalEnded,
    UnknownDevice,
    AlreadyRevoked,
    /// The revocation was sent and may still be stored: it cannot be taken
    /// back, and the worker goes on with it.
    StillRevoking,
    /// How many keys this device does not hold.
    KeysNotHeld(usize),
    SpaceFull,
    /// The system's error.
    Backup(String),
    /// What was shown is not what the account holds any more.
    ChangedElsewhere,
    NewerChoice,
    NotCaughtUp,
    NotSynced,
}

impl From<Status> for Reason {
    fn from(status: Status) -> Self {
        match status {
            Status::ServerError(status) => Self::Server(status),
            Status::Stopped(reason) => Self::Stopped(reason),
            _ => Self::Offline,
        }
    }
}

impl From<Failure> for Reason {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Server { status, .. } => Self::Server(status),
            Failure::Storage => Self::Stopped(StoppedReason::Storage),
            Failure::Stop(reason) => Self::Stopped(reason),
            Failure::Revoked => Self::Revoked,
            Failure::Offline => Self::Offline,
            Failure::Reopen | Failure::RotationDue(_) => Self::TryAgain,
        }
    }
}

impl From<&FlowError> for Reason {
    fn from(error: &FlowError) -> Self {
        match error {
            FlowError::Api(error) | FlowError::Pull(PullError::Api(error)) => of_api(error),
            FlowError::Store(error)
            | FlowError::Pull(PullError::Store(error))
            | FlowError::Open(OpenError::Store(error)) => match error {
                StoreError::Changed => Self::TryAgain,
                _ => Self::Stopped(StoppedReason::Storage),
            },
            FlowError::Keyring(error) => Self::Stopped(StoppedReason::Keyring(*error)),
            FlowError::KeyringNotKept => {
                Self::Stopped(StoppedReason::Keyring(KeyringError::Failed))
            }
            FlowError::KeysGone | FlowError::MemberKeysGone => {
                Self::Stopped(StoppedReason::KeysGone)
            }
            FlowError::OtherChannel => Self::Stopped(StoppedReason::OtherChannel),
            FlowError::OtherServer => Self::Stopped(StoppedReason::Refused),
            FlowError::Crypto(error) => of_crypto(error),
            FlowError::Protocol(
                dbflux_sync_protocol::Error::EnrollmentCodeCharacter
                | dbflux_sync_protocol::Error::EnrollmentCodeLength { .. }
                | dbflux_sync_protocol::Error::EnrollmentCodeTrailingBits,
            ) => Self::BadCode,
            FlowError::StillChanging | FlowError::InProgress | FlowError::LeavingChanged => {
                Self::TryAgain
            }
            FlowError::NeedsInvite => Self::NeedsDetails,
            FlowError::NeedsPhrase => Self::NeedsWords,
            FlowError::OtherEmail => Self::OtherEmail,
            FlowError::Expired { added } => Self::Expired { added: *added },
            FlowError::CodeTaken => Self::CodeTaken,
            FlowError::NoRequest => Self::NoRequest,
            FlowError::NotThisCode => Self::NotThisCode,
            FlowError::ReplyRefused => Self::ReplyRefused,
            FlowError::RevokedWhileJoining => Self::RevokedWhileJoining,
            FlowError::Revoked => Self::Revoked,
            FlowError::AnsweredByOther { added, also } => Self::AnsweredByOther {
                added: *added,
                also: *also,
            },
            FlowError::DeviceRefused => Self::DeviceRefused,
            FlowError::ApprovalStopped => Self::ApprovalEnded,
            FlowError::UnknownDevice => Self::UnknownDevice,
            FlowError::AlreadyRevoked => Self::AlreadyRevoked,
            FlowError::KeysNotHeld(keys) => Self::KeysNotHeld(keys.len()),
            FlowError::WordsRefused => Self::WordsRefused,
            FlowError::OtherWords => Self::OtherWords,
            FlowError::WordsChanged => Self::WordsChanged,
            FlowError::Pull(_) | FlowError::Open(_) | FlowError::Verify(_) => {
                Self::Stopped(StoppedReason::BadData)
            }
            FlowError::Protocol(_) => Self::Stopped(StoppedReason::BadData),
            _ => Self::Stopped(StoppedReason::Refused),
        }
    }
}

impl From<&ChoiceError> for Reason {
    fn from(error: &ChoiceError) -> Self {
        match error {
            ChoiceError::Round(RoundError::Flow(error)) => Self::from(error),
            ChoiceError::Round(RoundError::Storage(_)) | ChoiceError::NotTurnedOn { .. } => {
                Self::Stopped(StoppedReason::Storage)
            }
            ChoiceError::Round(RoundError::Encode(_)) | ChoiceError::Unreadable => {
                Self::Stopped(StoppedReason::BadData)
            }
            ChoiceError::Newer => Self::NewerChoice,
            ChoiceError::ChangedElsewhere
            | ChoiceError::NoLongerOn(_)
            | ChoiceError::PreviewOfAnotherSpace => Self::ChangedElsewhere,
            ChoiceError::NotSyncedHere(_) => Self::NotSynced,
            ChoiceError::CounterAtLimit(_) => Self::Stopped(StoppedReason::Refused),
            ChoiceError::NotCaughtUp => Self::NotCaughtUp,
            ChoiceError::Backup(error) => Self::Backup(error.to_string()),
        }
    }
}

fn of_api(error: &ApiError) -> Reason {
    match error {
        ApiError::Network(_) | ApiError::SessionEnded | ApiError::PullFirst { .. } => {
            Reason::Offline
        }
        ApiError::Wait { status, .. } => Reason::Server(Some(*status)),
        ApiError::Server(ServerFault::Status(status)) => Reason::Server(Some(*status)),
        ApiError::Server(_) => Reason::Server(None),
        ApiError::Refused(Refusal::InviteInvalid) => Reason::InviteInvalid,
        ApiError::Refused(Refusal::AlreadyExists) => Reason::AccountExists,
        ApiError::Refused(Refusal::SpaceFull) => Reason::SpaceFull,
        ApiError::LoginFailed | ApiError::Refused(_) | ApiError::Request => {
            Reason::Stopped(StoppedReason::Refused)
        }
    }
}

fn of_crypto(error: &dbflux_sync_crypto::Error) -> Reason {
    match error {
        dbflux_sync_crypto::Error::PhraseWordCount { count } => Reason::WordCount(*count),
        dbflux_sync_crypto::Error::PhraseUnknownWords { positions } => {
            Reason::UnknownWords(positions.clone())
        }
        dbflux_sync_crypto::Error::PhraseChecksum => Reason::WordsRefused,
        _ => Reason::Stopped(StoppedReason::BadData),
    }
}
