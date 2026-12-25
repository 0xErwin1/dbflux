//! The flows that make a device part of an account: [`create`], [`join`],
//! [`approve`] and [`recover`]. They are values that a UI drives with blocking
//! calls, off its UI thread. A step that needs the person is its own type, so it
//! cannot be skipped, and it holds the message whose code or words were shown.
//!
//! # What survives a cut
//!
//! [`Saved`], in the [`FlowStore`] next to the copy, holds only public and sealed
//! data. The keyring holds the device keys and nothing else. The phrase, the
//! enrollment code, the space keys and the session token stay in memory.
//! [`resume`] is what the next start calls.
//!
//! Without a restart, the same value is run again: what the server may have
//! stored is sent again byte for byte, or found in the chain and not repeated.
//!
//! ## Create
//!
//! | Cut | Keyring | Saved | Server | The next start |
//! |---|---|---|---|---|
//! | Before the words are confirmed | nothing | nothing | nothing | Starts again, with new words |
//! | Before the keys are stored | nothing | `Creating`, not sent | nothing | Drops it: nothing was sent |
//! | Before the account request | keys | `Creating`, not sent | nothing | Asks for the email and invite, sends the saved body |
//! | Account request lost | keys | `Creating`, sent | nothing | The login fails: asks for the email and invite, sends the saved body |
//! | Account answer lost | keys | `Creating`, sent | account | The login works: goes on without the invite |
//! | Device wraps, audit key or first pull | keys | `Creating`, sent | part or all | Sends the same wraps and entry again, pulls |
//! | After the member is saved | keys | `member` | all | A member |
//!
//! ## Join
//!
//! | Cut | Keyring | Saved | Server | The next start |
//! |---|---|---|---|---|
//! | Before [`join::Finishing::run`] saved the confirmed reply | keys, as `joining` | `Joining` | maybe the request, maybe the device | Drops the keys: the code is gone. The person revokes the device if it was added |
//! | After the confirmation, before the keys have their account name | keys, as `joining` | `Joined` with the reply | device | Files the keys under the account, goes on |
//! | Login or first pull | keys | `Joined` with the reply | device | Pulls with the reply as anchor |
//! | After the member is saved | keys | `member` | device | A member |
//!
//! ## Approve
//!
//! | Cut | Saved | Server | The repeat, with the same code |
//! |---|---|---|---|
//! | Before `add_device` | nothing, or the request and its device | request | Compares the device codes again |
//! | After `add_device`, or in the wraps | the device | device, some wraps | Compares again, does not add it twice, wraps what is missing |
//! | After the reply is kept | the reply | maybe the reply | Sends the kept reply again, asks nothing before the account codes |
//! | After the person closed the code | nothing | device, reply | The approval is over |
//!
//! ## Recover
//!
//! | Cut | Keyring | Saved | Server | The next start |
//! |---|---|---|---|---|
//! | Before the keys are stored | nothing | `Recovering` | nothing | Drops it: nothing was added |
//! | Before or at `add_device` | keys | `Recovering` | maybe the device | Asks for the words, adds it if it is not there |
//! | After `add_device`, before the wraps to this device are stored | keys | `Recovering` | device | Asks for the words: only they open the space keys, which are stored nowhere |
//! | After those wraps are stored | keys | `Recovering`, wraps stored | device, wraps | No words needed: pulls |
//! | After the member is saved | keys | `member` | all | A member |

/// A flow holds secrets: its `Debug` says only what it is.
macro_rules! opaque_debug {
    ($($name:ident),+) => {
        $(impl std::fmt::Debug for $name {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.debug_struct(stringify!($name)).finish_non_exhaustive()
            }
        })+
    };
}

pub mod approve;
mod build;
pub mod create;
pub mod join;
mod keys;
pub mod recover;
mod resume;

#[cfg(test)]
mod tests;

use std::{sync::Arc, time::Duration};

use dbflux_sync_crypto::DeviceKeys;
use dbflux_sync_protocol::{
    AccountId, DeviceEntry, DeviceId, EnrollmentReply, RequestId, SealedEnrollment,
};
use serde::{Deserialize, Serialize};

use crate::{
    client::Client,
    copy::{CopyStore, StoreError},
    error::ApiError,
    keyring::{KeyRef, Keyring, KeyringError},
    replica::{OpenError, PullError, Replica},
    session::{Session, SignerKeys},
};

pub use keys::{KeyFault, LostKey};
pub use resume::{Resumed, resume};

/// What went wrong. No variant carries a phrase, a code, a key, an email or an
/// invite.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FlowError {
    #[error(transparent)]
    Api(#[from] ApiError),
    #[error(transparent)]
    Pull(#[from] PullError),
    #[error(transparent)]
    Open(#[from] OpenError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Keyring(#[from] KeyringError),
    #[error("the keyring did not give back what it stored")]
    KeyringNotKept,
    #[error(transparent)]
    Crypto(#[from] dbflux_sync_crypto::Error),
    #[error(transparent)]
    Protocol(#[from] dbflux_sync_protocol::Error),
    /// What the server shows, or what was about to be sent, breaks a rule.
    #[error(transparent)]
    Verify(#[from] dbflux_sync_verify::Error),
    #[error("sync is already set up or being set up on this copy")]
    InProgress,
    #[error("this device is not part of an account")]
    NotMember,
    #[error("the email and the invite are needed to create the account")]
    NeedsInvite,
    #[error("the 24 words are needed to go on")]
    NeedsPhrase,
    /// The keys this flow or account needs are no longer in the keyring.
    #[error("the keys of this device are gone")]
    KeysGone,
    #[error("the code expired")]
    Expired,
    #[error("the server already holds another request under this code")]
    CodeTaken,
    #[error("there is no request for this code: it is mistyped or expired")]
    NoRequest,
    #[error("the request does not open with this code")]
    NotThisCode,
    #[error("the reply did not pass the checks")]
    ReplyRefused,
    #[error("this device was revoked before it finished joining")]
    RevokedWhileJoining,
    #[error("this device is revoked")]
    Revoked,
    /// The server holds a reply that this device did not write. `added` is the
    /// device this approval may have added, to revoke.
    #[error("another device answered this code")]
    AnsweredByOther { added: Option<DeviceId> },
    #[error("the account already has another device under the id of the request")]
    DeviceRefused,
    #[error("these words do not open this account")]
    WordsRefused,
    #[error("the 24 words changed while this device was recovering")]
    WordsChanged,
}

/// What a screen offers after a [`FlowError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Remedy {
    /// Run the same step again.
    TryAgain,
    /// Run it again after this long.
    TryAfter(Duration),
    /// Ask the person for the input again: invite, words or code.
    EnterAgain,
    /// Drop the flow and start over, with a new code or new words.
    StartOver,
    /// The person fixes the keyring, then the step runs again.
    FixKeyring,
    /// Revoke this device from an active one.
    Revoke(DeviceId),
    /// Nothing here helps: tell the person.
    Stop,
}

impl FlowError {
    pub fn remedy(&self) -> Remedy {
        match self {
            Self::Api(error) | Self::Pull(PullError::Api(error)) => match error {
                ApiError::Network(_) | ApiError::SessionEnded => Remedy::TryAgain,
                ApiError::Wait {
                    retry_after: Some(wait),
                } => Remedy::TryAfter(*wait),
                ApiError::Wait { retry_after: None } | ApiError::PullFirst { .. } => {
                    Remedy::TryAgain
                }
                ApiError::Refused(crate::Refusal::InviteInvalid)
                | ApiError::Refused(crate::Refusal::AlreadyExists) => Remedy::EnterAgain,
                _ => Remedy::Stop,
            },
            Self::Pull(PullError::Anchor(crate::AnchorError::ReplyNotReached(_)))
            | Self::Store(_)
            | Self::Pull(PullError::Store(_)) => Remedy::TryAgain,
            Self::Keyring(_) | Self::KeyringNotKept => Remedy::FixKeyring,
            Self::NeedsInvite
            | Self::NeedsPhrase
            | Self::NoRequest
            | Self::NotThisCode
            | Self::WordsRefused
            | Self::WordsChanged => Remedy::EnterAgain,
            Self::Expired | Self::CodeTaken | Self::ReplyRefused | Self::RevokedWhileJoining => {
                Remedy::StartOver
            }
            Self::AnsweredByOther { added: Some(added) } => Remedy::Revoke(*added),
            _ => Remedy::Stop,
        }
    }
}

/// An account this device is part of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub account_id: AccountId,
    pub device_id: DeviceId,
}

/// Everything the flows keep between starts. It is public or sealed data only,
/// and an application stores it as it is, for example as JSON.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Saved {
    pub(crate) member: Option<Member>,
    pub(crate) enrolling: Option<Enrolling>,
    pub(crate) approval: Option<ApprovalRecord>,
}

impl Saved {
    pub fn member(&self) -> Option<Member> {
        self.member
    }

    /// The request of an approval that was not finished, and the device it may
    /// have added. It goes on when the person enters the code again.
    pub fn approval(&self) -> Option<(RequestId, DeviceId)> {
        self.approval
            .as_ref()
            .map(|approval| (approval.request_id, approval.device.device_id))
    }
}

/// A flow that makes this device part of an account and did not end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Enrolling {
    Creating(Box<create::CreateRecord>),
    /// Waiting for the reply or for the person to confirm its code.
    Joining {
        device_id: DeviceId,
    },
    /// The account codes were confirmed: the reply is the anchor of the first
    /// pull.
    Joined {
        member: Member,
        reply: EnrollmentReply,
    },
    Recovering(Box<recover::RecoverRecord>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ApprovalRecord {
    pub(crate) request_id: RequestId,
    pub(crate) device: DeviceEntry,
    /// Kept before it is sent: only this one is this device's own.
    pub(crate) reply: Option<SealedEnrollment>,
}

/// Where [`Saved`] is kept, next to the copy. One account per store.
pub trait FlowStore: Send + Sync {
    /// The last saved value, or the default before the first.
    fn load(&self) -> Result<Saved, StoreError>;

    /// Replaces the saved value, all or nothing. It is durable on return.
    fn save(&self, saved: &Saved) -> Result<(), StoreError>;
}

/// What the flows work with: the server, the keyring and the saved state.
#[derive(Clone)]
pub struct Host {
    pub(crate) client: Client,
    channel: String,
    keyring: Arc<dyn Keyring>,
    store: Arc<dyn FlowStore>,
}

impl Host {
    /// `channel` is the release channel of the application, which keeps the
    /// entries of its builds apart.
    pub fn new(
        client: Client,
        channel: impl Into<String>,
        keyring: Arc<dyn Keyring>,
        store: Arc<dyn FlowStore>,
    ) -> Self {
        Self {
            client,
            channel: channel.into(),
            keyring,
            store,
        }
    }

    pub fn saved(&self) -> Result<Saved, FlowError> {
        Ok(self.store.load()?)
    }

    /// A session of this device, with its keys from the keyring.
    pub fn session(&self, member: Member) -> Result<Session, FlowError> {
        let keys = self.keys(&self.key_of(member))?;

        Ok(self.device_session(member, keys))
    }

    /// The verified copy of a member. It takes a time that grows with the copy.
    pub fn replica<S: CopyStore>(&self, member: Member, copy: S) -> Result<Replica<S>, FlowError> {
        let device = self.keys(&self.key_of(member))?.entry(member.device_id);

        Ok(Replica::open(member.account_id, device, None, copy)?)
    }

    pub(crate) fn device_session(&self, member: Member, keys: DeviceKeys) -> Session {
        let signer = SignerKeys::Device {
            device_id: member.device_id,
            keys,
        };

        Session::new(self.client.clone(), member.account_id, signer)
    }

    pub(crate) fn key_of(&self, member: Member) -> KeyRef {
        KeyRef::new(&self.channel, member.account_id, member.device_id)
    }

    pub(crate) fn joining_key(&self, device_id: DeviceId) -> KeyRef {
        KeyRef::joining(&self.channel, device_id)
    }

    /// Stores the keys and reads them back: nothing is sent that relies on an
    /// entry the keyring does not give.
    pub(crate) fn keep_keys(&self, key: &KeyRef, keys: &DeviceKeys) -> Result<(), FlowError> {
        let text = keys.export();
        self.keyring.store(key, &text)?;

        match self.keyring.load(key) {
            Ok(held) if *held == *text => Ok(()),
            Ok(_) | Err(KeyringError::NotFound) => Err(FlowError::KeyringNotKept),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn keys(&self, key: &KeyRef) -> Result<DeviceKeys, FlowError> {
        match self.keyring.load(key) {
            Ok(text) => Ok(DeviceKeys::import(&text)?),
            Err(KeyringError::NotFound) => Err(FlowError::KeysGone),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn drop_keys(&self, key: &KeyRef) -> Result<(), FlowError> {
        match self.keyring.delete(key) {
            Ok(()) | Err(KeyringError::NotFound) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn update(&self, change: impl FnOnce(&mut Saved)) -> Result<(), FlowError> {
        let mut saved = self.store.load()?;
        change(&mut saved);

        Ok(self.store.save(&saved)?)
    }

    /// A new flow starts only on a copy with no account and no other flow.
    pub(crate) fn require_free(&self) -> Result<(), FlowError> {
        let saved = self.saved()?;

        if saved.member.is_some() || saved.enrolling.is_some() {
            return Err(FlowError::InProgress);
        }

        Ok(())
    }

    /// The flow ended well: from now on this device is a member.
    pub(crate) fn finish(&self, member: Member) -> Result<(), FlowError> {
        self.update(|saved| {
            saved.member = Some(member);
            saved.enrolling = None;
        })
    }

    /// Removes the keys of a flow that will not end, then the flow itself.
    pub(crate) fn forget(&self, key: &KeyRef) -> Result<(), FlowError> {
        self.drop_keys(key)?;
        self.update(|saved| saved.enrolling = None)
    }
}

opaque_debug!(Host);
