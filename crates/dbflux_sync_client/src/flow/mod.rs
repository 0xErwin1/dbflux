//! The flows that make a device part of an account, [`create`], [`join`],
//! [`approve`] and [`recover`], and those of a member: [`change`] of the 24
//! words, [`rotate`] of the records and audit keys, [`wrap`] of the keys that
//! lack a wrap, [`revoke`] of another device, and [`leave`], by which this
//! device stops being part of the account. They are values that a UI
//! drives with blocking calls, off its UI thread. A step that needs the person
//! is its own type, so it cannot be skipped, and it holds the message whose code
//! or words were shown.
//!
//! # What survives a cut
//!
//! [`Saved`], in the [`FlowStore`] next to the copy, holds only public and sealed
//! data, the release channel that wrote it and the server it is on: another
//! channel gets [`FlowError::OtherChannel`], a host of another server gets
//! [`FlowError::OtherServer`], and neither changes or sends anything. The keyring holds the device
//! keys and nothing else. The phrase, the enrollment code, the space keys and the
//! session token stay in memory. [`resume`] is what the next start calls.
//!
//! Without a restart, the same value is run again: what the server may have
//! stored is sent again byte for byte, or found in the chain and not repeated.
//!
//! A save that forgets a flow also saves what the person has to act on because
//! of it, as a [`Notice`]: see [`Saved::notices`].
//!
//! A flow is saved before its keys are stored, and both before a request that
//! needs them. An entry of the keyring that does not import counts as gone.
//!
//! It is dropped in this order: keys, copy, record. A drop that fails part way
//! leaves the record, which still names what is left, and is done again by the
//! same value, by [`resume`] or, for a join that was not confirmed, by
//! [`join::start`]. A member is dropped only by [`leave`], in the same order.
//!
//! The values of one join can be held apart: an older request or reply only
//! drops a join that is still not confirmed, and dropping one and
//! [`join::Finishing::run`] exclude each other. The one that comes second gets
//! [`FlowError::InProgress`] at once: it never waits for the other, which may
//! be in a request.
//!
//! One flow holds a copy at a time, and a step is saved only while the record is
//! its own. Only one process at a time may run flows or [`resume`] on a store:
//! nothing here locks it. Inside a process, [`resume`] gives
//! [`Resumed::Running`] for a flow whose value lives.
//!
//! ## Create
//!
//! | Cut | Keyring | Saved | Server | The next start |
//! |---|---|---|---|---|
//! | Before the words are confirmed | nothing | nothing | nothing | Starts again, with new words |
//! | Before the keys are stored | nothing | `Creating`, not sent | nothing | Drops it: nothing was sent |
//! | Before the account request | keys | `Creating`, not sent | nothing | Asks for the email and invite, sends the saved body |
//! | Account request lost | keys | `Creating`, sent | nothing | The login fails: asks for the email and invite, sends the saved body |
//! | Account answer lost | keys | `Creating`, sent | account | The login works: goes on without the invite. An email given now must be the account's |
//! | Keys gone at any of these | nothing | `Creating` | maybe the account | Not sent: drops it. Sent, or keys gone after the resume: [`FlowError::KeysGone`], abandon it |
//! | Device wraps, audit key or first pull | keys | `Creating`, sent | part or all | Pulls, sends the same wraps and entry again. A key that another device retired is left out. If another device wrote to the space or changed the words, its audit key stays, or a new one is introduced |
//! | After the member is saved | keys | `member` | all | A member |
//!
//! ## Join
//!
//! | Cut | Keyring | Saved | Server | The next start |
//! |---|---|---|---|---|
//! | Before [`join::Finishing::run`] saved the confirmed reply | keys, as `joining` | `Joining` | maybe the request, maybe the device | Drops the keys: the code is gone. The person revokes the device if it was added |
//! | After the confirmation, before the keys have their account name | keys, as `joining` | `Joined` with the reply | device | Files the keys under the account, goes on |
//! | Login or first pull | keys | `Joined` with the reply | device | Pulls with the reply as anchor. A refused login, or an account that does not hold the reply, drops it |
//! | After the member is saved | keys | `member` | device | A member |
//!
//! ## Approve
//!
//! One approval is saved at a time.
//!
//! A value of an approval that was started before an approval ended does
//! nothing: it gets [`FlowError::ApprovalStopped`], and the person starts over
//! with the code.
//!
//! A second device under the code of a saved approval stops it, and names the
//! first one, also while its addition is on its way: a kept reply is sent only
//! for the device that was confirmed. What ends an approval by itself ends only
//! that one.
//!
//! | Cut | Saved | Server | The repeat, with the same code |
//! |---|---|---|---|
//! | Before `add_device` | nothing, or the request and its device | request | Compares the device codes again |
//! | After `add_device`, or in the wraps | the device | device, some wraps | Compares again, does not add it twice, wraps what is missing. If the request is gone, names the device to revoke |
//! | After the reply is kept | the reply and the keys it lacks | maybe the reply | Sends the kept reply again, asks nothing before the account codes |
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
//!
//! Words that change before the end stop the flow: it is abandoned, which names
//! the device to revoke, and started again with the new ones. A resumed flow
//! answers the new ones with [`FlowError::OtherWords`], for the same way out.
//!
//! ## Change the words
//!
//! A member stays one through all of it. One change is saved at a time, and one
//! value of it lives at a time in a process: meanwhile [`change::start`] and
//! [`change::resumed`] say that it runs.
//!
//! The value of a flow of a member can outlive the account it was made for. It
//! then writes nothing into the store and gets [`FlowError::NotMember`].
//!
//! | Cut | Saved | Server | The next start |
//! |---|---|---|---|
//! | Before the entry is signed | nothing | nothing | The present words are in force: start again |
//! | Saved, before or at the request | the entry | nothing, or the entry later | Either may be: [`change::resumed`] sends it again with its wraps, no words needed |
//! | Answer lost | the entry | the entry | The chain has the new words |
//! | After the outcome, before [`change::Changing::close`] | the entry | the entry | [`change::resumed`] gives the same outcome |
//! | Closed before an outcome | the entry, as stopped | nothing, or the entry later | A new change says that the words of the stopped one may work too, and [`change::Words::Earlier`] if they do. Its [`change::start`] saves the rotation if words that may have been seen were replaced |
//!
//! ## Rotate
//!
//! What is saved is which keys are old, never what was done. It can be saved by
//! [`rotate::start`] or by the save of [`change::Changing::close`] that ends a
//! change of words which may have been seen. [`rotate::resumed`] goes on with
//! it, and the same value can be run again.
//!
//! A run ends on what it has read after its last pull, or with
//! [`FlowError::StillChanging`] if the heads keep moving. A full space keeps the
//! rotation: see [`Remedy::MakeRoom`].
//!
//! | Cut | Saved | Server | The next run |
//! |---|---|---|---|
//! | Before it is saved | nothing | nothing | None is due |
//! | At the new key | what is old | nothing, or the key with its wraps | Uses it, or makes another one: its private half was saved nowhere |
//! | At a commit | what is old | some records under the new key | Reads the feed, seals again what is still under an old key. The same run does so after a commit that did not arrive, with half as much |
//! | At the retiring of a key | what is old | the key retired or not | Retires it if it is not |
//! | At the wraps at the end | what is old | every key replaced | Passes the wraps again |
//! | After the end | nothing, or what could not be done until it is closed | all | Nothing, or tries the old keys that are left |
//!
//! ## Revoke
//!
//! One revocation is saved at a time, from the decision of the person until the
//! verified chain has it. It is never taken from the answer of a server. One
//! value of it lives at a time in a process: meanwhile [`revoke::resumed`] gives
//! [`revoke::Pending::Running`].
//!
//! | Cut | Saved | Server | The next start |
//! |---|---|---|---|
//! | Before the decision | nothing | nothing | Nothing to do |
//! | At the wraps | the decision | maybe some wraps | [`revoke::resumed`] sends them again, then the entry |
//! | Saved, at the entry | the decision, the entry's seq | maybe the revocation | Pulls: done if the chain has it, else signs again with new cutoffs |
//! | The entry was refused | the decision, and the seq of an earlier unanswered one | nothing of this one | Signs again |
//! | After the chain has it | the decision, or the rotation | revoked | One save forgets the decision and makes the rotation due. [`revoke::left_by`] says again what the device left |
//! | Between two devices of one decision | the decision of the next one, and the rotation | the first revoked | That save put the next in its place: [`revoke::resumed`] gives it |
//! | [`revoke::Revoking::close`], cut | the decision | maybe some wraps to the target | [`revoke::resumed`] gives it: cancel or run it again |
//! | [`revoke::Revoking::close`], overtaken by a revocation of the target | the decision | revoked | [`revoke::resumed`] gives it: run it to its end |
//! | [`revoke::Revoking::close`] | nothing, or the decision while an unanswered entry may still be stored | the wraps the target missed | The same |
//!
//! ## Turn off
//!
//! [`leave::turn_off`] saves nothing: after a cut it is run again. A device is
//! not revoked by it. [`leave::Leaving::finish`] deletes nothing if what is not
//! finished is no longer what was told. From its save on every other flow of the
//! account gets [`FlowError::Leaving`].
//!
//! | Cut | Keyring | Copy | Saved | The next start |
//! |---|---|---|---|---|
//! | While passing the keys on | keys | copy | `member` | A member |
//! | Before [`leave::Leaving::finish`] saved | keys | copy | `member` | A member |
//! | While deleting, keys still there | keys | copy | `member`, `leaving` | [`resume`] deletes the rest and gives [`Resumed::Nothing`]. [`leave::cancel`] keeps the account instead |
//! | While deleting, keys gone | nothing | maybe the copy | `member`, `leaving` | [`resume`] deletes the rest; nothing cancels it |
//!
//! [`wrap::wrap_missing`] saves nothing: after a cut it is run again, and the
//! server ignores what it already has.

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
pub(crate) mod build;
pub mod change;
pub mod create;
pub mod join;
mod keys;
pub mod leave;
mod notice;
pub mod recover;
mod resume;
pub mod revoke;
pub mod rotate;
mod running;
mod words;
pub mod wrap;

#[cfg(test)]
pub(crate) mod tests;

use std::{sync::Arc, time::Duration};

use dbflux_sync_crypto::DeviceKeys;
use dbflux_sync_protocol::{
    AccountId, DeviceEntry, DeviceId, EnrollmentReply, Origin, RequestId, SealedEnrollment, SpaceId,
};
use serde::{Deserialize, Serialize};

use crate::{
    client::Client,
    copy::{CopyStore, StoreError},
    error::{ApiError, Refusal},
    keyring::{KeyRef, Keyring, KeyringError},
    replica::{OpenError, PullError, Pulled, Replica},
    session::{Session, SignerKeys},
};

pub use keys::{KeyFault, LostKey};
pub use notice::{Notice, notice_shown};
pub use resume::{Resumed, resume};
pub(crate) use running::Running;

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
    /// An account or another flow holds this copy, the flow of this value is
    /// no longer the saved one, or another call is finishing or dropping it.
    #[error("sync is already set up or being set up on this copy")]
    InProgress,
    /// A rotation found more to do each time it was about to end, or others
    /// wrote each time a revocation was about to be taken.
    #[error("other devices kept writing: run it again")]
    StillChanging,
    #[error("another approval is not finished")]
    ApprovalPending,
    /// An approval was closed or ended since this one was started: enter the
    /// code again.
    #[error("an approval was ended meanwhile: enter the code again")]
    ApprovalStopped,
    /// A change of the words is saved and its outcome is not known: its
    /// present words and its new ones are both to be kept, which a second
    /// window says too. See [`change::resumed`].
    #[error("another change of the 24 words is not finished")]
    ChangePending,
    /// Keys that this device cannot open, so the new words would not open them
    /// either: what is under them is lost to recovery if the person goes on.
    /// Nothing is given up without [`change::Changing::give_up`].
    #[error("this device does not hold every key of the account")]
    KeysNotHeld(Vec<LostKey>),
    #[error("sync was set up here by another release channel")]
    OtherChannel,
    /// The account or the flow that is saved here is on another server.
    #[error("sync was set up here with another server")]
    OtherServer,
    #[error("the account was created under the email given before")]
    OtherEmail,
    /// The keys of a member are no longer in the keyring.
    #[error("the keys of this member device are gone")]
    MemberKeysGone,
    #[error("this device is not part of an account")]
    NotMember,
    #[error("the email and the invite are needed to create the account")]
    NeedsInvite,
    #[error("the 24 words are needed to go on")]
    NeedsPhrase,
    /// The keys this flow or account needs are no longer in the keyring.
    #[error("the keys of this device are gone")]
    KeysGone,
    /// `added` is the device an approval may have added, to revoke.
    #[error("the code expired")]
    Expired { added: Option<DeviceId> },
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
    /// The server holds a reply that this device did not write, or a second
    /// device used the code of this approval. `added` is the device this
    /// approval may have added, to revoke. `also` is a second one: the device
    /// this window added, when another one replaced the record meanwhile.
    #[error("another device answered this code")]
    AnsweredByOther {
        added: Option<DeviceId>,
        also: Option<DeviceId>,
    },
    #[error("the account already has another device under the id of the request")]
    DeviceRefused,
    /// A device does not revoke itself: that is turning sync off.
    #[error("a device cannot revoke itself")]
    OwnDevice,
    #[error("the account has no such device")]
    UnknownDevice,
    #[error("the device is already revoked")]
    AlreadyRevoked,
    #[error("another revocation is not finished")]
    RevocationPending,
    /// The person chose to leave the account and what this device has of it is
    /// not deleted yet. See [`leave`].
    #[error("this device is leaving the account")]
    Leaving,
    /// What is not finished here is no longer what the person was told, so
    /// nothing was deleted: ask for a new [`leave::Leaving`].
    #[error("what is not finished here changed: look again")]
    LeavingChanged,
    #[error("a rotation of the keys is not finished")]
    RotationPending,
    /// The newest records key of the space does not know the newest
    /// revocation, so the revoked device holds it: nothing is sealed under it.
    #[error("the records key of the space is to be replaced first")]
    RotationDue(SpaceId),
    /// The verified chain does not revoke this device.
    #[error("this device is not revoked")]
    NotRevoked,
    #[error("these words do not open this account")]
    WordsRefused,
    /// A recovery takes no other words than the ones it started with. New
    /// ones need a new recovery, after [`recover::Recovering::abandon`].
    #[error("these are not the words this recovery started with")]
    OtherWords,
    /// For a recovery, [`recover::Recovering::abandon`] gives the device that
    /// may have been added.
    #[error("the 24 words changed meanwhile")]
    WordsChanged,
}

/// What a screen offers after a [`FlowError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Remedy {
    /// Run the same step again. After [`StoreError::Changed`] from the copy,
    /// on a replica that was opened again.
    TryAgain,
    /// Run it again after this long.
    TryAfter(Duration),
    /// Ask the person for the input again: invite, email, words or code.
    EnterAgain,
    /// Ask for the input again, and also offer what [`Remedy::StartOver`]
    /// does: a flow takes no other words than the ones it started with.
    EnterAgainOrStartOver,
    /// Drop the flow, close the approval or close the change, if there is one,
    /// and start over with a new code or new words.
    StartOver,
    /// The person fixes the keyring, then the step runs again.
    FixKeyring,
    /// Call [`resume`] and show what it gives.
    Resume,
    /// Close the approval that is saved, with [`approve::close`], which gives
    /// the device it may have added.
    CloseApproval,
    /// Call [`change::resumed`] and go on with what it gives.
    FinishChange,
    /// Call [`revoke::resumed`] and go on with what it gives.
    FinishRevocation,
    /// Run what [`rotate::resumed`] gives, or close it.
    FinishRotation,
    /// Run what [`rotate::start`] gives for this space.
    StartRotation(SpaceId),
    /// Offer [`leave::forget`], which only the person chooses.
    ForgetAccount,
    /// Run [`leave::revoked`].
    LeaveRevoked,
    /// Show the keys. The person runs the step on a device that holds them, or
    /// decides to give them up.
    DecideAboutKeys,
    /// Revoke this device from an active one, and the second one too.
    Revoke(DeviceId, Option<DeviceId>),
    /// Call [`resume`], which finishes deleting, or [`leave::cancel`] while the
    /// keys are there.
    FinishLeaving,
    /// The space is full. Keep the flow: tell the person, who asks the
    /// operator of the server for room, or deletes something where stored bytes
    /// are what is full. Then run it again.
    MakeRoom,
    /// Nothing here helps: tell the person, and drop the flow, close the
    /// approval or close the change if there is one.
    Stop,
}

impl FlowError {
    pub fn remedy(&self) -> Remedy {
        match self {
            Self::Api(error) | Self::Pull(PullError::Api(error)) => api_remedy(error),
            Self::Store(error)
            | Self::Pull(PullError::Store(error))
            | Self::Open(OpenError::Store(error)) => store_remedy(error),
            Self::Keyring(_) | Self::KeyringNotKept => Remedy::FixKeyring,
            Self::Crypto(
                dbflux_sync_crypto::Error::PhraseWordCount { .. }
                | dbflux_sync_crypto::Error::PhraseUnknownWords { .. }
                | dbflux_sync_crypto::Error::PhraseChecksum,
            )
            | Self::Protocol(
                dbflux_sync_protocol::Error::EnrollmentCodeCharacter
                | dbflux_sync_protocol::Error::EnrollmentCodeLength { .. }
                | dbflux_sync_protocol::Error::EnrollmentCodeTrailingBits,
            )
            | Self::NeedsInvite
            | Self::NeedsPhrase
            | Self::ApprovalStopped
            | Self::NoRequest
            | Self::NotThisCode
            | Self::WordsRefused
            | Self::OtherEmail => Remedy::EnterAgain,
            Self::OtherWords => Remedy::EnterAgainOrStartOver,
            Self::Expired { added: Some(added) } => Remedy::Revoke(*added, None),
            Self::AnsweredByOther {
                added: Some(added),
                also,
            } => Remedy::Revoke(*added, *also),
            Self::Expired { added: None }
            | Self::AnsweredByOther { added: None, .. }
            | Self::CodeTaken
            | Self::ReplyRefused
            | Self::RevokedWhileJoining
            | Self::DeviceRefused
            | Self::WordsChanged
            | Self::KeysGone => Remedy::StartOver,
            Self::StillChanging | Self::LeavingChanged => Remedy::TryAgain,
            Self::Leaving => Remedy::FinishLeaving,
            Self::InProgress => Remedy::Resume,
            Self::ApprovalPending => Remedy::CloseApproval,
            Self::ChangePending => Remedy::FinishChange,
            Self::KeysNotHeld(_) => Remedy::DecideAboutKeys,
            Self::RevocationPending => Remedy::FinishRevocation,
            Self::RotationPending => Remedy::FinishRotation,
            Self::RotationDue(space_id) => Remedy::StartRotation(*space_id),
            Self::MemberKeysGone => Remedy::ForgetAccount,
            Self::Revoked => Remedy::LeaveRevoked,
            _ => Remedy::Stop,
        }
    }
}

fn store_remedy(error: &StoreError) -> Remedy {
    match error {
        StoreError::Changed | StoreError::Failed(_) => Remedy::TryAgain,
        StoreError::Unreadable(_) => Remedy::Stop,
    }
}

fn api_remedy(error: &ApiError) -> Remedy {
    match error {
        ApiError::Network(_) | ApiError::SessionEnded | ApiError::PullFirst { .. } => {
            Remedy::TryAgain
        }
        ApiError::Wait { retry_after, .. } => {
            retry_after.map_or(Remedy::TryAgain, Remedy::TryAfter)
        }
        ApiError::Refused(Refusal::InviteInvalid | Refusal::AlreadyExists) => Remedy::EnterAgain,
        ApiError::Refused(Refusal::SpaceFull) => Remedy::MakeRoom,
        _ => Remedy::Stop,
    }
}

/// An account this device is part of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub account_id: AccountId,
    pub device_id: DeviceId,
}

/// An [`Origin`] as text, read back through its own checks.
mod stored_origin {
    use dbflux_sync_protocol::Origin;
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    pub(super) fn serialize<S: Serializer>(
        origin: &Option<Origin>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        origin.as_ref().map(Origin::as_str).serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Origin>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(Origin::new)
            .transpose()
            .map_err(D::Error::custom)
    }
}

/// Everything the flows keep between starts. It is public or sealed data only,
/// and an application stores it as it is, for example as JSON.
///
/// A field added to it, or to a record inside it, needs a default
/// (`#[serde(default)]`): devices hold states without it, and a state that does
/// not read stops their sync.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Saved {
    /// The release channel that wrote it, `None` while it holds nothing.
    pub(crate) channel: Option<String>,
    /// The server of the account or of the flow, `None` while there is neither.
    #[serde(default, with = "stored_origin")]
    pub(crate) origin: Option<Origin>,
    pub(crate) member: Option<Member>,
    pub(crate) enrolling: Option<Enrolling>,
    pub(crate) approval: Option<ApprovalRecord>,
    /// Counts the approvals that ended, so that a value made before one of them
    /// did takes none up again.
    pub(crate) approvals_ended: u64,
    pub(crate) change: Option<change::ChangeRecord>,
    /// Changes closed before their outcome: see [`change`].
    pub(crate) stopped: Vec<change::ChangeRecord>,
    /// The rotation that is due or under way: see [`rotate`].
    pub(crate) rotation: Option<rotate::RotationRecord>,
    /// The revocation that is not in the chain yet: see [`revoke`].
    pub(crate) revocation: Option<revoke::RevocationRecord>,
    /// This device is deleting what it has of the account: see [`leave`].
    pub(crate) leaving: bool,
    /// What the person was not yet shown: see [`Saved::notices`].
    pub(crate) notices: Vec<Notice>,
}

impl Saved {
    pub fn member(&self) -> Option<Member> {
        self.member
    }

    /// Whether there is an account or a flow, which notices alone are not.
    fn holds(&self) -> bool {
        self.member.is_some()
            || self.enrolling.is_some()
            || self.approval.is_some()
            || self.change.is_some()
            || !self.stopped.is_empty()
            || self.rotation.is_some()
            || self.revocation.is_some()
            || self.leaving
    }

    /// An account or a flow on no server, which no build with flows writes:
    /// nothing goes on from it, see [`Host::saved`].
    pub fn lacks_origin(&self) -> bool {
        self.holds() && self.origin.is_none()
    }

    /// The unfinished flow that makes this device part of an account, if one is
    /// saved.
    pub fn enrolment(&self) -> Option<Enrolment> {
        self.enrolling.as_ref().map(|flow| match flow {
            Enrolling::Creating(_) => Enrolment::Creating,
            Enrolling::Joining { .. } | Enrolling::Joined { .. } => Enrolment::Joining,
            Enrolling::Recovering(_) => Enrolment::Recovering,
        })
    }

    /// The server the saved account or flow is on.
    pub fn origin(&self) -> Option<&Origin> {
        self.origin.as_ref()
    }

    /// The member, unless this device is leaving the account: then no flow of
    /// a member goes on.
    pub(crate) fn staying(&self) -> Result<Member, FlowError> {
        if self.leaving {
            return Err(FlowError::Leaving);
        }

        self.member.ok_or(FlowError::NotMember)
    }

    /// A value of a flow outlives the account it was made for.
    fn require(&self, member: Member) -> Result<(), FlowError> {
        if self.staying()? != member {
            return Err(FlowError::NotMember);
        }

        Ok(())
    }

    /// Gives the device of the approval it ended.
    pub(crate) fn end_approval(
        &mut self,
        ends: impl FnOnce(&ApprovalRecord) -> bool,
    ) -> Option<DeviceId> {
        let ended = self.approval.take_if(|approval| ends(approval))?;
        self.approvals_ended += 1;

        Some(ended.device.device_id)
    }

    /// The request of an approval that was not finished, and the device it may
    /// have added. It goes on when the person enters the code again.
    pub fn approval(&self) -> Option<(RequestId, DeviceId)> {
        self.approval
            .as_ref()
            .map(|approval| (approval.request_id, approval.device.device_id))
    }
}

/// What kind of flow that makes this device part of an account is saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Enrolment {
    Creating,
    Joining,
    Recovering,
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

impl Enrolling {
    pub(crate) fn device_id(&self) -> DeviceId {
        match self {
            Self::Creating(record) => record.member().device_id,
            Self::Joining { device_id } => *device_id,
            Self::Joined { member, .. } => member.device_id,
            Self::Recovering(record) => record.member().device_id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ApprovalRecord {
    pub(crate) request_id: RequestId,
    pub(crate) device: DeviceEntry,
    /// Kept before it is sent: only this one is this device's own.
    pub(crate) reply: Option<SealedEnrollment>,
    /// The keys the reply could not pass on.
    pub(crate) unopened: Vec<LostKey>,
}

/// Where [`Saved`] is kept, next to the copy. One account per store.
pub trait FlowStore: Send + Sync {
    /// The last saved value, or the default before the first.
    fn load(&self) -> Result<Saved, StoreError>;

    /// Replaces `base` with `saved`, all or nothing, and is durable on return.
    /// It fails with [`StoreError::Changed`] unless the store holds `base`,
    /// compared as a value in the same transaction as the write. A store that
    /// holds nothing holds the default.
    fn save(&self, base: &Saved, saved: &Saved) -> Result<(), StoreError>;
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

    /// Fails with [`FlowError::OtherChannel`] on what another release channel
    /// saved, and with [`FlowError::OtherServer`] on what is on another server,
    /// and so does every step that reads or writes it.
    pub fn saved(&self) -> Result<Saved, FlowError> {
        let saved = self.store.load()?;

        if saved.lacks_origin() {
            let what = "an account on no server".to_owned();
            return Err(StoreError::Unreadable(what).into());
        }
        if saved
            .channel
            .as_ref()
            .is_some_and(|channel| *channel != self.channel)
        {
            return Err(FlowError::OtherChannel);
        }
        if saved
            .origin
            .as_ref()
            .is_some_and(|origin| origin != self.client.origin())
        {
            return Err(FlowError::OtherServer);
        }

        Ok(saved)
    }

    /// A session of this device, with its keys from the keyring.
    pub fn session(&self, member: Member) -> Result<Session, FlowError> {
        let keys = self.member_keys(member)?;

        Ok(self.device_session(member, keys))
    }

    /// The verified copy of a member. It takes a time that grows with the copy.
    pub fn replica<S: CopyStore>(&self, member: Member, copy: S) -> Result<Replica<S>, FlowError> {
        let device = self.member_keys(member)?.entry(member.device_id);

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
            // An entry that does not import is as good as none.
            Ok(text) => DeviceKeys::import(&text).map_err(|_| FlowError::KeysGone),
            Err(KeyringError::NotFound) => Err(FlowError::KeysGone),
            Err(error) => Err(error.into()),
        }
    }

    /// The keys of `device`. An entry that holds other ones does not serve.
    pub(crate) fn keys_of(
        &self,
        key: &KeyRef,
        device: &DeviceEntry,
    ) -> Result<DeviceKeys, FlowError> {
        let keys = self.keys(key)?;

        if keys.entry(device.device_id) != *device {
            return Err(FlowError::KeysGone);
        }

        Ok(keys)
    }

    pub(crate) fn member_keys(&self, member: Member) -> Result<DeviceKeys, FlowError> {
        match self.keys(&self.key_of(member)) {
            Err(FlowError::KeysGone) => Err(FlowError::MemberKeysGone),
            keys => keys,
        }
    }

    pub(crate) fn drop_keys(&self, key: &KeyRef) -> Result<(), FlowError> {
        match self.keyring.delete(key) {
            Ok(()) | Err(KeyringError::NotFound) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// What is saved, while `member` is the member of the store and stays.
    pub(crate) fn saved_for(&self, member: Member) -> Result<Saved, FlowError> {
        let saved = self.saved()?;
        saved.require(member)?;

        Ok(saved)
    }

    /// What a flow reads through them says what is done only when both are the
    /// member's own. Every public call that takes them runs it.
    pub(crate) fn require_own<S: CopyStore>(
        member: Member,
        replica: &Replica<S>,
        session: &Session,
    ) -> Result<(), FlowError> {
        if !replica.is_of(member.account_id, member.device_id) {
            return Err(FlowError::NotMember);
        }

        Self::require_own_session(member, session)
    }

    /// [`Host::require_own`] for a call that takes no replica.
    pub(crate) fn require_own_session(member: Member, session: &Session) -> Result<(), FlowError> {
        if !session.is_of(member.account_id, member.device_id) {
            return Err(FlowError::NotMember);
        }

        Ok(())
    }

    /// [`Host::update`] for a flow of a member: it writes nothing into a store
    /// whose member is another one or none.
    pub(crate) fn update_member(
        &self,
        member: Member,
        change: impl FnOnce(&mut Saved) -> Result<(), FlowError>,
    ) -> Result<(), FlowError> {
        self.update(|saved| {
            saved.require(member)?;
            change(saved)
        })
    }

    /// Changes what is saved. It fails when the store no longer holds what the
    /// change was computed from.
    pub(crate) fn update(
        &self,
        change: impl FnOnce(&mut Saved) -> Result<(), FlowError>,
    ) -> Result<(), FlowError> {
        let base = self.saved()?;
        let mut saved = base.clone();
        change(&mut saved)?;
        let holds = saved.holds();
        // Notices alone belong to no release channel and no server: they keep
        // none out.
        saved.channel = holds.then(|| self.channel.clone());
        saved.origin = holds.then(|| self.client.origin().clone());

        Ok(self.store.save(&base, &saved)?)
    }

    /// A locked or missing keyring is an error, and nothing is dropped then.
    pub(crate) fn keys_are_gone(&self, member: Member) -> Result<bool, FlowError> {
        match self.keys(&self.key_of(member)) {
            Ok(_) => Ok(false),
            Err(FlowError::KeysGone) => Ok(true),
            Err(error) => Err(error),
        }
    }

    /// A new flow starts only on a copy with no account and no other flow.
    pub(crate) fn require_free(&self) -> Result<(), FlowError> {
        let saved = self.saved()?;

        if saved.member.is_some() || saved.enrolling.is_some() {
            return Err(FlowError::InProgress);
        }

        Ok(())
    }

    /// Saves a new flow, if the copy is still free.
    pub(crate) fn begin(&self, flow: Enrolling) -> Result<(), FlowError> {
        self.update(|saved| {
            if saved.member.is_some() || saved.enrolling.is_some() {
                return Err(FlowError::InProgress);
            }
            saved.enrolling = Some(flow);
            Ok(())
        })
    }

    /// Saves the next step of a flow, if the saved one is still its own.
    pub(crate) fn advance(&self, flow: Enrolling) -> Result<(), FlowError> {
        self.update(|saved| {
            if !holds_flow(saved, flow.device_id()) {
                return Err(FlowError::InProgress);
            }
            saved.enrolling = Some(flow);
            Ok(())
        })
    }

    /// The flow ended well: from now on this device is a member. `notice` is
    /// saved with it, once: not when the flow had ended before.
    pub(crate) fn finish(&self, member: Member, notice: Option<Notice>) -> Result<(), FlowError> {
        self.update(|saved| {
            if saved.member != Some(member) && !holds_flow(saved, member.device_id) {
                return Err(FlowError::InProgress);
            }
            let ends = holds_flow(saved, member.device_id);
            saved.member = Some(member);
            saved.enrolling = None;
            // In an account again: an earlier revocation is no news.
            if ends {
                saved
                    .notices
                    .retain(|held| !matches!(held, Notice::Revoked { .. }));
            }
            if let Some(notice) = notice.filter(|_| ends) {
                saved.tell(notice);
            }
            Ok(())
        })
    }

    /// Drops a flow that will not end: its keys, then the copy, then its
    /// record, so that what is left after a failure is still named by the
    /// record. A member is never dropped, and the copy of another flow is left
    /// alone. `notice` is saved by the save that drops the record.
    pub(crate) fn forget(
        &self,
        key: &KeyRef,
        copy: &impl CopyStore,
        notice: Option<Notice>,
    ) -> Result<(), FlowError> {
        let saved = self.saved()?;
        let device_id = key.device_id();
        if saved
            .member
            .is_some_and(|member| member.device_id == device_id)
        {
            return Err(FlowError::InProgress);
        }
        self.drop_keys(key)?;

        if saved.member.is_none() && holds_flow(&saved, device_id) {
            copy.clear()?;
            self.update(|saved| {
                if holds_flow(saved, device_id) {
                    saved.enrolling = None;
                    if let Some(notice) = notice {
                        saved.tell(notice);
                    }
                }
                Ok(())
            })?;
        }

        Ok(())
    }
}

fn holds_flow(saved: &Saved, device_id: DeviceId) -> bool {
    saved
        .enrolling
        .as_ref()
        .is_some_and(|flow| flow.device_id() == device_id)
}

pub(crate) fn pull<S: CopyStore>(
    replica: &mut Replica<S>,
    session: &mut Session,
) -> Result<(), FlowError> {
    match replica.pull(session)? {
        Pulled::Synced => Ok(()),
        Pulled::Revoked(_) => Err(FlowError::Revoked),
    }
}

opaque_debug!(Host);
