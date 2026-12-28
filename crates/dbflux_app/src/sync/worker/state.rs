//! What the worker tells the interface. No value here holds a secret.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    time::SystemTime,
};

use dbflux_storage::SyncCollection;
use dbflux_sync::{Difference, FirstSyncCounts, KindState};
use dbflux_sync_client::{
    KeyringError,
    flow::{change::Words, leave::RevokedBy},
};
use dbflux_sync_protocol::{DeviceId, DeviceSystem};

use super::{
    answer::{Answer, Reason},
    request::{RequestId, Secret},
};

/// How sync is now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncState {
    pub status: Status,
    /// When the last round ended well, in this run of the application.
    pub last_sync: Option<SystemTime>,
    /// The flows that were cut and wait: for the person, or for a later try.
    pub unfinished: Vec<FlowKind>,
    /// The device that an approval that was not finished may have added.
    pub unfinished_approval: Option<DeviceId>,
    /// What an unfinished creation or recovery made may be on the server.
    pub unfinished_may_exist: bool,
    /// The space takes nothing but deletions.
    pub space_full: bool,
    /// `None` without an account.
    pub account: Option<AccountInfo>,
    /// The active devices of the account.
    pub devices: Vec<DeviceInfo>,
    /// Each kind, with an account.
    pub kinds: Vec<KindInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountInfo {
    pub server: String,
    /// This device.
    pub device: DeviceId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceInfo {
    pub id: DeviceId,
    pub name: Option<String>,
    /// By the clock of whoever added it, in ms.
    pub added_ms: Option<i64>,
    /// By the server, in ms.
    pub last_seen_ms: Option<i64>,
    pub this_device: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KindInfo {
    pub kind: SyncCollection,
    /// Items of the kind on this device.
    pub items: usize,
    pub state: KindState,
    /// The account has it on and it waits for its first sync here.
    pub waiting: bool,
}

impl Default for SyncState {
    fn default() -> Self {
        Self {
            status: Status::Starting,
            last_sync: None,
            unfinished: Vec::new(),
            unfinished_approval: None,
            unfinished_may_exist: false,
            space_full: false,
            account: None,
            devices: Vec::new(),
            kinds: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    /// No account on this device.
    Off,
    Starting,
    /// Another process syncs this database.
    OtherProcess,
    Syncing,
    UpToDate,
    /// The server does not answer. It is tried again.
    Offline,
    /// The server answers with an error. It is tried again.
    /// With the HTTP status, if the answer had one that says it.
    ServerError(Option<u16>),
    /// Nothing runs until the person asks.
    Stopped(StoppedReason),
    /// This device was revoked and left the account.
    Revoked(Revocation),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoppedReason {
    Keyring(KeyringError),
    KeysGone,
    /// What the server showed does not pass the checks.
    BadData,
    /// What is synced was written by a newer build, or was not understood.
    NewerChoice,
    /// The database of this device could not be read or written.
    Storage,
    OtherChannel,
    Refused,
    /// The worker itself failed and is gone.
    Crashed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowKind {
    Creating,
    Joining,
    Recovering,
    ChangingWords,
    Approval,
    Revocation,
    Rotation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Revocation {
    pub by: Option<RevokedBy>,
    /// What that device was called, if this one knew when it left.
    pub by_name: Option<String>,
    /// What the revocation ordered to delete, and was. Empty if the copies
    /// stayed.
    pub deleted: BTreeMap<SyncCollection, usize>,
}

/// What the worker tells as it happens.
#[derive(Debug, Clone)]
pub enum SyncEvent {
    State(SyncState),
    /// Items of these kinds changed here: caches read them again.
    ItemsChanged(BTreeSet<SyncCollection>),
    /// What the person has to be told once about a round.
    Notices(Vec<dbflux_sync::Notice>),
    /// Local changes that stay on this device for now.
    Held(Vec<dbflux_sync::Held>),
    /// What a flow saved for the person, see
    /// [`Saved::notices`](dbflux_sync_client::Saved::notices).
    AccountNotices(Vec<dbflux_sync_client::Notice>),
    /// Notices told before that no longer hold, and are not saved any more:
    /// the account says that the devices they name are revoked.
    AccountNoticesDropped(Vec<dbflux_sync_client::Notice>),
    /// Each request is answered once.
    Answer(RequestId, Answer),
    /// The step the flow of this request is on.
    Flow(RequestId, FlowStep),
    /// A device that may be in the account although its flow was dropped: the
    /// person revokes it if they do not recognise it.
    MayBeInAccount(DeviceId),
}

/// What the dialog of a flow needs. No step is kept in [`SyncState`].
#[derive(Debug, Clone)]
pub enum FlowStep {
    /// Something was made and is not finished: try again or cancel.
    Working,
    /// The 24 new words, to show once.
    Words(Secret),
    /// The positions of the words to type back, from 1.
    AskWords([usize; 3]),
    /// A recovery that goes on needs its words.
    NeedsWords,
    /// What this device shows while it waits for another one.
    JoinCode {
        code: Secret,
        check: Secret,
        until: SystemTime,
    },
    JoinCompare {
        check: Secret,
    },
    /// The request of a new device, to compare before it is added.
    Compare {
        name: String,
        system: DeviceSystem,
        check: Secret,
    },
    /// It was added: the code to compare on the new device.
    Added {
        device: DeviceId,
        check: Secret,
        /// Keys it did not get.
        unopened: usize,
    },
    /// The device to revoke, before the person decides.
    Revoking {
        /// Active devices it added.
        added: Vec<DeviceId>,
        /// It, or one it added, set the words in force.
        set_words: bool,
    },
    /// This device does not hold this many keys.
    LoseKeys(usize),
    /// How a change of the words ended.
    WordsOutcome(Words),
    Preview(Box<PreviewView>),
    /// The flow ended and no request says why.
    Ended(Reason),
    Closed,
}

/// What a first sync would do. Its names are content.
#[derive(Debug, Clone)]
pub struct PreviewView {
    pub kinds: Vec<(SyncCollection, FirstSyncCounts)>,
    pub differences: Vec<Difference>,
    /// What would stay on this device.
    pub stays_here: Vec<dbflux_sync::Held>,
    /// Records of the account that cannot be read.
    pub unreadable: usize,
    /// Where accepting saves the database first.
    pub backup: PathBuf,
}
