#![allow(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::expect_used,
    clippy::indexing_slicing
)]

mod approve;
mod binding;
mod change;
mod create;
mod join;
mod leave;
mod notices;
mod origin;
mod outcomes;
mod recover;
mod resume;
mod revoke;
pub(crate) mod rotate;
mod windows;
mod wrap;

use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use dbflux_sync_crypto::{DeviceKeys, RecoveryKeys, RecoveryPhrase};
use dbflux_sync_protocol::{
    DeviceId, DeviceName, DeviceSystem, KeyCommitment, KeyPurpose, KeyRecipient, KeyWrap, Signer,
    SpaceId, SpaceOp, UnacceptedIdentityEntry, UnacceptedOp,
};

use super::{
    FlowError, Host,
    approve::Approve,
    build::{Wrapper, author, identity_entry, space_entry},
    create::Creating,
    join::{JoinRequest, Poll},
    keys::{Opener, open_keys},
};
use crate::{
    CopyStore, FlowStore, Marks, Messages, Replica, Saved, Session, StoreError,
    test_support::{INVITE, MemoryFlows, MemoryStore, State, World},
};

pub(crate) use crate::test_support::{
    EMAIL, Machine, account, answered, asked, comparing, confirmed, create, join, requesting,
};

impl Machine {
    /// Every key that is not retired, opened with this device's own wraps.
    pub(crate) fn open_all(&self, world: &World) -> (usize, usize) {
        let replica = self.pulled(world);
        let mut session = self.session(world);
        let keys = self.keys(world);
        let opener = Opener::Device(self.member(world).device_id, &keys);
        let (mut opened, mut lost) = (0, 0);

        for space_id in replica.space_ids() {
            let (space, _) = replica.space(&space_id).unwrap();
            let wraps = session.key_wraps(space_id).unwrap();
            let (found, missing) = open_keys(
                &wraps,
                space,
                replica.identity().unwrap(),
                &opener,
                &BTreeSet::new(),
            );
            opened += found.len();
            lost += missing.len();
        }

        (opened, lost)
    }
}

/// Both devices hold the same account after a pull.
pub(crate) fn assert_same_state(world: &World, one: &Machine, other: &Machine) {
    let (one, other) = (one.pulled(world), other.pulled(world));

    assert_eq!(
        one.identity().unwrap().head(),
        other.identity().unwrap().head()
    );
    let heads = |replica: &Replica<MemoryStore>| -> Vec<_> {
        replica
            .space_ids()
            .map(|id| {
                let (chain, feed) = replica.space(&id).unwrap();
                (id, chain.head(), feed.head())
            })
            .collect()
    };
    assert_eq!(heads(&one), heads(&other));
    assert_eq!(heads(&one).len(), 1);
}

pub(crate) fn devices(world: &World) -> Vec<DeviceId> {
    world
        .state()
        .identity
        .active_devices()
        .map(|device| device.device_id)
        .collect()
}

pub(crate) fn space_of(state: &State) -> SpaceId {
    *state.spaces.keys().next().unwrap()
}

pub(crate) fn wraps_of(state: &State) -> &[KeyWrap] {
    &state.enrolling.wraps[&space_of(state)]
}

pub(crate) fn wraps_to_device(state: &State, device: DeviceId) -> usize {
    wraps_of(state)
        .iter()
        .filter(|wrap| {
            matches!(wrap.recipient, KeyRecipient::Device { device_id, .. }
                if device_id == device)
        })
        .count()
}

/// Another writer introduces an audit key behind the back of a flow, wrapped to
/// its own device and to recovery. With `commitment`, the entry commits to
/// another key than the wraps carry.
pub(crate) fn introduce_behind(
    state: &mut State,
    keys: &DeviceKeys,
    device_id: DeviceId,
    recovery: &RecoveryKeys,
    commitment: Option<KeyCommitment>,
) -> dbflux_sync_protocol::KeyId {
    let space_id = space_of(state);
    let key =
        dbflux_sync_crypto::SpaceKey::Audit(dbflux_sync_crypto::AuditKey::generate().unwrap());
    let sender = author(&state.identity, device_id);
    let op = SpaceOp::IntroduceKey {
        key_id: key.key_id(),
        purpose: key.purpose(),
        commitment: commitment.unwrap_or_else(|| key.commitment(&space_id).unwrap()),
    };
    let head = state.spaces[&space_id].chain.head();
    let entry = space_entry(keys, &space_id, sender.clone(), head, op).unwrap();
    let identity = state.identity.clone();
    let space = state.spaces.get_mut(&space_id).unwrap();
    space
        .chain
        .extend(std::slice::from_ref(&entry), &identity)
        .unwrap();
    space.entries.push(entry);

    let writer = Wrapper { keys, sender };
    let own = keys.entry(device_id);
    let account_id = identity.account_id();
    let wraps = [
        dbflux_sync_crypto::WrapRecipient::Device {
            account_id,
            device: &own,
        },
        dbflux_sync_crypto::WrapRecipient::Recovery {
            account_id,
            kem_public: recovery.kem_public(),
        },
    ]
    .map(|to| {
        writer
            .wrap(&state.spaces[&space_id].chain, &key, to)
            .unwrap()
    });
    state.store_wraps(space_id, wraps.to_vec());

    key.key_id()
}

/// Retires the oldest records key behind the back of a flow.
pub(crate) fn retire_records_behind(state: &mut State, keys: &DeviceKeys, device_id: DeviceId) {
    let space_id = space_of(state);
    let records = state.spaces[&space_id]
        .chain
        .unretired_keys()
        .into_iter()
        .find(|(_, purpose)| purpose.id() == KeyPurpose::Records.id())
        .unwrap()
        .0;
    let sender = author(&state.identity, device_id);
    let head = state.spaces[&space_id].chain.head();
    let op = SpaceOp::RetireKey { key_id: records };
    let entry = space_entry(keys, &space_id, sender, head, op).unwrap();
    let identity = state.identity.clone();
    let space = state.spaces.get_mut(&space_id).unwrap();
    space
        .chain
        .extend(std::slice::from_ref(&entry), &identity)
        .unwrap();
    space.entries.push(entry);
}

/// Another device changes the words behind the back of a flow. Gives the new
/// ones. No wrap is made: only the chain changes.
pub(crate) fn change_words_behind(
    state: &mut State,
    keys: &DeviceKeys,
    signer: DeviceId,
    present: &str,
) -> String {
    let phrase = RecoveryPhrase::generate().unwrap();
    let new = phrase.recovery_keys().unwrap();
    let account_id = state.account_id;
    let head = state.identity.head();
    let authorization = recovery_of(present)
        .authorize_replacement(&account_id, head, &new)
        .unwrap();
    let unaccepted = UnacceptedIdentityEntry {
        seq: head.seq + 1,
        prev: head.hash,
        signer: Signer::Device { device_id: signer },
        created_at_ms: 0,
        op: UnacceptedOp::SetRecovery {
            recovery_sign_public: new.sign_public(),
            recovery_kem_public: new.kem_public(),
            recovery_authorization: authorization,
        },
    };
    let acceptance = new.sign(&unaccepted.acceptance_input(&account_id).unwrap());
    let unsigned = unaccepted.with_acceptance(acceptance);
    let signature = keys.sign(&unsigned.signature_input(&account_id).unwrap());
    state.apply_identity(unsigned.with_signature(signature));

    phrase.words().to_string()
}

pub(crate) fn recovery_of(words: &str) -> RecoveryKeys {
    RecoveryPhrase::parse(words)
        .unwrap()
        .recovery_keys()
        .unwrap()
}

/// Appends an identity operation signed by the holder of `keys`.
pub(crate) fn append_by(
    state: &mut State,
    keys: &DeviceKeys,
    signer: DeviceId,
    op: dbflux_sync_protocol::IdentityOp,
) {
    let entry = identity_entry(
        &state.account_id,
        state.identity.head(),
        Signer::Device { device_id: signer },
        op,
        |input| keys.sign(input),
    )
    .unwrap();
    state.apply_identity(entry);
}

/// Something another writer does in the middle of a call.
pub(crate) type Hook = Box<dyn FnOnce() + Send>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum At {
    /// The append of this number, counted from 0, before it writes.
    Append(usize),
    Clear,
}

/// A copy that runs a hook at one of its calls.
#[derive(Clone)]
pub(crate) struct HookedCopy {
    inner: MemoryStore,
    at: At,
    appends: Arc<AtomicUsize>,
    hook: Arc<Mutex<Option<Hook>>>,
}

impl HookedCopy {
    pub(crate) fn new(inner: MemoryStore, at: At, hook: impl FnOnce() + Send + 'static) -> Self {
        Self {
            inner,
            at,
            appends: Arc::default(),
            hook: Arc::new(Mutex::new(Some(Box::new(hook)))),
        }
    }

    fn reached(&self, call: At) {
        if call != self.at {
            return;
        }
        let hook = self.hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

impl CopyStore for HookedCopy {
    fn load(&self) -> Result<Messages, StoreError> {
        self.inner.load()
    }

    fn append(&self, base: &Marks, added: &Messages) -> Result<(), StoreError> {
        self.reached(At::Append(self.appends.fetch_add(1, Ordering::SeqCst)));
        self.inner.append(base, added)
    }

    fn clear(&self) -> Result<(), StoreError> {
        self.reached(At::Clear);
        self.inner.clear()
    }
}

/// A flow store that runs a hook after one load has read, so that what its
/// caller got is stale.
pub(crate) struct StaleFlows {
    inner: Arc<MemoryFlows>,
    skip: AtomicUsize,
    hook: Mutex<Option<Hook>>,
}

impl FlowStore for StaleFlows {
    fn load(&self) -> Result<Saved, StoreError> {
        let read = self.inner.load()?;
        let skipped = self
            .skip
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        if skipped.is_err() {
            let hook = self.hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }

        Ok(read)
    }

    fn save(&self, base: &Saved, saved: &Saved) -> Result<(), StoreError> {
        self.inner.save(base, saved)
    }
}

/// Makes what `machine` saved read as on the server of `world`, so that an
/// account made on a second server stands for another one of the same.
pub(crate) fn moved_to(world: &World, machine: &Machine) {
    let saved = machine.flows.load().unwrap();
    let mut moved = saved.clone();
    moved.origin = Some(world.client.origin().clone());
    machine.flows.save(&saved, &moved).unwrap();
}

/// The host of `machine`, whose read of the saved state after `skip` others is
/// overtaken.
pub(crate) fn stale_host(
    world: &World,
    machine: &Machine,
    skip: usize,
    hook: impl FnOnce() + Send + 'static,
) -> Host {
    let store = Arc::new(StaleFlows {
        inner: machine.flows.clone(),
        skip: AtomicUsize::new(skip),
        hook: Mutex::new(Some(Box::new(hook))),
    });

    Host::new(
        world.client.clone(),
        "stable",
        machine.keyring.clone(),
        store,
    )
}

/// What is saved, without the notices that forgetting leaves.
pub(crate) fn forgotten(host: &Host) -> Saved {
    let mut saved = host.saved().unwrap();
    saved.notices.retain(|notice| {
        !matches!(
            notice,
            crate::Notice::LeftListed { .. }
                | crate::Notice::RevocationLeft { .. }
                | crate::Notice::ApprovalLeft { .. }
        )
    });

    saved
}

/// A flow store whose save number `at` fails, before or after it wrote.
pub(crate) struct Flaky {
    pub(crate) inner: Arc<MemoryFlows>,
    pub(crate) saves: AtomicUsize,
    pub(crate) at: usize,
    pub(crate) wrote: bool,
}

impl FlowStore for Flaky {
    fn load(&self) -> Result<Saved, StoreError> {
        self.inner.load()
    }

    fn save(&self, base: &Saved, saved: &Saved) -> Result<(), StoreError> {
        if self.saves.fetch_add(1, Ordering::SeqCst) != self.at {
            return self.inner.save(base, saved);
        }
        if self.wrote {
            self.inner.save(base, saved)?;
        }

        Err(StoreError::Failed("io".to_owned()))
    }
}

/// `by` revokes `target`, and leaves the rotation that is due saved.
pub(crate) fn deciding_revocation(world: &World, by: &Machine, target: &Machine) {
    super::revoke::start(
        by.host(world),
        target.member(world).device_id,
        &mut by.replica(world),
        &mut by.session(world),
    )
    .unwrap()
    .revoke(false)
    .unwrap()
    .run(&mut by.replica(world), &mut by.session(world))
    .unwrap();
}
