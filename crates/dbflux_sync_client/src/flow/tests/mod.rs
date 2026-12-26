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
    FlowError, Host, Member,
    approve::{Approve, CompareRequest},
    build::{Wrapper, author, identity_entry, space_entry},
    create::Creating,
    join::{JoinRequest, Poll},
    keys::{Opener, open_keys},
};
use crate::{
    CopyStore, FlowStore, Marks, Messages, Replica, Saved, Session, StoreError,
    test_support::{INVITE, MemoryFlows, MemoryKeyring, MemoryStore, State, World},
};

pub(crate) const EMAIL: &str = "ana@example.com";

/// What one installation keeps.
#[derive(Default)]
pub(crate) struct Machine {
    pub(crate) keyring: Arc<MemoryKeyring>,
    pub(crate) flows: Arc<MemoryFlows>,
    pub(crate) copy: MemoryStore,
}

impl Machine {
    pub(crate) fn host(&self, world: &World) -> Host {
        Host::new(
            world.client.clone(),
            "stable",
            self.keyring.clone(),
            self.flows.clone(),
        )
    }

    pub(crate) fn member(&self, world: &World) -> Member {
        self.host(world).saved().unwrap().member().unwrap()
    }

    pub(crate) fn keys(&self, world: &World) -> DeviceKeys {
        let host = self.host(world);
        host.keys(&host.key_of(self.member(world))).unwrap()
    }

    pub(crate) fn session(&self, world: &World) -> Session {
        self.host(world).session(self.member(world)).unwrap()
    }

    pub(crate) fn replica(&self, world: &World) -> Replica<MemoryStore> {
        self.host(world)
            .replica(self.member(world), self.copy.clone())
            .unwrap()
    }

    /// The replica after one more pull.
    pub(crate) fn pulled(&self, world: &World) -> Replica<MemoryStore> {
        let mut replica = self.replica(world);
        replica.pull(&mut self.session(world)).unwrap();
        replica
    }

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

/// The words at the positions asked for.
pub(crate) fn asked(words: &str, positions: [usize; 3]) -> [String; 3] {
    positions.map(|position| {
        words
            .split_ascii_whitespace()
            .nth(position - 1)
            .unwrap()
            .to_owned()
    })
}

/// A create flow whose words were confirmed, and the words.
pub(crate) fn confirmed(host: Host) -> Result<(Creating, String), FlowError> {
    let shown = super::create::start(host, EMAIL, INVITE)?;
    let words = shown.words()?.to_string();
    let check = shown.written();
    let answer = asked(&words, check.positions());
    let creating = check.answer([&answer[0], &answer[1], &answer[2]]).unwrap();

    Ok((creating, words))
}

/// An account made by `machine`. Gives the words.
pub(crate) fn create(world: &World, machine: &Machine) -> String {
    let (mut creating, words) = confirmed(machine.host(world)).unwrap();
    creating.run(&machine.copy).unwrap();
    words
}

pub(crate) fn account() -> (World, Machine, String) {
    let world = World::empty();
    let machine = Machine::default();
    let words = create(&world, &machine);

    (world, machine, words)
}

/// A new device that left its request, and the code it shows.
pub(crate) fn requesting(world: &World, machine: &Machine) -> (JoinRequest, String) {
    let now = Instant::now();
    let name = DeviceName::new("thinkpad").unwrap();
    let mut request = super::join::start(
        machine.host(world),
        name,
        DeviceSystem::Linux,
        now,
        &machine.copy,
    )
    .unwrap();
    request.send(now).unwrap();
    let code = request.codes().unwrap().0.to_string();

    (request, code)
}

pub(crate) fn comparing(world: &World, active: &Machine, code: &str) -> CompareRequest {
    let mut session = active.session(world);
    let Approve::Compare(compare) =
        super::approve::start(active.host(world), &mut session, code).unwrap()
    else {
        panic!("expected a request to compare");
    };

    compare
}

pub(crate) fn answered(request: &mut JoinRequest) -> super::join::CompareReply {
    let Poll::Answered(reply) = request.poll(Instant::now()).unwrap() else {
        panic!("expected a reply");
    };

    *reply
}

/// The whole of a join and its approval.
pub(crate) fn join(world: &World, active: &Machine) -> Machine {
    let new = Machine::default();
    let (mut request, code) = requesting(world, &new);
    let mut adding = comparing(world, active, &code).codes_match();
    adding
        .run(&mut active.replica(world), &mut active.session(world))
        .unwrap();
    super::approve::close(&active.host(world)).unwrap();
    answered(&mut request).codes_match().run(&new.copy).unwrap();

    new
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
