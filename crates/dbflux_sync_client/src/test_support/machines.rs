//! The installations of one account, and the flows that make them.

use std::{sync::Arc, time::Instant};

use dbflux_sync_crypto::DeviceKeys;
use dbflux_sync_protocol::{CommitPush, DeviceName, DeviceSystem, Origin, SpaceId};

use super::{
    INVITE, MemoryFlows, MemoryKeyring, MemoryStore, Reply, Request, State, World, events,
};
use crate::{
    Replica, Session,
    flow::{
        FlowError, Host, Member,
        approve::{Approve, CompareRequest},
        create::Creating,
        join::{JoinRequest, Poll},
    },
};

pub(crate) const EMAIL: &str = "ana@example.com";

/// What one installation keeps.
#[derive(Default)]
pub struct Machine {
    pub(crate) keyring: Arc<MemoryKeyring>,
    pub(crate) flows: Arc<MemoryFlows>,
    pub(crate) copy: MemoryStore,
}

impl Machine {
    /// A second process of this installation: the same keys and saved state,
    /// and its own replica of the copy as it is now.
    pub fn twin(&self) -> Self {
        let copy = MemoryStore::default();
        copy.set(self.copy.messages());

        Self {
            keyring: self.keyring.clone(),
            flows: self.flows.clone(),
            copy,
        }
    }

    pub fn host(&self, world: &World) -> Host {
        Host::new(
            world.client.clone(),
            "stable",
            self.keyring.clone(),
            self.flows.clone(),
        )
    }

    pub fn member(&self, world: &World) -> Member {
        self.host(world).saved().unwrap().member().unwrap()
    }

    pub(crate) fn keys(&self, world: &World) -> DeviceKeys {
        let host = self.host(world);
        host.keys(&host.key_of(self.member(world))).unwrap()
    }

    pub fn session(&self, world: &World) -> Session {
        self.host(world).session(self.member(world)).unwrap()
    }

    pub fn replica(&self, world: &World) -> Replica<MemoryStore> {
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
    let shown = crate::flow::create::start(host, EMAIL, INVITE)?;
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

pub fn account() -> (World, Machine, String) {
    let world = World::empty();
    let machine = Machine::default();
    let words = create(&world, &machine);

    (world, machine, words)
}

/// A new device that left its request, and the code it shows.
pub(crate) fn requesting(world: &World, machine: &Machine) -> (JoinRequest, String) {
    let now = Instant::now();
    let name = DeviceName::new("thinkpad").unwrap();
    let mut request = crate::flow::join::start(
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
        crate::flow::approve::start(active.host(world), &mut session, code).unwrap()
    else {
        panic!("expected a request to compare");
    };

    compare
}

pub(crate) fn answered(request: &mut JoinRequest) -> crate::flow::join::CompareReply {
    let Poll::Answered(reply) = request.poll(Instant::now()).unwrap() else {
        panic!("expected a reply");
    };

    *reply
}

/// The whole of a join and its approval.
pub fn join(world: &World, active: &Machine) -> Machine {
    let new = Machine::default();
    let (mut request, code) = requesting(world, &new);
    let mut adding = comparing(world, active, &code).codes_match();
    adding
        .run(&mut active.replica(world), &mut active.session(world))
        .unwrap();
    crate::flow::approve::close(&active.host(world)).unwrap();
    answered(&mut request).codes_match().run(&new.copy).unwrap();

    new
}

/// What the tests of other crates do with the server double.
impl World {
    /// Where the server listens, for a client that the test makes itself.
    pub fn origin(&self) -> Origin {
        self.server.origin.clone()
    }

    /// Changes what the server answers from now on.
    pub fn tamper_replies(
        &self,
        mut tamper: impl FnMut(&Request, Reply) -> Reply + Send + 'static,
    ) {
        self.tamper(move |_, request, reply| tamper(request, reply));
    }

    /// Answers some requests in the server's place, which then does nothing of
    /// them.
    pub fn answer_instead(&self, instead: impl FnMut(&Request) -> Option<Reply> + Send + 'static) {
        *self.honest.instead.lock().unwrap() = Some(Box::new(instead));
    }

    /// Runs `hook` before the server takes each request.
    pub fn before_each_request(&self, hook: impl Fn(&Request) + Send + Sync + 'static) {
        *self.honest.before.lock().unwrap() = Some(Arc::new(hook));
    }

    /// The path of every request the server has got, but for event streams.
    pub fn request_paths(&self) -> Vec<String> {
        let paths = self.server.seen().into_iter().map(|r| r.path);
        paths.filter(|path| path != events::PATH).collect()
    }

    /// The commits the server was asked to store, oldest first.
    pub fn commit_bodies(&self) -> Vec<Vec<u8>> {
        self.server
            .seen()
            .into_iter()
            .filter(|r| r.method == "POST" && r.path.ends_with("/commits"))
            .map(|r| r.body)
            .collect()
    }

    /// Stores a commit it was sent before, as a server that takes it late
    /// would. `false` if it is stored already or no longer fits.
    pub fn store_late(&self, body: &[u8]) -> bool {
        let push: CommitPush = serde_json::from_slice(body).unwrap();
        let space_id = self.space_of();
        let mut state = self.state();
        let State {
            spaces, identity, ..
        } = &mut *state;
        let space = spaces.get_mut(&space_id).unwrap();
        if space.log.iter().any(|held| held.commit == push.commit)
            || space
                .feed
                .apply_push(&push, &space.chain, identity)
                .is_err()
        {
            return false;
        }
        for envelope in &push.records {
            space.envelopes.insert(envelope.record_id, envelope.clone());
        }
        space.log.push(push);
        true
    }

    /// Ends every session, as an hour passing would.
    pub fn end_sessions(&self) {
        self.state().expire_sessions();
    }

    /// Takes no further commit of a space past `most`, but deletions.
    pub fn limit_commits(&self, most: Option<usize>) {
        self.state().limits.space_commits = most;
    }

    /// The requests the server has got, but for event streams.
    pub fn requests(&self) -> usize {
        self.request_paths().len()
    }

    pub fn space_of(&self) -> SpaceId {
        *self.state().spaces.keys().next().unwrap()
    }
}
