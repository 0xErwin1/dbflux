//! What the person decides, over the same double and database as the rounds.

use std::path::PathBuf;

use super::*;

mod accept;
mod blocked;
mod delete;
mod preview;
mod races;
mod remarks;
mod set;
mod simulation;

pub(super) const OFF: (bool, i64) = (false, 0);

impl Peer {
    pub(super) fn set(
        &mut self,
        world: &World,
        kind: SyncCollection,
        choice: Choice,
    ) -> Result<(), ChoiceError> {
        let mut replica = self.machine.replica(world);
        let mut session = self.machine.session(world);
        self.engine
            .set_kind(
                &mut replica,
                &mut session,
                &self.device.tracking,
                kind,
                choice,
            )
            .map(drop)
            .map_err(|not_set| not_set.error)
    }

    pub(super) fn preview(&mut self, world: &World) -> Result<Preview, ChoiceError> {
        let mut replica = self.machine.replica(world);
        let mut session = self.machine.session(world);
        self.engine
            .preview(&mut replica, &mut session, &self.device.tracking)
    }

    pub(super) fn accept(
        &mut self,
        world: &World,
        preview: &Preview,
        backup: &std::path::Path,
    ) -> Result<Vec<SyncCollection>, ChoiceError> {
        let mut replica = self.machine.replica(world);
        let mut session = self.machine.session(world);
        self.engine.accept(
            &mut replica,
            &mut session,
            &self.device.tracking,
            &self.device.runtime,
            preview,
            backup,
        )
    }

    /// Where a backup of this device can go.
    pub(super) fn backup(&self, name: &str) -> PathBuf {
        self.device.runtime.dbflux_db_path().with_file_name(name)
    }

    pub(super) fn kinds(&self) -> Vec<(SyncCollection, KindState)> {
        self.engine.kinds(&self.device.tracking).expect("kinds")
    }

    /// As a restart of the application leaves the engine.
    pub(super) fn restart(&mut self, world: &World) {
        self.engine = Engine::of(self.machine.host(world), world.space_of(), self.device.name)
            .expect("engine");
    }
}

/// The choice of the account, `None` while it has none.
pub(super) fn account_choice(world: &World, peer: &Peer) -> Option<((bool, i64), (bool, i64))> {
    let mut records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    let id = records
        .record_id(
            &mut replica,
            &mut session,
            &header(PREFERENCES, PREFERENCES_ID, FORMAT),
        )
        .expect("record id");
    replica.space(&world.space_of())?.1.record(&id)?;
    let (found, _) = records
        .again(&mut replica, &mut session, &[id])
        .expect("choice");
    let body = found.first()?.body.as_ref()?;
    let Ok(Body::Preferences(preferences)) = Body::decode(PREFERENCES, FORMAT, body) else {
        return None;
    };
    let kind = |kind: KindPreference| (kind.on, kind.generation);

    Some((kind(preferences.saved_sql_query), kind(preferences.snippet)))
}

/// Which of the ids of a kind the account still holds, not deleted.
pub(super) fn live(world: &World, peer: &Peer, kind: SyncCollection, ids: &[&str]) -> Vec<String> {
    let mut live = every_live(world, peer, kind);
    live.retain(|id| ids.contains(&id.as_str()));
    live
}

/// The ids of a kind the account holds, sorted.
pub(super) fn every_live(world: &World, peer: &Peer, kind: SyncCollection) -> Vec<String> {
    let mut records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    let mut live = BTreeSet::new();
    let mut after = 0;
    loop {
        let read = records
            .read(&mut replica, &mut session, after)
            .expect("read");
        assert!(read.unread.is_empty());
        for record in read.records {
            if record.header.collection.as_str() != kind.name() {
                continue;
            }
            let id = record.header.local_id.as_str().to_string();
            if record.body.is_some() {
                live.insert(id);
            } else {
                live.remove(&id);
            }
        }
        if !read.more {
            break;
        }
        after = read.position;
    }
    live.into_iter().collect()
}

/// Two devices that hold the same two queries and two snippets.
pub(super) fn synced() -> (World, Peer, Peer) {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q1", "n", "query one");
    laptop.device.query("q2", "n", "query two");
    laptop.device.snippet("s1", "n", "a", "snippet one");
    laptop.device.snippet("s2", "n", "b", "snippet two");
    settle(&world, &mut [&mut laptop, &mut phone]);

    (world, laptop, phone)
}

pub(super) const EVERY_TEXT: [&str; 4] = ["query one", "query two", "snippet one", "snippet two"];
