//! A tunnel that took another id: what waits for its secret, and what a save
//! that still names the old id does.

use super::apply::rename;
use super::*;
use crate::repositories::ssh_tunnel_profiles::{SshTunnelProfileDto, SshTunnelProfileRepository};

const TUNNEL: SyncCollection = SyncCollection::SshTunnel;
const PROFILE: &str = "0196a000-0000-7000-8000-0000000000aa";

fn tunnel(id: &str) -> SshTunnelProfileDto {
    let mut tunnel = SshTunnelProfileDto::new(
        uuid::Uuid::nil(),
        "work".into(),
        "bastion".into(),
        22,
        "me".into(),
    );
    tunnel.id = id.into();
    tunnel
}

impl Fixture {
    fn with_a_tunnel() -> Self {
        let fixture = Self::new();
        fixture
            .tracking
            .enable("space-a", TUNNEL, 0)
            .expect("enable");
        fixture
            .runtime
            .ssh_tunnels()
            .upsert(&tunnel("here"), None)
            .expect("save");
        fixture
    }

    fn take_id(&self, from: &str, to: &str) {
        self.resolve(1, vec![rename(TUNNEL, from, to)], self.pending())
            .expect("rename");
    }

    fn waiting(&self) -> Vec<(String, String)> {
        self.tracking
            .secret_moves()
            .expect("moves")
            .into_iter()
            .map(|waiting| (waiting.from, waiting.to))
            .collect()
    }

    fn finish_moves(&self) {
        for done in self.tracking.secret_moves().expect("moves") {
            self.tracking.finish_secret_move(&done).expect("finish");
        }
    }

    fn tunnel_ids(&self) -> Vec<String> {
        self.runtime
            .ssh_tunnels()
            .all()
            .expect("read")
            .into_iter()
            .map(|tunnel| tunnel.id)
            .collect()
    }

    fn tunnel_of_the_connection(&self) -> String {
        self.runtime
            .connection_profiles()
            .get(PROFILE)
            .expect("read")
            .expect("the connection")
            .ssh_tunnel_profile_id
            .unwrap_or_default()
    }
}

fn pair(from: &str, to: &str) -> (String, String) {
    (from.into(), to.into())
}

#[test]
fn a_tunnel_that_took_another_id_waits_for_its_secret() {
    let fixture = Fixture::with_a_tunnel();
    assert_eq!(fixture.waiting(), []);

    fixture.take_id("here", "account");

    assert_eq!(fixture.waiting(), [pair("here", "account")]);
    fixture.finish_moves();
    assert_eq!(fixture.waiting(), []);
}

#[test]
fn two_renames_wait_in_the_order_they_happened() {
    let fixture = Fixture::with_a_tunnel();

    fixture.take_id("here", "second");
    fixture.take_id("second", "third");

    assert_eq!(
        fixture.waiting(),
        [pair("here", "second"), pair("second", "third")]
    );
}

#[test]
fn a_saved_query_that_takes_another_id_waits_for_nothing() {
    let fixture = Fixture::enabled();
    let query = fixture.query();

    fixture
        .resolve(
            1,
            vec![rename(QUERY, &query.id, "account")],
            fixture.pending(),
        )
        .expect("rename");

    assert_eq!(fixture.waiting(), []);
    assert_eq!(
        fixture.count("SELECT COUNT(*) FROM sqlite_master WHERE name GLOB 'syn_rename*'"),
        0
    );
}

#[test]
fn turning_every_kind_off_keeps_only_what_still_waits() {
    let fixture = Fixture::with_a_tunnel();
    fixture.take_id("here", "account");

    fixture.tracking.disable(TUNNEL).expect("disable");

    assert_eq!(fixture.waiting(), [pair("here", "account")]);
    assert_eq!(fixture.tracking.space_id().expect("space"), None);
    fixture.finish_moves();
    assert_eq!(fixture.tracking_objects(), 0);

    fixture.connection_through_tunnel("account");
    assert_eq!(fixture.tunnel_of_the_connection(), "account");
}

#[test]
fn turning_off_after_the_move_leaves_nothing() {
    let fixture = Fixture::with_a_tunnel();
    fixture.take_id("here", "account");
    fixture.finish_moves();

    fixture.tracking.disable(TUNNEL).expect("disable");

    assert_eq!(fixture.tracking_objects(), 0);
}

impl Fixture {
    fn connection_through_tunnel(&self, id: &str) {
        test_support::insert_connection_profile(&self.runtime, PROFILE, "p").expect("profile");
        self.sql(&format!(
            "UPDATE cfg_connection_profiles SET access_kind = 'ssh',
                 ssh_tunnel_profile_id = '{id}'"
        ));
    }
}

#[test]
fn a_save_of_the_old_tunnel_does_not_bring_it_back() {
    let fixture = Fixture::with_a_tunnel();
    fixture.take_id("here", "account");
    let tunnels = fixture.runtime.ssh_tunnels();

    for moved in [false, true] {
        if moved {
            fixture.finish_moves();
        }
        tunnels
            .upsert(&tunnel("here"), None)
            .expect_err("upsert of the old id");
        tunnels
            .insert(&tunnel("here"), None)
            .expect_err("insert of the old id");
        tunnels
            .update(&tunnel("here"), None)
            .expect_err("update of the old id");
        tunnels.delete("here").expect_err("delete of the old id");
        tunnels
            .delete_and_clear_references("here")
            .expect_err("delete of the old id with its references");
        assert_eq!(fixture.tunnel_ids(), ["account"]);
    }
}

#[test]
fn a_save_of_a_connection_that_names_the_old_tunnel_names_the_new_one() {
    let fixture = Fixture::with_a_tunnel();
    fixture.connection_through_tunnel("here");

    fixture.take_id("here", "second");
    fixture.take_id("second", "third");
    for old in ["here", "second"] {
        fixture.sql(&format!(
            "UPDATE cfg_connection_profiles SET ssh_tunnel_profile_id = '{old}'"
        ));
        assert_eq!(fixture.tunnel_of_the_connection(), "third");
    }

    fixture.sql(&format!(
        "DELETE FROM cfg_connection_profiles WHERE id = '{PROFILE}'"
    ));
    fixture.connection_through_tunnel("here");
    assert_eq!(fixture.tunnel_of_the_connection(), "third");
}

fn closed() -> GateState {
    GateState::Closed {
        reason: GateReason::Offline,
        open_kinds: Vec::new(),
    }
}

fn assert_refused(result: Result<(), StorageError>, write: &str) {
    assert!(
        matches!(result, Err(StorageError::SyncGateClosed { .. })),
        "{write}: {result:?}"
    );
}

#[test]
fn a_closed_gate_refuses_every_write_of_a_synced_tunnel() {
    let fixture = Fixture::with_a_tunnel();
    let tunnels = fixture.runtime.ssh_tunnels();
    fixture.connection_through_tunnel("here");
    fixture.runtime.sync_gate().set(closed());
    let mut edited = tunnel("here");
    edited.host = "other".into();

    assert_refused(tunnels.upsert(&edited, None), "upsert");
    assert_refused(tunnels.update(&edited, None), "update");
    assert_refused(tunnels.insert(&tunnel("new"), None), "insert");
    assert_refused(tunnels.delete("here"), "delete");
    assert_refused(
        tunnels.delete_and_clear_references("here"),
        "delete and clear",
    );
    assert_refused(tunnels.check_delete("here"), "check a delete");
    assert_eq!(fixture.tunnel_ids(), ["here"]);
    assert_eq!(fixture.tunnel_of_the_connection(), "here");

    // Saving what is already there changes nothing, so it is not refused.
    tunnels
        .upsert(&tunnel("here"), None)
        .expect("an unchanged save");
}

#[test]
fn a_closed_gate_leaves_the_tunnels_that_are_not_synced() {
    let fixture = Fixture::enabled();
    fixture.runtime.sync_gate().set(closed());
    let tunnels = fixture.runtime.ssh_tunnels();

    tunnels.upsert(&tunnel("here"), None).expect("upsert");
    tunnels.delete("here").expect("delete");
}

#[test]
fn a_repository_opened_by_path_asks_the_same_gate() {
    let fixture = Fixture::with_a_tunnel();
    let path = fixture.runtime.dbflux_db_path();
    let open = || SshTunnelProfileRepository::open_at(path).expect("open");
    let mut edited = tunnel("here");
    edited.host = "other".into();

    // Nobody answers for this path yet.
    assert_refused(open().upsert(&edited, None), "before the gate is given");

    fixture.runtime.gate_repositories_opened_by_path();
    open().upsert(&edited, None).expect("an open gate");

    fixture.runtime.sync_gate().set(closed());
    assert_refused(open().delete("here"), "a closed gate");
}

#[test]
fn a_migration_can_rebuild_the_tables_and_the_old_id_still_leads_to_the_new_one() {
    for every_kind_off in [false, true] {
        let fixture = Fixture::with_a_tunnel();
        fixture.connection_through_tunnel("here");
        fixture.take_id("here", "account");
        if every_kind_off {
            fixture.tracking.disable(TUNNEL).expect("disable");
        }

        fixture.migrate(Rewrite(
            "CREATE TABLE tunnels_new AS SELECT * FROM cfg_ssh_tunnel_profiles;
             DROP TABLE cfg_ssh_tunnel_profiles;
             ALTER TABLE tunnels_new RENAME TO cfg_ssh_tunnel_profiles;
             CREATE TABLE connections_new AS SELECT * FROM cfg_connection_profiles;
             DROP TABLE cfg_connection_profiles;
             ALTER TABLE connections_new RENAME TO cfg_connection_profiles;",
        ));

        fixture.sql("UPDATE cfg_connection_profiles SET ssh_tunnel_profile_id = 'here'");
        assert_eq!(
            fixture.count(
                "SELECT COUNT(*) FROM cfg_connection_profiles
                 WHERE ssh_tunnel_profile_id = 'account'"
            ),
            1,
            "every kind off: {every_kind_off}"
        );
    }
}
