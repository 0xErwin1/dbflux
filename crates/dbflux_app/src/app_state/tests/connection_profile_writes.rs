//! Connection profile writes: one write per profile that changed, requested in
//! order with the proxy and tunnel writes they depend on, and stored by
//! whoever runs them.
//!
//! A recording sink stands in for the background executor: a test decides when
//! each write runs, so the states between request and completion can be seen.

use std::sync::{Arc, Mutex};

use dbflux_core::access::AccessKind;
use dbflux_core::{
    ConnectionMcpGovernance, ConnectionMcpPolicyBinding, ConnectionProfile, DbConfig, ProxyAuth,
    ProxyKind, ProxyProfile, SshAuthMethod, SshTunnelConfig, SshTunnelProfile, ValueRef,
};
use dbflux_storage::error::StorageError;
use dbflux_storage::repositories::audit::AuditQueryFilter;
use dbflux_storage::{GateReason, GateState, RemoteBatch, RemoteOp, SyncCollection, test_support};
use uuid::Uuid;

use super::super::AppState;
use crate::access_write::{
    AccessWrite, AccessWriteKind, AccessWriteSink, ProfileSave, ProfileWriteOutcome,
};
use crate::config_loader::load_config;
use crate::sync::tunnel_secrets::tests::TestStore;

#[derive(Default)]
struct RecordingSink(Mutex<Vec<AccessWrite>>);

impl AccessWriteSink for RecordingSink {
    fn submit(&self, write: AccessWrite) {
        self.0.lock().expect("recorded writes").push(write);
    }
}

struct Fixture {
    state: AppState,
    sink: Arc<RecordingSink>,
}

impl Fixture {
    /// An `AppState` whose writes wait in a sink until the test runs them.
    fn deferred() -> Self {
        let mut fixture = Self::synchronous();
        fixture.state.defer_access_writes(fixture.sink.clone());
        fixture
    }

    /// An `AppState` with no sink: writes run on the calling thread.
    fn synchronous() -> Self {
        let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
            .expect("in-memory storage runtime");
        let state = AppState::new_with_storage_runtime(runtime).expect("build app state");
        state.audit_service().set_enabled(true);

        Self {
            state,
            sink: Arc::new(RecordingSink::default()),
        }
    }

    fn db_path(&self) -> std::path::PathBuf {
        self.state.storage_runtime().dbflux_db_path().to_path_buf()
    }

    fn queued(&self) -> usize {
        self.sink.0.lock().expect("recorded writes").len()
    }

    /// The queued writes, oldest first, without running them.
    fn queued_writes(&self) -> Vec<AccessWrite> {
        self.sink.0.lock().expect("recorded writes").clone()
    }

    /// Runs the oldest queued write the way the executor does, then completes
    /// it on the foreground. Returns whether the row write succeeded.
    fn run_next(&mut self) -> bool {
        let write = {
            let mut queued = self.sink.0.lock().expect("recorded writes");
            if queued.is_empty() {
                return false;
            }
            queued.remove(0)
        };
        let result = write.apply_at(&self.db_path());
        self.state.finish_access_write(&write, &result);

        result.is_ok()
    }

    fn run_all(&mut self) {
        while self.queued() > 0 {
            self.run_next();
        }
    }

    fn reader(&self) -> dbflux_storage::bootstrap::StorageRuntime {
        dbflux_storage::bootstrap::StorageRuntime::for_path(self.db_path())
            .expect("reopen the database")
    }

    fn stored(&self) -> Vec<ConnectionProfile> {
        let mut profiles = load_config(&self.reader())
            .expect("load configuration")
            .profiles;
        profiles.sort_by(|left, right| left.name.cmp(&right.name));
        profiles
    }

    fn stored_names(&self) -> Vec<String> {
        self.stored().into_iter().map(|p| p.name).collect()
    }

    fn refuse_profile_rows(&self) {
        dbflux_storage::test_support::execute_batch_at(
            &self.db_path(),
            "CREATE TRIGGER refuse_profiles BEFORE INSERT ON cfg_connection_profiles \
             BEGIN SELECT RAISE(ABORT, 'refused'); END; \
             CREATE TRIGGER refuse_profiles_edit BEFORE UPDATE ON cfg_connection_profiles \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("install triggers");
    }

    fn accept_profile_rows(&self) {
        dbflux_storage::test_support::execute_batch_at(
            &self.db_path(),
            "DROP TRIGGER refuse_profiles; DROP TRIGGER refuse_profiles_edit;",
        )
        .expect("remove triggers");
    }

    /// `(object_type, action, outcome)` of the connection profile audit events.
    fn audit_events(&self) -> Vec<(String, String, String)> {
        let mut events: Vec<_> = self
            .reader()
            .audit()
            .expect("audit repository")
            .query(&AuditQueryFilter::default())
            .expect("query audit")
            .into_iter()
            .filter(|event| event.object_type.as_deref() == Some("connection_profile"))
            .map(|event| {
                (
                    event.summary.unwrap_or_default(),
                    event.action.unwrap_or_default(),
                    event.outcome.unwrap_or_default(),
                )
            })
            .collect();
        events.sort();
        events
    }
}

fn profile(name: &str) -> ConnectionProfile {
    ConnectionProfile::new(name, DbConfig::default_postgres())
}

fn proxy(name: &str) -> ProxyProfile {
    ProxyProfile {
        id: Uuid::new_v4(),
        name: name.to_string(),
        kind: ProxyKind::Http,
        host: "proxy.example".to_string(),
        port: 8080,
        auth: ProxyAuth::None,
        no_proxy: None,
        enabled: true,
        save_secret: false,
        ca_certificate_path: None,
    }
}

fn tunnel(name: &str) -> SshTunnelProfile {
    SshTunnelProfile {
        id: Uuid::new_v4(),
        name: name.to_string(),
        config: SshTunnelConfig {
            host: "bastion.example".to_string(),
            port: 22,
            user: "deploy".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        },
        save_secret: false,
    }
}

/// Which profiles the queued writes save, in order.
fn saved_names(fixture: &Fixture) -> Vec<String> {
    fixture
        .queued_writes()
        .iter()
        .filter_map(|write| match write.kind() {
            AccessWriteKind::SaveConnectionProfile { row, .. } => Some(row.profile().name.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn a_new_profile_is_in_memory_at_once_and_stored_when_the_write_runs() {
    let mut fixture = Fixture::deferred();
    let new_profile = profile("analytics");

    let save = fixture
        .state
        .add_profile_in_folder(new_profile.clone(), None);

    assert!(matches!(save, ProfileSave::Deferred(_)));
    assert_eq!(fixture.state.profiles(), std::slice::from_ref(&new_profile));
    assert!(
        fixture.stored().is_empty(),
        "the repository is untouched until the executor runs"
    );
    assert_eq!(fixture.queued(), 1);

    fixture.run_all();

    assert_eq!(fixture.stored(), vec![new_profile]);
}

#[test]
fn a_profile_is_stored_with_all_its_child_rows() {
    let mut fixture = Fixture::deferred();
    let mut rich = profile("rich");
    rich.connection_settings = Some([("statement_timeout".to_string(), "15s".to_string())].into());
    rich.value_refs = [("user".to_string(), ValueRef::literal("analyst"))].into();
    rich.mcp_governance = Some(ConnectionMcpGovernance {
        enabled: true,
        policy_bindings: vec![ConnectionMcpPolicyBinding {
            actor_id: "claude".to_string(),
            role_ids: vec!["analyst".to_string()],
            policy_ids: vec!["read".to_string()],
        }],
    });

    fixture.state.add_profile_in_folder(rich.clone(), None);
    fixture.run_all();

    assert_eq!(fixture.stored(), vec![rich]);
}

#[test]
fn each_action_writes_one_profile() {
    let mut fixture = Fixture::deferred();
    for name in ["first", "second", "third"] {
        fixture.state.add_profile_in_folder(profile(name), None);
    }
    assert_eq!(
        saved_names(&fixture),
        ["first", "second", "third"],
        "an add requests its own profile and no other"
    );
    fixture.run_all();

    let mut edited = fixture.state.profiles()[1].clone();
    edited.name = "second, edited".to_string();
    fixture.state.update_profile(edited);

    assert_eq!(saved_names(&fixture), ["second, edited"]);
    fixture.run_all();
    assert_eq!(fixture.stored_names(), ["first", "second, edited", "third"]);
}

#[test]
fn renaming_in_place_writes_the_renamed_profile_only() {
    let mut fixture = Fixture::deferred();
    for name in ["first", "second"] {
        fixture.state.add_profile_in_folder(profile(name), None);
    }
    fixture.run_all();
    let second_id = fixture.state.profiles()[1].id;

    fixture
        .state
        .edit_profile(second_id, |profile| profile.name = "renamed".to_string())
        .expect("profile exists");
    assert_eq!(fixture.queued(), 0, "marking a profile writes nothing yet");
    fixture.state.save_profiles();

    assert_eq!(saved_names(&fixture), ["renamed"]);
    fixture.run_all();
    assert_eq!(fixture.stored_names(), ["first", "renamed"]);

    fixture.state.save_profiles();
    assert_eq!(fixture.queued(), 0, "nothing is left marked");
}

#[cfg(feature = "mcp")]
#[test]
fn a_governance_change_writes_the_changed_profile_only() {
    let mut fixture = Fixture::deferred();
    for name in ["first", "second"] {
        fixture.state.add_profile_in_folder(profile(name), None);
    }
    fixture.run_all();
    let first_id = fixture.state.profiles()[0].id;

    fixture
        .state
        .set_profile_mcp_governance(
            first_id,
            Some(ConnectionMcpGovernance {
                enabled: true,
                policy_bindings: Vec::new(),
            }),
        )
        .expect("profile exists");

    assert_eq!(saved_names(&fixture), ["first"]);
    fixture.run_all();
    let stored = fixture.stored();
    assert_eq!(
        stored[0].mcp_governance.as_ref().map(|gov| gov.enabled),
        Some(true)
    );
    assert!(stored[1].mcp_governance.is_none());
}

#[test]
fn removing_a_proxy_saves_the_profiles_that_used_it_and_no_others() {
    let mut fixture = Fixture::deferred();
    let corporate = proxy("corporate");
    fixture.state.add_proxy(corporate.clone());
    for (name, uses_proxy) in [
        ("via proxy", true),
        ("direct", false),
        ("also proxied", true),
    ] {
        let mut new_profile = profile(name);
        if uses_proxy {
            new_profile.proxy_profile_id = Some(corporate.id);
            new_profile.access_kind = Some(AccessKind::Proxy {
                proxy_profile_id: corporate.id,
            });
        }
        fixture.state.add_profile_in_folder(new_profile, None);
    }
    fixture.run_all();

    fixture.state.remove_proxy(0).expect("proxy exists");

    assert_eq!(saved_names(&fixture), ["via proxy", "also proxied"]);
    fixture.run_all();

    let loaded = load_config(&fixture.reader()).expect("load");
    assert!(loaded.proxy_profiles.is_empty());
    assert!(
        loaded
            .profiles
            .iter()
            .all(|profile| profile.proxy_profile_id.is_none() && profile.access_kind.is_none())
    );
    assert_eq!(loaded.profiles.len(), 3);
}

#[test]
fn a_tunnel_added_and_a_profile_that_uses_it_are_both_stored_in_the_same_step() {
    let mut fixture = Fixture::deferred();
    let bastion = tunnel("bastion");
    let mut through_tunnel = profile("via tunnel");
    through_tunnel.access_kind = Some(AccessKind::Ssh {
        ssh_tunnel_profile_id: bastion.id,
    });

    fixture.state.add_ssh_tunnel(bastion.clone());
    fixture
        .state
        .add_profile_in_folder(through_tunnel.clone(), None);

    assert_eq!(
        fixture.queued(),
        2,
        "the profile write is requested at once, behind the tunnel write"
    );

    fixture.run_all();

    let loaded = load_config(&fixture.reader()).expect("load");
    assert_eq!(loaded.ssh_tunnels, vec![bastion]);
    assert_eq!(loaded.profiles, vec![through_tunnel]);
}

#[test]
fn the_last_of_two_updates_is_the_one_stored() {
    let mut fixture = Fixture::deferred();
    let original = profile("original");
    fixture.state.add_profile_in_folder(original.clone(), None);
    fixture.run_all();

    for name in ["first edit", "second edit"] {
        let mut edited = original.clone();
        edited.name = name.to_string();
        fixture.state.update_profile(edited);
    }
    assert_eq!(fixture.queued(), 2);

    fixture.run_all();

    assert_eq!(fixture.stored_names(), ["second edit"]);
}

#[test]
fn an_update_followed_by_a_delete_ends_deleted() {
    let mut fixture = Fixture::deferred();
    let original = profile("doomed");
    fixture.state.add_profile_in_folder(original.clone(), None);
    fixture.run_all();

    let mut edited = original.clone();
    edited.name = "edited".to_string();
    fixture.state.update_profile(edited);
    fixture.state.remove_profile(0).expect("profile exists");

    fixture.run_all();

    assert!(fixture.stored().is_empty());
    assert!(fixture.state.profiles().is_empty());
}

#[test]
fn a_save_that_completes_after_the_delete_was_requested_does_not_bring_the_profile_back() {
    let mut fixture = Fixture::deferred();
    fixture
        .state
        .add_profile_in_folder(profile("short lived"), None);
    fixture.state.remove_profile(0).expect("profile exists");

    // The add completes late, after the delete was requested; then the delete.
    fixture.run_all();

    assert!(fixture.stored().is_empty());
    assert!(fixture.state.profiles().is_empty());
}

#[test]
fn a_failed_write_does_not_stop_the_profiles_after_it_and_the_next_save_stores_it() {
    let mut fixture = Fixture::deferred();
    let unlucky = profile("unlucky");
    let lucky = profile("lucky");
    fixture.state.add_profile_in_folder(unlucky.clone(), None);
    fixture.state.add_profile_in_folder(lucky.clone(), None);
    fixture.refuse_profile_rows();

    assert!(!fixture.run_next(), "the first write is refused");
    fixture.accept_profile_rows();
    assert!(fixture.run_next(), "the profile after it is still written");
    assert_eq!(fixture.stored_names(), ["lucky"]);
    assert_eq!(
        fixture.state.profiles().len(),
        2,
        "the in-memory list keeps the change"
    );

    fixture.state.update_profile(unlucky.clone());
    fixture.run_all();

    assert_eq!(fixture.stored_names(), ["lucky", "unlucky"]);
}

#[test]
fn the_audit_events_carry_the_outcome_of_each_write() {
    let mut fixture = Fixture::deferred();
    let kept = profile("kept");
    let refused = profile("refused");
    fixture.state.add_profile_in_folder(kept.clone(), None);
    fixture.state.add_profile_in_folder(refused.clone(), None);
    assert!(
        fixture.audit_events().is_empty(),
        "no event before the outcome is known"
    );

    fixture.run_next();
    fixture.refuse_profile_rows();
    fixture.run_next();
    fixture.accept_profile_rows();

    let mut edited = kept.clone();
    edited.name = "kept, edited".to_string();
    fixture.state.update_profile(edited);
    fixture.state.remove_profile(1).expect("profile exists");
    fixture.run_all();

    assert_eq!(
        fixture.audit_events(),
        vec![
            (
                "Created connection profile 'kept'".to_string(),
                "config_create".to_string(),
                "success".to_string()
            ),
            (
                "Created connection profile 'refused'".to_string(),
                "config_create".to_string(),
                "failure".to_string()
            ),
            (
                "Created connection profile 'refused'".to_string(),
                "config_create".to_string(),
                "success".to_string()
            ),
            (
                "Deleted connection profile 'refused'".to_string(),
                "config_delete".to_string(),
                "success".to_string()
            ),
            (
                "Updated connection profile 'kept, edited'".to_string(),
                "config_update".to_string(),
                "success".to_string()
            ),
        ]
    );
}

#[test]
fn edits_that_never_had_an_audit_event_still_record_none() {
    let mut fixture = Fixture::deferred();
    fixture.state.add_profile_in_folder(profile("quiet"), None);
    fixture.run_all();
    let id = fixture.state.profiles()[0].id;

    fixture
        .state
        .edit_profile(id, |profile| profile.name = "renamed".to_string());
    fixture.state.save_profiles();
    fixture.run_all();

    assert_eq!(
        fixture.audit_events().len(),
        1,
        "only the creation is recorded"
    );
}

#[test]
fn a_write_carries_no_secret_value() {
    let mut fixture = Fixture::deferred();
    let mut sensitive = profile("sensitive");
    sensitive.value_refs = [(
        "password".to_string(),
        ValueRef::secret("vault", "db/pw", Some("value".to_string())),
    )]
    .into();
    if let DbConfig::Postgres { use_uri, uri, .. } = &mut sensitive.config {
        *use_uri = true;
        *uri = Some("postgres://svc:hunter2-not-a-real-secret@db.example/app".to_string());
    }
    // What the connection manager does before it hands a profile over.
    let extracted = sensitive.config.strip_uri_password();
    assert_eq!(extracted.as_deref(), Some("hunter2-not-a-real-secret"));

    fixture.state.add_profile_in_folder(sensitive, None);

    let writes = fixture.queued_writes();
    assert_eq!(writes.len(), 1);
    let AccessWriteKind::SaveConnectionProfile { row, .. } = writes[0].kind() else {
        panic!("the queued write saves a connection profile");
    };

    // What the background thread stores: the config has the URI without its
    // password.
    let stored_config =
        serde_json::to_string(&row.profile().config).expect("serialize the queued config");
    assert!(stored_config.contains("db.example"), "{stored_config}");
    assert!(
        !stored_config.contains("hunter2-not-a-real-secret"),
        "the queued config carries no password: {stored_config}"
    );

    // What reaches logs and audit output: the id and the name only.
    let rendered = format!("{writes:?}");
    assert!(
        !rendered.contains("hunter2-not-a-real-secret"),
        "{rendered}"
    );
    assert!(rendered.contains("sensitive"), "{rendered}");
}

#[test]
fn without_a_sink_the_write_runs_before_the_call_returns() {
    let mut fixture = Fixture::synchronous();
    let new_profile = profile("synchronous");

    let save = fixture
        .state
        .add_profile_in_folder(new_profile.clone(), None);

    assert_eq!(save, ProfileSave::Finished(ProfileWriteOutcome::Stored));
    assert_eq!(fixture.stored(), vec![new_profile]);

    fixture.state.remove_profile(0).expect("profile exists");
    assert!(fixture.stored().is_empty());
}

#[test]
fn without_a_sink_a_failed_write_is_visible_in_the_outcome() {
    let mut fixture = Fixture::synchronous();
    fixture.refuse_profile_rows();

    let save = fixture
        .state
        .add_profile_in_folder(profile("refused"), None);

    assert_eq!(save, ProfileSave::Finished(ProfileWriteOutcome::NotStored));
    assert_eq!(fixture.state.profiles().len(), 1);
}

#[test]
fn reaching_the_list_through_profiles_mut_marks_every_profile() {
    let mut fixture = Fixture::deferred();
    for name in ["first", "second"] {
        fixture.state.add_profile_in_folder(profile(name), None);
    }
    fixture.run_all();

    for profile in fixture.state.profiles_mut() {
        profile.name.push_str(" (renamed)");
    }
    fixture.state.save_profiles();

    assert_eq!(
        saved_names(&fixture),
        ["first (renamed)", "second (renamed)"]
    );
}

#[test]
fn a_removed_profile_is_not_written_by_a_later_flush() {
    let mut fixture = Fixture::deferred();
    fixture.state.add_profile_in_folder(profile("gone"), None);
    fixture.run_all();
    let id = fixture.state.profiles()[0].id;

    fixture
        .state
        .edit_profile(id, |profile| profile.name = "edited".to_string());
    fixture.state.remove_profile(0).expect("profile exists");
    fixture.state.save_profiles();

    assert!(saved_names(&fixture).is_empty());
    fixture.run_all();
    assert!(fixture.stored().is_empty());
}

#[test]
fn a_stored_profile_completion_hands_the_tree_to_its_writer_again() {
    // The tree stores a folder item only once the profile row exists.
    let mut fixture = Fixture::deferred();
    let tree_saves = Arc::new(Mutex::new(0usize));
    struct CountingSink(Arc<Mutex<usize>>);
    impl dbflux_core::TreeSnapshotSink for CountingSink {
        fn submit(&self, _tree: dbflux_core::ConnectionTree) {
            *self.0.lock().expect("tree saves") += 1;
        }
    }
    fixture
        .state
        .defer_connection_tree_saves(Arc::new(CountingSink(tree_saves.clone())));

    fixture.state.add_profile_in_folder(profile("placed"), None);
    let after_add = *tree_saves.lock().expect("tree saves");

    fixture.run_all();

    assert_eq!(
        *tree_saves.lock().expect("tree saves"),
        after_add + 1,
        "one more snapshot once the row is stored"
    );
}

#[test]
fn a_failed_profile_write_does_not_hand_the_tree_over_again() {
    let mut fixture = Fixture::deferred();
    let tree_saves = Arc::new(Mutex::new(0usize));
    struct CountingSink(Arc<Mutex<usize>>);
    impl dbflux_core::TreeSnapshotSink for CountingSink {
        fn submit(&self, _tree: dbflux_core::ConnectionTree) {
            *self.0.lock().expect("tree saves") += 1;
        }
    }
    fixture
        .state
        .defer_connection_tree_saves(Arc::new(CountingSink(tree_saves.clone())));
    fixture
        .state
        .add_profile_in_folder(profile("refused"), None);
    let after_add = *tree_saves.lock().expect("tree saves");
    fixture.refuse_profile_rows();

    fixture.run_all();

    assert_eq!(*tree_saves.lock().expect("tree saves"), after_add);
}

#[test]
fn a_failed_profile_write_is_requested_again_by_the_next_flush() {
    let mut fixture = Fixture::deferred();
    fixture
        .state
        .add_profile_in_folder(profile("unlucky"), None);
    fixture.refuse_profile_rows();
    assert!(!fixture.run_next());
    fixture.accept_profile_rows();

    fixture.state.save_profiles();

    assert_eq!(saved_names(&fixture), ["unlucky"]);
    fixture.run_all();
    assert_eq!(fixture.stored_names(), ["unlucky"]);
}

#[test]
fn a_failed_write_of_a_removed_profile_is_not_requested_again() {
    let mut fixture = Fixture::deferred();
    fixture.state.add_profile_in_folder(profile("doomed"), None);
    fixture.refuse_profile_rows();
    assert!(!fixture.run_next());
    fixture.accept_profile_rows();
    fixture.state.remove_profile(0).expect("profile exists");
    fixture.run_all();

    fixture.state.save_profiles();

    assert!(saved_names(&fixture).is_empty());
    assert!(fixture.stored().is_empty());
}

#[test]
fn an_unrelated_edit_after_a_failure_stores_the_failed_profile_and_the_edited_one_only() {
    let mut fixture = Fixture::deferred();
    fixture.state.add_profile_in_folder(profile("kept"), None);
    fixture.run_all();
    fixture
        .state
        .add_profile_in_folder(profile("unlucky"), None);
    fixture.refuse_profile_rows();
    assert!(!fixture.run_next());
    fixture.accept_profile_rows();
    let kept_id = fixture.state.profiles()[0].id;
    fixture
        .state
        .edit_profile(kept_id, |profile| profile.name = "kept, edited".to_string());
    fixture.state.save_profiles();

    assert_eq!(saved_names(&fixture), ["kept, edited", "unlucky"]);
    fixture.run_all();
    assert_eq!(fixture.stored_names(), ["kept, edited", "unlucky"]);
}

#[test]
fn a_failed_write_does_not_flush_by_itself() {
    let mut fixture = Fixture::deferred();
    fixture
        .state
        .add_profile_in_folder(profile("unlucky"), None);
    fixture.refuse_profile_rows();

    assert!(!fixture.run_next());

    assert_eq!(fixture.queued(), 0, "the failure requested nothing");
}

#[test]
fn a_profile_never_stored_is_audited_as_a_creation_when_it_is_retried() {
    let mut fixture = Fixture::deferred();
    let unlucky = profile("unlucky");
    fixture.state.add_profile_in_folder(unlucky.clone(), None);
    fixture.refuse_profile_rows();
    assert!(!fixture.run_next());
    fixture.accept_profile_rows();

    fixture.state.update_profile(unlucky);
    fixture.run_all();

    let actions: Vec<(String, String)> = fixture
        .audit_events()
        .into_iter()
        .map(|(_, action, outcome)| (action, outcome))
        .collect();
    assert_eq!(
        actions,
        [
            ("config_create".to_string(), "failure".to_string()),
            ("config_create".to_string(), "success".to_string()),
        ]
    );
}

fn tunnel_with(id: Uuid) -> SshTunnelProfile {
    SshTunnelProfile {
        id,
        name: id.to_string(),
        config: SshTunnelConfig {
            host: "bastion".to_string(),
            port: 22,
            user: "me".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        },
        save_secret: false,
    }
}

fn through(id: Uuid) -> Option<AccessKind> {
    Some(AccessKind::Ssh {
        ssh_tunnel_profile_id: id,
    })
}

#[test]
fn a_reload_of_the_tunnels_keeps_the_one_chosen_for_a_connection_not_stored_yet() {
    let mut state = Fixture::synchronous().state;
    let tunnels = [Uuid::new_v4(), Uuid::new_v4()];
    for id in tunnels {
        state.add_ssh_tunnel(tunnel_with(id));
    }
    let mut profile = ConnectionProfile::new("db", DbConfig::default_sqlite());
    profile.access_kind = through(tunnels[0]);
    let connection = profile.id;
    state.add_profile_in_folder(profile, None);

    for (held, unsaved, expected) in [
        (tunnels[1], false, tunnels[0]),
        (tunnels[1], true, tunnels[1]),
        (Uuid::new_v4(), true, tunnels[0]),
    ] {
        state.facade.profiles.profiles[0].access_kind = through(held);
        if unsaved {
            state.access_writes.dirty_profiles.mark(connection, None);
        }
        let read = state.ssh_access_reload().read().expect("read");
        assert!(state.apply_ssh_access(read));
        assert_eq!(
            state.facade.profiles.profiles[0].access_kind,
            through(expected)
        );
    }
}

#[test]
fn an_older_read_of_the_tunnels_does_not_replace_a_newer_one() {
    let mut state = Fixture::synchronous().state;
    state.add_ssh_tunnel(tunnel_with(Uuid::new_v4()));
    let older = state.ssh_access_reload().read().expect("read");
    let arrived = Uuid::new_v4();
    sql(
        &state,
        &format!(
            "INSERT INTO cfg_ssh_tunnel_profiles (id, name, host, port, user, auth_method, save_secret)
             VALUES ('{arrived}', 'z', 'c', 22, 'me', 'password', 0)"
        ),
    );
    let newer = state.ssh_access_reload().read().expect("read");

    assert!(state.apply_ssh_access(newer));
    assert!(state.apply_ssh_access(older), "it is not read again");

    assert_eq!(state.ssh_tunnels().len(), 2);
}

#[test]
fn a_tunnel_that_cannot_be_read_fails_the_reload() {
    let mut state = Fixture::synchronous().state;
    let mut with_key = tunnel_with(Uuid::new_v4());
    with_key.config.auth_method = SshAuthMethod::PrivateKey { key_path: None };
    state.add_ssh_tunnel(with_key);
    sql(&state, "ALTER TABLE cfg_ssh_tunnel_auth RENAME TO away");

    assert!(state.ssh_access_reload().read().is_err());
}

#[test]
fn a_connection_saved_with_a_former_tunnel_id_names_the_new_one() {
    let mut state = Fixture::synchronous().state;
    let (former, now) = (Uuid::new_v4(), Uuid::new_v4());
    with_a_renamed_tunnel(&mut state, former, now);
    let mut edited = ConnectionProfile::new("db", DbConfig::default_sqlite());
    edited.access_kind = through(former);

    state.add_profile_in_folder(edited.clone(), None);
    assert_eq!(state.profiles()[0].access_kind, through(now));
    state.update_profile(edited);
    assert_eq!(state.profiles()[0].access_kind, through(now));
}

#[test]
fn a_refused_delete_keeps_the_tunnel_its_secret_and_its_connections() {
    let mut state = Fixture::synchronous().state;
    let id = Uuid::new_v4();
    enable_tunnels(&state);
    state.add_ssh_tunnel(tunnel_with(id));
    let mut profile = ConnectionProfile::new("db", DbConfig::default_sqlite());
    profile.access_kind = through(id);
    state.add_profile_in_folder(profile, None);
    let store = TestStore::default();
    store.put(id, "correct-horse");
    *state.secret_store().write().expect("store") = Box::new(store.clone());
    state.storage_runtime().sync_gate().set(GateState::Closed {
        reason: GateReason::Offline,
        open_kinds: Vec::new(),
    });

    assert!(matches!(
        state.remove_ssh_tunnel(0),
        Err(StorageError::SyncGateClosed { .. })
    ));

    assert_eq!(state.ssh_tunnels().len(), 1);
    assert_eq!(state.profiles()[0].access_kind, through(id));
    assert_eq!(store.held().len(), 1);
}

fn sql(state: &AppState, statement: &str) {
    test_support::execute_batch(state.storage_runtime(), statement).expect("sql");
}

/// Turns tunnels on in a sync whose gate is open.
fn enable_tunnels(state: &AppState) {
    let runtime = state.storage_runtime();
    runtime.sync_gate().set(GateState::Open);
    runtime
        .change_tracking()
        .expect("tracking")
        .enable("space-a", SyncCollection::SshTunnel, 0)
        .expect("enable");
}

/// Leaves `state` with a tunnel that sync moved from `former` to `now`, as it
/// is once it was read again.
fn with_a_renamed_tunnel(state: &mut AppState, former: Uuid, now: Uuid) {
    enable_tunnels(state);
    state.add_ssh_tunnel(tunnel_with(former));
    let tracking = state.storage_runtime().change_tracking().expect("tracking");
    let resolved = tracking.snapshot(&[]).expect("snapshot").pending;
    tracking
        .apply(&RemoteBatch {
            space_id: "space-a".into(),
            operations: vec![RemoteOp::Rename {
                collection: SyncCollection::SshTunnel,
                from: former.to_string(),
                to: now.to_string(),
            }],
            resolved,
            ..RemoteBatch::default()
        })
        .expect("rename");
    let read = state.ssh_access_reload().read().expect("read");
    assert!(state.apply_ssh_access(read));
}
