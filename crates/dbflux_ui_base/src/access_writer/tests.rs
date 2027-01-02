use std::sync::Arc;

use dbflux_app::config_loader::load_config;
use dbflux_core::access::AccessKind;
use dbflux_core::{
    ConnectionProfile, DbConfig, ProxyAuth, ProxyKind, ProxyProfile, SshAuthMethod,
    SshTunnelConfig, SshTunnelProfile,
};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::audit::AuditQueryFilter;
use gpui::{AppContext as _, Entity, TestAppContext};
use uuid::Uuid;

use super::{AccessWriter, start};
use crate::app_state_entity::{AppStateEntity, AppStateGlobal};
use crate::toast::{ToastGlobal, ToastHost};

struct Fixture {
    app_state: Entity<AppStateEntity>,
    writer: Arc<AccessWriter>,
}

fn fixture(cx: &mut TestAppContext) -> Fixture {
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("isolated storage runtime"),
            )
            .expect("test storage setup")
        })
    });
    let writer = cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
        cx.set_global(AppStateGlobal {
            entity: app_state.clone(),
        });
        start(&app_state, cx)
    });

    Fixture { app_state, writer }
}

fn proxy(name: &str) -> ProxyProfile {
    ProxyProfile {
        id: Uuid::new_v4(),
        name: name.to_string(),
        kind: ProxyKind::Socks5,
        host: "proxy.example".to_string(),
        port: 1080,
        auth: ProxyAuth::Basic {
            username: "svc".to_string(),
        },
        no_proxy: None,
        enabled: true,
        save_secret: true,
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
        save_secret: true,
    }
}

fn run<R>(
    fixture: &Fixture,
    cx: &mut TestAppContext,
    work: impl FnOnce(&mut dbflux_app::AppState) -> R,
) -> R {
    cx.update(|cx| fixture.app_state.update(cx, |state, _| work(state)))
}

/// What a restart would load from the database.
fn stored(fixture: &Fixture, cx: &mut TestAppContext) -> dbflux_app::config_loader::LoadedConfig {
    let path = cx.update(|cx| {
        fixture
            .app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    let reader = StorageRuntime::for_path(path).expect("reopen the database");

    load_config(&reader).expect("load configuration")
}

fn stored_proxy_names(fixture: &Fixture, cx: &mut TestAppContext) -> Vec<String> {
    let mut names: Vec<String> = stored(fixture, cx)
        .proxy_profiles
        .into_iter()
        .map(|profile| profile.name)
        .collect();
    names.sort();
    names
}

fn error_count(fixture: &Fixture, cx: &mut TestAppContext) -> u32 {
    cx.update(|cx| fixture.app_state.read(cx).unread_error_count)
}

fn refuse_writes_to(table: &str, fixture: &Fixture, cx: &mut TestAppContext) {
    let path = cx.update(|cx| {
        fixture
            .app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    dbflux_storage::test_support::execute_batch_at(
        &path,
        &format!(
            "CREATE TRIGGER refuse_{table} BEFORE INSERT ON {table} \
             BEGIN SELECT RAISE(ABORT, 'refused'); END; \
             CREATE TRIGGER refuse_{table}_edit BEFORE UPDATE ON {table} \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;"
        ),
    )
    .expect("install triggers");
}

fn accept_writes_to(table: &str, fixture: &Fixture, cx: &mut TestAppContext) {
    let path = cx.update(|cx| {
        fixture
            .app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    dbflux_storage::test_support::execute_batch_at(
        &path,
        &format!("DROP TRIGGER refuse_{table}; DROP TRIGGER refuse_{table}_edit;"),
    )
    .expect("remove triggers");
}

/// The change is in the list at once and the database is untouched until the
/// executor runs; the write then happens exactly once.
#[gpui::test]
fn a_proxy_reaches_the_database_only_after_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let profile = proxy("corp");

    run(&fixture, cx, |state| state.add_proxy(profile.clone()));

    let in_memory = run(&fixture, cx, |state| state.proxies().to_vec());
    assert_eq!(in_memory, vec![profile.clone()]);
    assert!(stored(&fixture, cx).proxy_profiles.is_empty());
    assert_eq!(fixture.writer.writes_made(), 0);

    cx.run_until_parked();

    assert_eq!(stored(&fixture, cx).proxy_profiles, vec![profile]);
    assert_eq!(fixture.writer.writes_made(), 1, "one write per request");
    assert_eq!(error_count(&fixture, cx), 0);
}

#[gpui::test]
fn a_tunnel_reaches_the_database_only_after_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let profile = tunnel("bastion");

    run(&fixture, cx, |state| state.add_ssh_tunnel(profile.clone()));

    assert_eq!(
        run(&fixture, cx, |state| state.ssh_tunnels().to_vec()),
        vec![profile.clone()]
    );
    assert!(stored(&fixture, cx).ssh_tunnels.is_empty());
    assert_eq!(fixture.writer.writes_made(), 0);

    cx.run_until_parked();

    assert_eq!(stored(&fixture, cx).ssh_tunnels, vec![profile]);
    assert_eq!(fixture.writer.writes_made(), 1);
}

/// Saving one profile writes that record, not the whole list.
#[gpui::test]
fn each_request_writes_one_record(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    run(&fixture, cx, |state| {
        state.add_proxy(proxy("first"));
        state.add_proxy(proxy("second"));
        state.add_proxy(proxy("third"));
    });
    cx.run_until_parked();
    assert_eq!(fixture.writer.writes_made(), 3);

    let mut renamed = run(&fixture, cx, |state| state.proxies()[0].clone());
    renamed.name = "renamed".to_string();
    run(&fixture, cx, |state| state.update_proxy(renamed));
    cx.run_until_parked();

    assert_eq!(fixture.writer.writes_made(), 4);
}

#[gpui::test]
fn two_updates_to_one_profile_end_with_the_last_one_stored(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let mut profile = proxy("v1");
    run(&fixture, cx, |state| state.add_proxy(profile.clone()));
    cx.run_until_parked();

    profile.name = "v2".to_string();
    run(&fixture, cx, |state| state.update_proxy(profile.clone()));
    profile.name = "v3".to_string();
    run(&fixture, cx, |state| state.update_proxy(profile.clone()));
    cx.run_until_parked();

    assert_eq!(stored_proxy_names(&fixture, cx), vec!["v3"]);
    assert_eq!(
        run(&fixture, cx, |state| state.proxies()[0].name.clone()),
        "v3"
    );
}

/// Writes are ordered, so a delete asked for after an update is not undone by
/// it, and an edit asked for after a delete finds nothing to bring back.
#[gpui::test]
fn update_then_delete_ends_deleted(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let mut profile = proxy("doomed");
    run(&fixture, cx, |state| state.add_proxy(profile.clone()));
    cx.run_until_parked();

    profile.name = "edited".to_string();
    run(&fixture, cx, |state| {
        state.update_proxy(profile.clone());
        state.remove_proxy(0);
        state.update_proxy(profile.clone());
    });
    cx.run_until_parked();

    assert!(stored(&fixture, cx).proxy_profiles.is_empty());
    assert!(run(&fixture, cx, |state| state.proxies().is_empty()));
}

#[gpui::test]
fn a_profile_added_and_deleted_before_the_executor_runs_ends_deleted(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    run(&fixture, cx, |state| {
        state.add_ssh_tunnel(tunnel("short lived"));
        state.remove_ssh_tunnel(0).expect("remove the tunnel");
    });
    cx.run_until_parked();

    assert!(stored(&fixture, cx).ssh_tunnels.is_empty());
    assert_eq!(error_count(&fixture, cx), 0);
}

/// A failed write is reported once. The list keeps the profile, the database
/// does not have it, and the next save of that profile stores it.
#[gpui::test]
fn a_failed_write_is_reported_once_and_the_next_save_retries(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    refuse_writes_to("cfg_proxy_profiles", &fixture, cx);
    let mut profile = proxy("unlucky");

    run(&fixture, cx, |state| state.add_proxy(profile.clone()));
    cx.run_until_parked();

    assert_eq!(error_count(&fixture, cx), 1);
    assert_eq!(
        run(&fixture, cx, |state| state.proxies().to_vec()),
        vec![profile.clone()]
    );
    assert!(stored(&fixture, cx).proxy_profiles.is_empty());

    accept_writes_to("cfg_proxy_profiles", &fixture, cx);
    profile.name = "second try".to_string();
    run(&fixture, cx, |state| state.update_proxy(profile.clone()));
    cx.run_until_parked();

    assert_eq!(stored(&fixture, cx).proxy_profiles, vec![profile]);
    assert_eq!(error_count(&fixture, cx), 1, "the retry did not fail");
}

/// A failed delete leaves the row, which a restart would load again.
#[gpui::test]
fn a_failed_delete_is_reported_and_leaves_the_row(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let profile = tunnel("stuck");
    run(&fixture, cx, |state| state.add_ssh_tunnel(profile.clone()));
    cx.run_until_parked();
    let path = cx.update(|cx| {
        fixture
            .app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    dbflux_storage::test_support::execute_batch_at(
        &path,
        "CREATE TRIGGER refuse_delete BEFORE DELETE ON cfg_ssh_tunnel_profiles \
         BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .expect("install trigger");

    run(&fixture, cx, |state| {
        state.remove_ssh_tunnel(0).expect("remove the tunnel");
    });
    cx.run_until_parked();

    assert_eq!(error_count(&fixture, cx), 1);
    assert!(run(&fixture, cx, |state| state.ssh_tunnels().is_empty()));
    assert_eq!(stored(&fixture, cx).ssh_tunnels, vec![profile]);
}

fn profile_using_proxy(proxy_id: Uuid) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("via proxy", DbConfig::default_postgres());
    profile.proxy_profile_id = Some(proxy_id);
    profile.access_kind = Some(AccessKind::Proxy {
        proxy_profile_id: proxy_id,
    });
    profile
}

/// A connection profile that points at a proxy added in the same step is
/// stored after the proxy row.
#[gpui::test]
fn a_profile_saved_with_its_new_proxy_waits_for_the_proxy_row(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let proxy_profile = proxy("corp");
    let profile = profile_using_proxy(proxy_profile.id);

    run(&fixture, cx, |state| {
        state.add_proxy(proxy_profile.clone());
        state.add_profile_in_folder(profile.clone(), None);
    });

    assert!(stored(&fixture, cx).profiles.is_empty());

    cx.run_until_parked();

    let loaded = stored(&fixture, cx);
    assert_eq!(loaded.proxy_profiles, vec![proxy_profile.clone()]);
    assert_eq!(loaded.profiles.len(), 1);
    assert_eq!(loaded.profiles[0].proxy_profile_id, Some(proxy_profile.id));
    assert_eq!(error_count(&fixture, cx), 0);
}

#[gpui::test]
fn a_profile_saved_with_its_new_tunnel_waits_for_the_tunnel_row(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let tunnel_profile = tunnel("bastion");
    let mut profile = ConnectionProfile::new("via tunnel", DbConfig::default_postgres());
    profile.access_kind = Some(AccessKind::Ssh {
        ssh_tunnel_profile_id: tunnel_profile.id,
    });

    run(&fixture, cx, |state| {
        state.add_ssh_tunnel(tunnel_profile.clone());
        state.add_profile_in_folder(profile.clone(), None);
    });
    cx.run_until_parked();

    let loaded = stored(&fixture, cx);
    assert_eq!(loaded.ssh_tunnels, vec![tunnel_profile.clone()]);
    assert_eq!(loaded.profiles.len(), 1);
    assert_eq!(error_count(&fixture, cx), 0);
}

/// Deleting a proxy that a connection profile uses: the proxy delete and the
/// save of the profile without it are requested in that order and stored in
/// it, so nothing fails and no reference is left.
#[gpui::test]
fn deleting_a_referenced_proxy_clears_the_profile_and_removes_the_row(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let proxy_profile = proxy("corp");
    let profile = profile_using_proxy(proxy_profile.id);
    run(&fixture, cx, |state| {
        state.add_proxy(proxy_profile.clone());
        state.add_profile_in_folder(profile.clone(), None);
    });
    cx.run_until_parked();
    assert_eq!(
        stored(&fixture, cx).profiles[0].proxy_profile_id,
        Some(proxy_profile.id)
    );

    run(&fixture, cx, |state| state.remove_proxy(0));

    let before_the_executor_runs = stored(&fixture, cx);
    assert_eq!(before_the_executor_runs.profiles.len(), 1);
    assert_eq!(
        before_the_executor_runs.profiles[0].proxy_profile_id,
        Some(proxy_profile.id),
        "neither write has run yet"
    );
    assert_eq!(before_the_executor_runs.proxy_profiles.len(), 1);

    cx.run_until_parked();

    let settled = stored(&fixture, cx);
    assert!(settled.proxy_profiles.is_empty());
    assert_eq!(settled.profiles.len(), 1);
    assert_eq!(settled.profiles[0].proxy_profile_id, None);
    assert_eq!(settled.profiles[0].access_kind, None);
    assert_eq!(error_count(&fixture, cx), 0);
}

/// The other order, which the writer never produces but a slow background
/// step could: the row delete lands first and clears the stored reference
/// with it, then the profile save writes the same null.
#[gpui::test]
fn the_row_delete_landing_before_the_profile_save_ends_the_same(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let proxy_profile = proxy("corp");
    let profile = profile_using_proxy(proxy_profile.id);
    run(&fixture, cx, |state| {
        state.add_proxy(proxy_profile.clone());
        state.add_profile_in_folder(profile.clone(), None);
    });
    cx.run_until_parked();

    let path = cx.update(|cx| {
        fixture
            .app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    dbflux_app::config_loader::delete_proxy_profile_at(&path, proxy_profile.id)
        .expect("the delete lands first");
    assert_eq!(stored(&fixture, cx).profiles[0].proxy_profile_id, None);

    run(&fixture, cx, |state| state.remove_proxy(0));
    cx.run_until_parked();

    let settled = stored(&fixture, cx);
    assert!(settled.proxy_profiles.is_empty());
    assert_eq!(settled.profiles[0].proxy_profile_id, None);
    assert_eq!(settled.profiles[0].access_kind, None);
    assert_eq!(error_count(&fixture, cx), 0);
}

/// Quitting right after a save stores it on the spot, and the background
/// step that finds it stored does not write it again.
#[gpui::test]
fn quitting_stores_what_the_executor_has_not_written_yet(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let profile = proxy("last minute");
    run(&fixture, cx, |state| {
        state.add_proxy(profile.clone());
        state.add_ssh_tunnel(tunnel("bastion"));
    });

    cx.update(|cx| fixture.writer.flush(&fixture.app_state, cx));

    let loaded = stored(&fixture, cx);
    assert_eq!(loaded.proxy_profiles, vec![profile]);
    assert_eq!(loaded.ssh_tunnels.len(), 1);
    assert_eq!(fixture.writer.writes_made(), 2);

    cx.run_until_parked();

    assert_eq!(fixture.writer.writes_made(), 2, "nothing is written twice");
}

#[gpui::test]
fn the_audit_event_carries_the_outcome_of_the_write(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    cx.update(|cx| fixture.app_state.read(cx).audit_service().set_enabled(true));
    refuse_writes_to("cfg_proxy_profiles", &fixture, cx);

    run(&fixture, cx, |state| state.add_proxy(proxy("unlucky")));
    run(&fixture, cx, |state| state.add_ssh_tunnel(tunnel("lucky")));

    let events = |cx: &mut TestAppContext| {
        let path = cx.update(|cx| {
            fixture
                .app_state
                .read(cx)
                .storage_runtime()
                .dbflux_db_path()
                .to_path_buf()
        });
        StorageRuntime::for_path(path)
            .expect("reopen the database")
            .audit()
            .expect("audit repository")
            .query(&AuditQueryFilter::default())
            .expect("query audit")
            .into_iter()
            .filter(|event| {
                matches!(
                    event.object_type.as_deref(),
                    Some("proxy_profile" | "ssh_tunnel_profile")
                )
            })
            .collect::<Vec<_>>()
    };
    assert!(
        events(cx).is_empty(),
        "no event before the outcome is known"
    );

    cx.run_until_parked();

    let mut recorded: Vec<(String, String, String)> = events(cx)
        .into_iter()
        .map(|event| {
            (
                event.object_type.unwrap_or_default(),
                event.action.unwrap_or_default(),
                event.outcome.unwrap_or_default(),
            )
        })
        .collect();
    recorded.sort();
    assert_eq!(
        recorded,
        vec![
            (
                "proxy_profile".to_string(),
                "config_create".to_string(),
                "failure".to_string()
            ),
            (
                "ssh_tunnel_profile".to_string(),
                "config_create".to_string(),
                "success".to_string()
            ),
        ]
    );
}

fn tunnel_with_dependent_profile() -> (SshTunnelProfile, ConnectionProfile) {
    let tunnel_profile = tunnel("bastion");
    let mut profile = ConnectionProfile::new("via tunnel", DbConfig::default_postgres());
    profile.access_kind = Some(AccessKind::Ssh {
        ssh_tunnel_profile_id: tunnel_profile.id,
    });

    (tunnel_profile, profile)
}

fn tunnel_audit_outcomes(fixture: &Fixture, cx: &mut TestAppContext) -> Vec<String> {
    let path = cx.update(|cx| {
        fixture
            .app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    StorageRuntime::for_path(path)
        .expect("reopen the database")
        .audit()
        .expect("audit repository")
        .query(&AuditQueryFilter::default())
        .expect("query audit")
        .into_iter()
        .filter(|event| event.object_type.as_deref() == Some("ssh_tunnel_profile"))
        .map(|event| event.outcome.unwrap_or_default())
        .collect()
}

/// The drain owns the tunnel write when the app quits: the flush stores it,
/// completes it, and so runs the profile save that waited for it.
#[gpui::test]
fn quitting_with_a_write_in_flight_runs_the_waiting_profile_save(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    cx.update(|cx| fixture.app_state.read(cx).audit_service().set_enabled(true));
    let (tunnel_profile, profile) = tunnel_with_dependent_profile();
    run(&fixture, cx, |state| {
        state.add_ssh_tunnel(tunnel_profile.clone());
        state.add_profile_in_folder(profile.clone(), None);
    });
    let _in_flight = fixture
        .writer
        .begin_next()
        .expect("the drain owns the tunnel write");

    cx.update(|cx| fixture.writer.flush(&fixture.app_state, cx));

    let loaded = stored(&fixture, cx);
    assert_eq!(loaded.ssh_tunnels, vec![tunnel_profile]);
    assert_eq!(
        loaded.profiles.len(),
        1,
        "the waiting profile save ran at quit"
    );
    assert_eq!(tunnel_audit_outcomes(&fixture, cx), vec!["success"]);
}

/// A tunnel write still queued at quit is stored, then the profile that
/// points at it.
#[gpui::test]
fn quitting_with_a_queued_write_stores_it_and_the_waiting_profile(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (tunnel_profile, profile) = tunnel_with_dependent_profile();
    run(&fixture, cx, |state| {
        state.add_ssh_tunnel(tunnel_profile.clone());
        state.add_profile_in_folder(profile.clone(), None);
    });

    cx.update(|cx| fixture.writer.flush(&fixture.app_state, cx));

    let loaded = stored(&fixture, cx);
    assert_eq!(loaded.ssh_tunnels, vec![tunnel_profile]);
    assert_eq!(loaded.profiles.len(), 1);
    assert_eq!(error_count(&fixture, cx), 0);
}

/// The drain finds the write already completed by the flush and leaves it
/// alone: its audit event is recorded once.
#[gpui::test]
fn a_write_the_flush_completed_is_not_completed_again(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    cx.update(|cx| fixture.app_state.read(cx).audit_service().set_enabled(true));
    run(&fixture, cx, |state| {
        state.add_ssh_tunnel(tunnel("bastion"))
    });
    let in_flight = fixture
        .writer
        .begin_next()
        .expect("the drain owns the write");

    cx.update(|cx| fixture.writer.flush(&fixture.app_state, cx));

    assert!(
        !fixture.writer.finish(in_flight.seq),
        "the flush took the write from the drain"
    );
    cx.run_until_parked();
    assert_eq!(tunnel_audit_outcomes(&fixture, cx), vec!["success"]);
    assert_eq!(fixture.writer.writes_made(), 1);
}

/// A failed tunnel save is reported once and does not take the profile that
/// points at it along: the profile is stored with the id it names, and saving
/// the tunnel again is enough for it to resolve.
#[gpui::test]
fn a_failed_tunnel_save_is_reported_and_the_profile_behind_it_is_stored(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    refuse_writes_to("cfg_ssh_tunnel_profiles", &fixture, cx);
    let (tunnel_profile, profile) = tunnel_with_dependent_profile();
    run(&fixture, cx, |state| {
        state.add_ssh_tunnel(tunnel_profile.clone());
        state.add_profile_in_folder(profile.clone(), None);
    });
    cx.run_until_parked();

    assert_eq!(
        error_count(&fixture, cx),
        1,
        "the tunnel failure only, once"
    );
    let loaded = stored(&fixture, cx);
    assert!(loaded.ssh_tunnels.is_empty());
    assert_eq!(loaded.profiles.len(), 1);
    assert_eq!(loaded.profiles[0].access_kind, profile.access_kind);

    accept_writes_to("cfg_ssh_tunnel_profiles", &fixture, cx);
    run(&fixture, cx, |state| {
        state.update_ssh_tunnel(tunnel_profile.clone())
    });
    cx.run_until_parked();

    let loaded = stored(&fixture, cx);
    assert_eq!(loaded.ssh_tunnels, vec![tunnel_profile]);
    assert_eq!(loaded.profiles.len(), 1);
    assert_eq!(loaded.profiles[0].access_kind, profile.access_kind);
    assert_eq!(error_count(&fixture, cx), 1);
}

/// The quit hook registered with the app, not only a direct flush, stores
/// a write nobody has run yet.
#[gpui::test]
fn the_registered_quit_hook_stores_a_pending_write(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let profile = proxy("last minute");
    run(&fixture, cx, |state| state.add_proxy(profile.clone()));
    assert!(stored(&fixture, cx).proxy_profiles.is_empty());

    cx.quit();

    assert_eq!(stored(&fixture, cx).proxy_profiles, vec![profile]);
}

#[derive(Default)]
struct RecordingSink(std::sync::Mutex<Vec<dbflux_app::access_write::AccessWrite>>);

impl dbflux_app::access_write::AccessWriteSink for RecordingSink {
    fn submit(&self, write: dbflux_app::access_write::AccessWrite) {
        self.0.lock().unwrap().push(write);
    }
}

/// The text a failed delete shows names the delete, not the save.
#[gpui::test]
fn a_failed_delete_reports_with_the_delete_text(cx: &mut TestAppContext) {
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("isolated storage runtime"),
            )
            .expect("test storage setup")
        })
    });
    let sink = Arc::new(RecordingSink::default());
    cx.update(|cx| {
        app_state.update(cx, |state, _| {
            state.defer_access_writes(sink.clone());
            state.add_proxy(proxy("corp"));
            state.add_ssh_tunnel(tunnel("bastion"));
            state.remove_proxy(0);
            state.remove_ssh_tunnel(0).expect("remove the tunnel");
        });
    });
    let writes = sink.0.lock().expect("recorded writes").clone();
    let error = dbflux_storage::error::StorageError::Data("boom".to_string());
    let texts: Vec<String> = writes
        .iter()
        .filter(|write| !write.is_save())
        .map(|write| super::failed_write_message(write, &error))
        .collect();

    assert_eq!(texts.len(), 2);
    assert!(texts[0].starts_with("Failed to delete the proxy profile"));
    assert!(texts[1].starts_with("Failed to delete the SSH tunnel profile"));
    assert!(texts.iter().all(|text| text.contains("boom")));
}

#[gpui::test]
fn the_drain_does_not_complete_a_write_the_flush_took(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    cx.update(|cx| fixture.app_state.read(cx).audit_service().set_enabled(true));
    run(&fixture, cx, |state| {
        state.add_ssh_tunnel(tunnel("bastion"))
    });
    let mut ticks = 0;
    while fixture.writer.slots().in_flight.is_none() {
        assert!(
            cx.executor().tick() && ticks < 1000,
            "the drain never took the write"
        );
        ticks += 1;
    }

    cx.update(|cx| fixture.writer.flush(&fixture.app_state, cx));
    cx.run_until_parked();

    assert_eq!(tunnel_audit_outcomes(&fixture, cx), vec!["success"]);
    assert_eq!(fixture.writer.writes_made(), 1);
    assert_eq!(error_count(&fixture, cx), 0);
}

// --- Auth profiles: the row off the foreground, the keyring steps at completion ---

mod auth_profiles {
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::rc::Rc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use dbflux_app::access_write::AuthWriteOutcome;
    use dbflux_core::secrecy::{ExposeSecret, SecretString};
    use dbflux_core::{AuthProfile, DbError, SecretStore, auth_field_secret_ref};

    use super::*;
    use crate::auth_profile_writes::{add_auth_profile, update_auth_profile};

    #[derive(Default)]
    struct KeyringState {
        values: Mutex<HashMap<String, String>>,
        refuse_writes: AtomicBool,
    }

    impl KeyringState {
        /// The stored values; a poisoned lock still holds usable values.
        fn guard(&self) -> std::sync::MutexGuard<'_, HashMap<String, String>> {
            self.values
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }
    }

    struct FakeKeyring(Arc<KeyringState>);

    impl SecretStore for FakeKeyring {
        fn is_available(&self) -> bool {
            true
        }

        fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
            Ok(self
                .0
                .guard()
                .get(secret_ref)
                .map(|value| SecretString::from(value.clone())))
        }

        fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), DbError> {
            if self.0.refuse_writes.load(Ordering::SeqCst) {
                return Err(DbError::IoError(std::io::Error::other("keyring locked")));
            }
            self.0
                .guard()
                .insert(secret_ref.to_string(), value.expose_secret().to_string());
            Ok(())
        }

        fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
            self.0.guard().remove(secret_ref);
            Ok(())
        }
    }

    type Outcomes = Rc<RefCell<Vec<AuthWriteOutcome>>>;

    struct AuthFixture {
        base: Fixture,
        keyring: Arc<KeyringState>,
        outcomes: Outcomes,
    }

    fn auth_fixture(cx: &mut TestAppContext) -> AuthFixture {
        let base = fixture(cx);
        let keyring = Arc::new(KeyringState::default());
        cx.update(|cx| {
            base.app_state.update(cx, |state, _| {
                *state.secret_store().write().expect("secret store lock") =
                    Box::new(FakeKeyring(keyring.clone()));
            });
        });

        AuthFixture {
            base,
            keyring,
            outcomes: Rc::default(),
        }
    }

    impl AuthFixture {
        fn add(&self, profile: &AuthProfile, cx: &mut TestAppContext) {
            let outcomes = self.outcomes.clone();
            cx.update(|cx| {
                add_auth_profile(
                    &self.base.app_state,
                    profile.clone(),
                    cx,
                    move |outcome, _| outcomes.borrow_mut().push(outcome),
                )
            });
        }

        fn update(&self, profile: &AuthProfile, cx: &mut TestAppContext) {
            let outcomes = self.outcomes.clone();
            cx.update(|cx| {
                update_auth_profile(
                    &self.base.app_state,
                    profile.clone(),
                    cx,
                    move |outcome, _| outcomes.borrow_mut().push(outcome),
                )
            });
        }

        fn remove_first(&self, cx: &mut TestAppContext) {
            run(&self.base, cx, |state| {
                state.remove_auth_profile(0);
            });
        }

        fn stored_profiles(&self, cx: &mut TestAppContext) -> Vec<AuthProfile> {
            stored(&self.base, cx).auth_profiles
        }

        fn holds(&self, id: Uuid, field: &str, value: &str) -> bool {
            self.keyring
                .values
                .lock()
                .expect("keyring values")
                .get(&auth_field_secret_ref(&id, field))
                .is_some_and(|stored| stored == value)
        }

        fn keyring_is_empty(&self) -> bool {
            self.keyring
                .values
                .lock()
                .expect("keyring values")
                .is_empty()
        }
    }

    fn profile(name: &str, secrets: &[(&str, &str)]) -> AuthProfile {
        AuthProfile {
            id: Uuid::new_v4(),
            name: name.to_string(),
            provider_id: "custom".to_string(),
            fields: HashMap::from([("region".to_string(), "eu-west-1".to_string())]),
            secret_fields: secrets
                .iter()
                .map(|(field, value)| (field.to_string(), SecretString::from(value.to_string())))
                .collect(),
            enabled: true,
            read_only: false,
            dangling_origin: None,
        }
    }

    const STORED: AuthWriteOutcome = AuthWriteOutcome::Stored {
        secrets_persisted: true,
    };

    fn auth_audit(
        fixture: &Fixture,
        cx: &mut TestAppContext,
    ) -> Vec<(String, String, Option<String>)> {
        let path = cx.update(|cx| {
            fixture
                .app_state
                .read(cx)
                .storage_runtime()
                .dbflux_db_path()
                .to_path_buf()
        });
        let mut events: Vec<(String, String, Option<String>)> = StorageRuntime::for_path(path)
            .expect("reopen the database")
            .audit()
            .expect("audit repository")
            .query(&AuditQueryFilter::default())
            .expect("query audit")
            .into_iter()
            .filter(|event| event.object_type.as_deref() == Some("auth_profile"))
            .map(|event| {
                (
                    event.action.unwrap_or_default(),
                    event.outcome.unwrap_or_default(),
                    event.summary,
                )
            })
            .collect();
        events.sort();
        events
    }

    /// The list has the profile at once; the row and the secret reach storage
    /// only when the executor runs, the secret after the row.
    #[gpui::test]
    fn an_auth_profile_reaches_storage_only_after_the_executor_runs(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        let added = profile("corp", &[("token", "fake-one")]);

        fixture.add(&added, cx);

        assert_eq!(
            run(&fixture.base, cx, |state| state.list_auth_profiles().len()),
            1
        );
        assert!(fixture.stored_profiles(cx).is_empty());
        assert!(fixture.keyring_is_empty());
        assert_eq!(fixture.base.writer.writes_made(), 0);
        assert!(fixture.outcomes.borrow().is_empty(), "no answer yet");

        cx.run_until_parked();

        assert_eq!(fixture.stored_profiles(cx).len(), 1);
        assert!(fixture.holds(added.id, "token", "fake-one"));
        assert_eq!(*fixture.outcomes.borrow(), vec![STORED]);
        assert_eq!(
            fixture.base.writer.writes_made(),
            1,
            "one write per request"
        );
        assert_eq!(error_count(&fixture.base, cx), 0);
    }

    #[gpui::test]
    fn the_callback_learns_that_the_keyring_refused_the_secret(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        fixture.keyring.refuse_writes.store(true, Ordering::SeqCst);

        fixture.add(&profile("corp", &[("token", "fake-one")]), cx);
        cx.run_until_parked();

        assert_eq!(
            *fixture.outcomes.borrow(),
            vec![AuthWriteOutcome::Stored {
                secrets_persisted: false
            }]
        );
        assert_eq!(fixture.stored_profiles(cx).len(), 1);
    }

    /// A failed row write stores no secret, is reported once, and tells the
    /// callback the row is not stored.
    #[gpui::test]
    fn a_failed_row_write_is_reported_once_and_stores_no_secret(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        refuse_writes_to("cfg_auth_profiles", &fixture.base, cx);

        fixture.add(&profile("corp", &[("token", "fake-one")]), cx);
        cx.run_until_parked();

        assert_eq!(
            *fixture.outcomes.borrow(),
            vec![AuthWriteOutcome::RowNotStored]
        );
        assert!(fixture.keyring_is_empty());
        assert!(fixture.stored_profiles(cx).is_empty());
        assert_eq!(error_count(&fixture.base, cx), 1, "reported once");
        assert_eq!(
            run(&fixture.base, cx, |state| state.list_auth_profiles().len()),
            1,
            "the list keeps the profile"
        );
    }

    #[gpui::test]
    fn an_update_whose_row_write_fails_keeps_the_previous_secrets(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        let original = profile("corp", &[("token", "fake-one"), ("extra", "fake-two")]);
        fixture.add(&original, cx);
        cx.run_until_parked();
        dbflux_storage::test_support::execute_batch_at(
            &cx.update(|cx| {
                fixture
                    .base
                    .app_state
                    .read(cx)
                    .storage_runtime()
                    .dbflux_db_path()
                    .to_path_buf()
            }),
            "CREATE TRIGGER refuse_field_delete BEFORE DELETE ON cfg_auth_profile_fields \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("install trigger");

        let mut edited = original.clone();
        edited.name = "renamed".to_string();
        edited.secret_fields.remove("extra");
        edited.secret_fields.insert(
            "token".to_string(),
            SecretString::from("fake-three".to_string()),
        );
        fixture.update(&edited, cx);
        cx.run_until_parked();

        assert_eq!(fixture.stored_profiles(cx)[0].name, "corp");
        assert!(fixture.holds(original.id, "token", "fake-one"));
        assert!(fixture.holds(original.id, "extra", "fake-two"));
        assert_eq!(error_count(&fixture.base, cx), 1);
    }

    #[gpui::test]
    fn a_remove_deletes_the_row_and_the_keyring_entries(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        let original = profile("corp", &[("token", "fake-one")]);
        fixture.add(&original, cx);
        cx.run_until_parked();

        fixture.remove_first(cx);

        assert_eq!(
            fixture.stored_profiles(cx).len(),
            1,
            "waits for the executor"
        );
        assert!(fixture.holds(original.id, "token", "fake-one"));

        cx.run_until_parked();

        assert!(fixture.stored_profiles(cx).is_empty());
        assert!(fixture.keyring_is_empty());
        assert_eq!(error_count(&fixture.base, cx), 0);
    }

    /// A failed row delete is reported with the delete text, and the stored
    /// row keeps its secret.
    #[gpui::test]
    fn a_failed_row_delete_is_reported_and_keeps_the_secret(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        let original = profile("corp", &[("token", "fake-one")]);
        fixture.add(&original, cx);
        cx.run_until_parked();
        let path = cx.update(|cx| {
            fixture
                .base
                .app_state
                .read(cx)
                .storage_runtime()
                .dbflux_db_path()
                .to_path_buf()
        });
        dbflux_storage::test_support::execute_batch_at(
            &path,
            "CREATE TRIGGER refuse_delete BEFORE DELETE ON cfg_auth_profiles \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("install trigger");

        fixture.remove_first(cx);
        cx.run_until_parked();

        assert_eq!(error_count(&fixture.base, cx), 1);
        assert_eq!(fixture.stored_profiles(cx).len(), 1);
        assert!(fixture.holds(original.id, "token", "fake-one"));
    }

    #[gpui::test]
    fn two_updates_end_with_the_last_ones_row_and_secret(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        let original = profile("corp", &[("token", "fake-one")]);
        fixture.add(&original, cx);
        cx.run_until_parked();

        let mut first = original.clone();
        first.name = "first".to_string();
        first.secret_fields.clear();
        let mut second = original.clone();
        second.name = "second".to_string();
        second.secret_fields.insert(
            "token".to_string(),
            SecretString::from("fake-two".to_string()),
        );
        fixture.update(&first, cx);
        fixture.update(&second, cx);
        cx.run_until_parked();

        assert_eq!(fixture.stored_profiles(cx)[0].name, "second");
        assert!(fixture.holds(original.id, "token", "fake-two"));
        assert_eq!(fixture.outcomes.borrow().len(), 3, "one answer per request");
    }

    #[gpui::test]
    fn an_update_then_a_remove_ends_removed_without_keyring_entries(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        let original = profile("corp", &[("token", "fake-one")]);
        fixture.add(&original, cx);
        cx.run_until_parked();

        let mut edited = original.clone();
        edited.name = "edited".to_string();
        fixture.update(&edited, cx);
        fixture.remove_first(cx);
        cx.run_until_parked();

        assert!(fixture.stored_profiles(cx).is_empty());
        assert!(fixture.keyring_is_empty());
    }

    /// Quitting with a write in flight stores it, runs its keyring step and
    /// its callback, and the drain does not complete it a second time.
    #[gpui::test]
    fn quitting_with_an_auth_write_in_flight_completes_it(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        cx.update(|cx| {
            fixture
                .base
                .app_state
                .read(cx)
                .audit_service()
                .set_enabled(true)
        });
        let added = profile("corp", &[("token", "fake-one")]);
        fixture.add(&added, cx);
        let in_flight = fixture
            .base
            .writer
            .begin_next()
            .expect("the drain owns the write");

        cx.update(|cx| fixture.base.writer.flush(&fixture.base.app_state, cx));

        assert_eq!(fixture.stored_profiles(cx).len(), 1);
        assert!(fixture.holds(added.id, "token", "fake-one"));
        assert_eq!(*fixture.outcomes.borrow(), vec![STORED]);
        assert_eq!(auth_audit(&fixture.base, cx).len(), 1);
        assert!(
            !fixture.base.writer.finish(in_flight.seq),
            "the flush took it"
        );

        cx.run_until_parked();

        assert_eq!(auth_audit(&fixture.base, cx).len(), 1, "recorded once");
        assert_eq!(fixture.outcomes.borrow().len(), 1, "answered once");
        assert_eq!(
            run(&fixture.base, cx, |state| state.pending_auth_write_count()),
            0
        );
    }

    /// Writes still queued at quit are stored in request order, each with its
    /// keyring step: the last of two updates wins, and a queued remove ends
    /// with no row and no entries.
    #[gpui::test]
    fn quitting_with_queued_auth_writes_stores_them_in_order(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        let original = profile("corp", &[("token", "fake-one")]);
        fixture.add(&original, cx);
        cx.run_until_parked();

        let mut edited = original.clone();
        edited.name = "edited".to_string();
        edited.secret_fields.insert(
            "token".to_string(),
            SecretString::from("fake-two".to_string()),
        );
        fixture.update(&edited, cx);
        let other = profile("other", &[("key", "fake-three")]);
        fixture.add(&other, cx);
        fixture.remove_first(cx);

        cx.update(|cx| fixture.base.writer.flush(&fixture.base.app_state, cx));

        let stored_names: Vec<String> = fixture
            .stored_profiles(cx)
            .into_iter()
            .map(|stored| stored.name)
            .collect();
        assert_eq!(stored_names, vec!["other"]);
        assert!(fixture.holds(other.id, "key", "fake-three"));
        assert!(!fixture.holds(original.id, "token", "fake-two"));
        assert_eq!(
            run(&fixture.base, cx, |state| state.pending_auth_write_count()),
            0,
            "no secret value is kept after the flush"
        );
    }

    /// The failed update is in flight and the removal queued when the app
    /// quits: the flush leaves no keyring entry of the removed profile.
    #[gpui::test]
    fn quitting_with_a_failed_update_in_flight_and_a_remove_queued_leaves_no_entry(
        cx: &mut TestAppContext,
    ) {
        let fixture = auth_fixture(cx);
        let original = profile("corp", &[("token", "fake-one"), ("extra", "fake-two")]);
        fixture.add(&original, cx);
        cx.run_until_parked();
        refuse_writes_to("cfg_auth_profile_fields", &fixture.base, cx);

        let mut edited = original.clone();
        edited.secret_fields.remove("extra");
        fixture.update(&edited, cx);
        let _in_flight = fixture
            .base
            .writer
            .begin_next()
            .expect("the drain owns the update");
        fixture.remove_first(cx);

        cx.update(|cx| fixture.base.writer.flush(&fixture.base.app_state, cx));

        assert!(fixture.stored_profiles(cx).is_empty());
        assert!(fixture.keyring_is_empty());
    }

    #[gpui::test]
    fn the_audit_event_of_an_auth_write_carries_its_outcome(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        cx.update(|cx| {
            fixture
                .base
                .app_state
                .read(cx)
                .audit_service()
                .set_enabled(true)
        });
        let kept = profile("kept", &[]);
        fixture.add(&kept, cx);
        assert!(
            auth_audit(&fixture.base, cx).is_empty(),
            "no event before the outcome is known"
        );
        cx.run_until_parked();
        refuse_writes_to("cfg_auth_profiles", &fixture.base, cx);
        fixture.add(&profile("unlucky", &[]), cx);
        cx.run_until_parked();

        let events = auth_audit(&fixture.base, cx);

        assert_eq!(
            events,
            vec![
                (
                    "config_create".to_string(),
                    "failure".to_string(),
                    Some("Created auth profile 'unlucky'".to_string())
                ),
                (
                    "config_create".to_string(),
                    "success".to_string(),
                    Some("Created auth profile 'kept'".to_string())
                ),
            ]
        );
    }

    #[gpui::test]
    fn an_auth_write_and_a_connection_write_queued_together_are_both_stored_after_the_drain(
        cx: &mut TestAppContext,
    ) {
        let fixture = auth_fixture(cx);
        fixture.add(&profile("corp", &[]), cx);
        let connection = ConnectionProfile::new("pg", DbConfig::default_postgres());

        run(&fixture.base, cx, |state| {
            state.add_profile_in_folder(connection.clone(), None)
        });

        assert!(stored(&fixture.base, cx).profiles.is_empty());

        cx.run_until_parked();

        assert_eq!(stored(&fixture.base, cx).profiles.len(), 1);
        assert_eq!(error_count(&fixture.base, cx), 0);
    }

    /// The text of a failed auth write names the auth profile and the action.
    #[gpui::test]
    fn failed_auth_writes_report_with_their_own_texts(cx: &mut TestAppContext) {
        let fixture = auth_fixture(cx);
        let sink = Arc::new(RecordingSink::default());
        cx.update(|cx| {
            fixture.base.app_state.update(cx, |state, _| {
                state.defer_access_writes(sink.clone());
                state.add_auth_profile(profile("corp", &[]));
                state.remove_auth_profile(0);
            });
        });
        let writes = sink.0.lock().expect("recorded writes").clone();
        let error = dbflux_storage::error::StorageError::Data("boom".to_string());

        let texts: Vec<String> = writes
            .iter()
            .map(|write| super::super::failed_write_message(write, &error))
            .collect();

        assert_eq!(texts.len(), 2);
        assert!(texts[0].starts_with("Failed to save the auth profile"));
        assert!(texts[1].starts_with("Failed to delete the auth profile"));
        assert!(texts.iter().all(|text| text.contains("boom")));
    }
}

mod connection_profiles {
    use std::cell::RefCell;
    use std::rc::Rc;

    use dbflux_app::access_write::ProfileWriteOutcome;

    use super::*;

    /// Adds `profile` and registers `on_done` for its write, the way the
    /// connection manager does.
    fn add_watched(
        app_state: &Entity<AppStateEntity>,
        profile: ConnectionProfile,
        cx: &mut gpui::App,
        on_done: impl FnOnce(ProfileWriteOutcome, &mut gpui::App) + 'static,
    ) {
        let save = app_state.update(cx, |state, _| state.add_profile_in_folder(profile, None));
        let dbflux_app::access_write::ProfileSave::Deferred(ticket) = save else {
            panic!("a writer is installed, so the save is deferred");
        };
        app_state.update(cx, |state, _| {
            state
                .profile_write_completions
                .register(ticket, Box::new(on_done));
        });
    }

    fn plain(name: &str) -> ConnectionProfile {
        ConnectionProfile::new(name, DbConfig::default_postgres())
    }

    fn stored_names(fixture: &Fixture, cx: &mut TestAppContext) -> Vec<String> {
        let mut names: Vec<String> = stored(fixture, cx)
            .profiles
            .into_iter()
            .map(|profile| profile.name)
            .collect();
        names.sort();
        names
    }

    fn audit_rows(fixture: &Fixture, cx: &mut TestAppContext) -> Vec<(String, String)> {
        let path = cx.update(|cx| {
            fixture
                .app_state
                .read(cx)
                .storage_runtime()
                .dbflux_db_path()
                .to_path_buf()
        });
        let mut rows: Vec<(String, String)> = StorageRuntime::for_path(path)
            .expect("reopen the database")
            .audit()
            .expect("audit repository")
            .query(&AuditQueryFilter::default())
            .expect("query audit")
            .into_iter()
            .filter(|event| event.object_type.as_deref() == Some("connection_profile"))
            .map(|event| {
                (
                    event.action.unwrap_or_default(),
                    event.outcome.unwrap_or_default(),
                )
            })
            .collect();
        rows.sort();
        rows
    }

    /// The row is not written on the foreground: the list has the profile at
    /// once, and the database has it only after the executor ran, in one
    /// write.
    #[gpui::test]
    fn a_profile_reaches_the_database_only_after_the_executor_runs(cx: &mut TestAppContext) {
        let fixture = fixture(cx);
        let profile = plain("analytics");

        run(&fixture, cx, |state| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        assert_eq!(
            run(&fixture, cx, |state| state.profiles().to_vec()),
            std::slice::from_ref(&profile)
        );
        assert!(stored(&fixture, cx).profiles.is_empty());
        assert_eq!(fixture.writer.writes_made(), 0);

        cx.run_until_parked();

        assert_eq!(stored(&fixture, cx).profiles, vec![profile]);
        assert_eq!(fixture.writer.writes_made(), 1);
        assert_eq!(error_count(&fixture, cx), 0);
    }

    /// Editing one profile writes that profile, not the list.
    #[gpui::test]
    fn editing_one_profile_does_not_rewrite_the_others(cx: &mut TestAppContext) {
        let fixture = fixture(cx);
        run(&fixture, cx, |state| {
            for name in ["first", "second", "third"] {
                state.add_profile_in_folder(plain(name), None);
            }
        });
        cx.run_until_parked();
        assert_eq!(fixture.writer.writes_made(), 3);

        run(&fixture, cx, |state| {
            let mut edited = state.profiles()[1].clone();
            edited.name = "second, edited".to_string();
            state.update_profile(edited)
        });
        cx.run_until_parked();

        assert_eq!(fixture.writer.writes_made(), 4, "one write for one edit");
        assert_eq!(
            stored_names(&fixture, cx),
            ["first", "second, edited", "third"]
        );
    }

    /// A failed write is reported once, the profiles after it are still
    /// stored, and the next save of the failed profile stores it.
    #[gpui::test]
    fn a_failed_profile_write_is_reported_once_and_stops_nothing(cx: &mut TestAppContext) {
        let fixture = fixture(cx);
        refuse_writes_to("cfg_connection_profiles", &fixture, cx);
        let unlucky = plain("unlucky");

        run(&fixture, cx, |state| {
            state.add_profile_in_folder(unlucky.clone(), None);
        });
        cx.run_until_parked();
        assert_eq!(error_count(&fixture, cx), 1, "reported once");
        assert!(stored(&fixture, cx).profiles.is_empty());
        assert_eq!(
            run(&fixture, cx, |state| state.profiles().len()),
            1,
            "the list keeps the change"
        );

        accept_writes_to("cfg_connection_profiles", &fixture, cx);
        run(&fixture, cx, |state| {
            state.add_profile_in_folder(plain("lucky"), None);
            state.update_profile(unlucky.clone());
        });
        cx.run_until_parked();

        assert_eq!(stored_names(&fixture, cx), ["lucky", "unlucky"]);
        assert_eq!(error_count(&fixture, cx), 1, "nothing else was reported");
    }

    /// The failure of a delete is reported with the delete text, once, and
    /// the profile is gone from the list.
    #[gpui::test]
    fn a_failed_profile_delete_is_reported_once(cx: &mut TestAppContext) {
        let fixture = fixture(cx);
        run(&fixture, cx, |state| {
            state.add_profile_in_folder(plain("stubborn"), None);
        });
        cx.run_until_parked();
        let path = cx.update(|cx| {
            fixture
                .app_state
                .read(cx)
                .storage_runtime()
                .dbflux_db_path()
                .to_path_buf()
        });
        dbflux_storage::test_support::execute_batch_at(
            &path,
            "CREATE TRIGGER refuse_delete BEFORE DELETE ON cfg_connection_profiles \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("install trigger");

        run(&fixture, cx, |state| state.remove_profile(0));
        cx.run_until_parked();

        assert_eq!(error_count(&fixture, cx), 1);
        assert!(run(&fixture, cx, |state| state.profiles().is_empty()));
        assert_eq!(stored_names(&fixture, cx), ["stubborn"]);
    }

    #[gpui::test]
    fn the_texts_of_a_failed_profile_write_name_the_action(cx: &mut TestAppContext) {
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup")
            })
        });
        let sink = Arc::new(super::RecordingSink::default());
        cx.update(|cx| {
            app_state.update(cx, |state, _| {
                state.defer_access_writes(sink.clone());
                state.add_profile_in_folder(plain("corp"), None);
                state.remove_profile(0);
            });
        });
        let writes = sink.0.lock().expect("recorded writes").clone();
        let error = dbflux_storage::error::StorageError::Data("boom".to_string());

        let texts: Vec<String> = writes
            .iter()
            .map(|write| super::super::failed_write_message(write, &error))
            .collect();

        assert_eq!(texts.len(), 2);
        assert!(texts[0].starts_with("Failed to save the connection profile"));
        assert!(texts[1].starts_with("Failed to delete the connection profile"));
        assert!(texts.iter().all(|text| text.contains("boom")));
    }

    #[gpui::test]
    fn the_audit_event_is_recorded_at_completion_with_the_real_outcome(cx: &mut TestAppContext) {
        let fixture = fixture(cx);
        cx.update(|cx| fixture.app_state.read(cx).audit_service().set_enabled(true));
        run(&fixture, cx, |state| {
            state.add_profile_in_folder(plain("kept"), None);
        });
        assert!(audit_rows(&fixture, cx).is_empty(), "not before the write");
        cx.run_until_parked();

        refuse_writes_to("cfg_connection_profiles", &fixture, cx);
        run(&fixture, cx, |state| {
            state.add_profile_in_folder(plain("refused"), None);
        });
        cx.run_until_parked();

        assert_eq!(
            audit_rows(&fixture, cx),
            vec![
                ("config_create".to_string(), "failure".to_string()),
                ("config_create".to_string(), "success".to_string()),
            ]
        );
    }

    /// The caller of a save hears the outcome once the write has landed, and
    /// only then.
    #[gpui::test]
    fn the_callback_runs_when_the_write_lands(cx: &mut TestAppContext) {
        let fixture = fixture(cx);
        let outcomes = Rc::new(RefCell::new(Vec::new()));

        cx.update(|cx| {
            let outcomes = outcomes.clone();
            add_watched(
                &fixture.app_state,
                plain("watched"),
                cx,
                move |outcome, _| outcomes.borrow_mut().push(outcome),
            );
        });
        assert!(outcomes.borrow().is_empty(), "the write has not run");

        cx.run_until_parked();

        assert_eq!(*outcomes.borrow(), [ProfileWriteOutcome::Stored]);
    }

    #[gpui::test]
    fn the_callback_hears_a_failed_write_that_was_reported_once(cx: &mut TestAppContext) {
        let fixture = fixture(cx);
        refuse_writes_to("cfg_connection_profiles", &fixture, cx);
        let outcomes = Rc::new(RefCell::new(Vec::new()));

        cx.update(|cx| {
            let outcomes = outcomes.clone();
            add_watched(
                &fixture.app_state,
                plain("refused"),
                cx,
                move |outcome, _| outcomes.borrow_mut().push(outcome),
            );
        });
        cx.run_until_parked();

        assert_eq!(*outcomes.borrow(), [ProfileWriteOutcome::NotStored]);
        assert_eq!(error_count(&fixture, cx), 1);
    }

    /// A callback registered for a write that the quit flush completes runs
    /// there, once.
    #[gpui::test]
    fn the_quit_flush_completes_the_callback_once(cx: &mut TestAppContext) {
        let fixture = fixture(cx);
        let outcomes = Rc::new(RefCell::new(Vec::new()));
        cx.update(|cx| {
            let outcomes = outcomes.clone();
            add_watched(
                &fixture.app_state,
                plain("last minute"),
                cx,
                move |outcome, _| outcomes.borrow_mut().push(outcome),
            );
        });

        cx.update(|cx| fixture.writer.flush(&fixture.app_state, cx));
        cx.run_until_parked();

        assert_eq!(*outcomes.borrow(), [ProfileWriteOutcome::Stored]);
        assert_eq!(fixture.writer.writes_made(), 1);
    }

    /// The drain owns the tunnel write when the app quits, the profile writes
    /// are queued behind it: the flush stores all of them, in
    /// order, and completes each once.
    #[gpui::test]
    fn quitting_with_profile_writes_in_flight_and_queued_stores_them_all(cx: &mut TestAppContext) {
        let fixture = fixture(cx);
        cx.update(|cx| fixture.app_state.read(cx).audit_service().set_enabled(true));
        let (tunnel_profile, through_tunnel) = tunnel_with_dependent_profile();
        run(&fixture, cx, |state| {
            state.add_ssh_tunnel(tunnel_profile.clone());
            state.add_profile_in_folder(through_tunnel.clone(), None);
            state.add_profile_in_folder(plain("queued"), None);
        });
        let _in_flight = fixture.writer.begin_next().expect("the drain owns a write");

        cx.update(|cx| fixture.writer.flush(&fixture.app_state, cx));
        cx.run_until_parked();

        let loaded = stored(&fixture, cx);
        assert_eq!(loaded.ssh_tunnels, vec![tunnel_profile]);
        assert_eq!(stored_names(&fixture, cx), ["queued", "via tunnel"]);
        assert_eq!(
            audit_rows(&fixture, cx),
            vec![
                ("config_create".to_string(), "success".to_string()),
                ("config_create".to_string(), "success".to_string()),
            ],
            "each write is completed once"
        );
        assert_eq!(error_count(&fixture, cx), 0);
    }

    /// A profile whose URI carries a password, as the form builds it before
    /// the password is taken out.
    fn profile_with_uri_password(name: &str) -> ConnectionProfile {
        let mut sensitive = plain(name);
        let mut config = serde_json::to_value(&sensitive.config).expect("serialize the config");
        let fields = config
            .as_object_mut()
            .and_then(|object| object.values_mut().next())
            .and_then(|variant| variant.as_object_mut())
            .expect("the config serializes as a tagged object");
        fields.insert("use_uri".to_string(), serde_json::Value::Bool(true));
        fields.insert(
            "uri".to_string(),
            serde_json::Value::String(
                "postgres://svc:hunter2-not-a-real-secret@db.example/app".to_string(),
            ),
        );
        sensitive.config = serde_json::from_value(config).expect("deserialize the config");

        sensitive
    }

    /// What the Debug output of a queued write guarantees by itself: the id
    /// and the name of the profile, never its config, even when the URI was
    /// not sanitized first.
    #[gpui::test]
    fn the_debug_output_of_a_queued_write_holds_neither_the_password_nor_the_uri(
        cx: &mut TestAppContext,
    ) {
        let fixture = fixture(cx);
        let unsanitized = profile_with_uri_password("unsanitized");

        run(&fixture, cx, |state| {
            state.add_profile_in_folder(unsanitized.clone(), None);
        });

        let rendered = format!(
            "{:?}",
            fixture
                .writer
                .slots()
                .pending
                .iter()
                .map(|entry| entry.write.clone())
                .collect::<Vec<_>>()
        );
        assert!(rendered.contains("unsanitized"), "{rendered}");
        assert!(
            !rendered.contains("hunter2-not-a-real-secret"),
            "{rendered}"
        );
        assert!(!rendered.contains("db.example"), "{rendered}");
        assert!(!rendered.contains("postgres://"), "{rendered}");
    }

    /// Nothing of a profile's secrets is in what the writer queues once the
    /// password has been taken out of the URI. Taking it out is the caller's
    /// job (the connection manager form does it before it requests the save):
    /// the writer stores a profile as it is given, so this pins what happens
    /// to a profile sanitized that way, not that the writer sanitizes.
    #[gpui::test]
    fn a_profile_sanitized_by_its_caller_is_queued_and_stored_without_the_password(
        cx: &mut TestAppContext,
    ) {
        let fixture = fixture(cx);
        let mut sensitive = profile_with_uri_password("sensitive");
        assert!(
            sensitive.config.strip_uri_password().is_some(),
            "the fixture carries a password in its URI"
        );

        run(&fixture, cx, |state| {
            state.add_profile_in_folder(sensitive.clone(), None);
        });

        let rendered = format!(
            "{:?}",
            fixture
                .writer
                .slots()
                .pending
                .iter()
                .map(|entry| entry.write.clone())
                .collect::<Vec<_>>()
        );
        assert!(
            !rendered.contains("hunter2-not-a-real-secret"),
            "{rendered}"
        );
        assert!(rendered.contains("sensitive"), "{rendered}");
        cx.run_until_parked();
        let loaded = stored(&fixture, cx);
        let stored_config =
            serde_json::to_string(&loaded.profiles[0].config).expect("serialize the stored config");
        assert!(stored_config.contains("db.example"), "the URI is stored");
        assert!(!stored_config.contains("hunter2-not-a-real-secret"));
    }
}
