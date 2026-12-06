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
        state.remove_ssh_tunnel(0);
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

    run(&fixture, cx, |state| state.remove_ssh_tunnel(0));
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
/// stored after the proxy row: its foreign key would reject it before.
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

/// Deleting a proxy that a connection profile uses: the profile is saved
/// without the proxy at once, the row delete lands later, and neither order
/// fails or leaves a reference.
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
    assert_eq!(before_the_executor_runs.profiles[0].proxy_profile_id, None);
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
/// step could: the row delete lands first and nulls the stored reference
/// (ON DELETE SET NULL), then the profile save writes the same null.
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

/// A failed access write still releases the profile save that waited for it.
/// The profile save then fails on its foreign key, which only logs today; the
/// user sees the access failure once, and later profile saves run.
#[gpui::test]
fn a_failed_tunnel_save_still_releases_the_waiting_profile_save(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    refuse_writes_to("cfg_ssh_tunnel_profiles", &fixture, cx);
    let (tunnel_profile, profile) = tunnel_with_dependent_profile();
    run(&fixture, cx, |state| {
        state.add_ssh_tunnel(tunnel_profile.clone());
        state.add_profile_in_folder(profile.clone(), None);
    });
    cx.run_until_parked();

    assert_eq!(error_count(&fixture, cx), 1, "the access failure, once");
    assert!(stored(&fixture, cx).profiles.is_empty());

    accept_writes_to("cfg_ssh_tunnel_profiles", &fixture, cx);
    run(&fixture, cx, |state| {
        state.update_ssh_tunnel(tunnel_profile.clone())
    });
    cx.run_until_parked();
    run(&fixture, cx, |state| state.save_profiles());

    let loaded = stored(&fixture, cx);
    assert_eq!(loaded.ssh_tunnels, vec![tunnel_profile]);
    assert_eq!(
        loaded.profiles.len(),
        1,
        "a later profile save runs normally"
    );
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
            state.remove_ssh_tunnel(0);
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
