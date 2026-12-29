//! The menu entries and the rename against a scripted machine.

use dbflux_core::SchemaNodeId;
use dbflux_ipc::daemon_socket::{
    ALL_CAPABILITIES, OperatorCapability, OperatorOp, OperatorReply, ProfileSettings,
    ProfileSummary, StoreState, error_code,
};
use dbflux_machine_link::scripted::{ScriptedMachine, unscripted};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::AppStateEntity;
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
use uuid::Uuid;

use crate::Sidebar;
use crate::machines::test_support::{enrolled_machine, test_host_with_connector, wait_until};

fn machine(update: OperatorReply) -> ScriptedMachine {
    ScriptedMachine::new(move |op| match op {
        OperatorOp::ReadProfile { .. } => OperatorReply::ProfileSettings {
            settings: Box::new(ProfileSettings {
                profile: serde_json::json!({"name": "shop-eu", "kept": true}),
                proxy_profile: None,
                stored: Vec::new(),
                auth_profile_name: None,
            }),
        },
        OperatorOp::UpdateProfile { .. } => update.clone(),
        OperatorOp::ListProfiles => OperatorReply::Profiles {
            profiles: vec![ProfileSummary {
                id: "remote-1".to_string(),
                name: "shop-eu".to_string(),
                driver: "postgres".to_string(),
                environment: None,
                read_only: false,
                secret_source: "store".to_string(),
                driver_metadata: None,
            }],
        },
        OperatorOp::StoreStatus => OperatorReply::StoreStatus {
            state: StoreState::Unlocked,
            started_at_epoch_ms: 0,
            unavailable_profiles: 0,
            agent_calls_refused: 0,
        },
        other => unscripted(other),
    })
}

struct Fixture {
    state: Entity<AppStateEntity>,
    sidebar: Entity<Sidebar>,
    machine_id: String,
    profile: Uuid,
    _directory: tempfile::TempDir,
}

fn fixture<'a>(
    cx: &'a mut TestAppContext,
    machine: &ScriptedMachine,
) -> (Fixture, &'a mut VisualTestContext) {
    cx.update(|cx| {
        gpui_component::init(cx);
        let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
        cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
    });
    let (host, directory, _keyring) = test_host_with_connector(machine.connector());
    let state = cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("storage");
            let mut state = AppStateEntity::new_with_storage_runtime(runtime).expect("app state");
            state.use_machines_host(host.clone());
            state
        })
    });
    let (sidebar, window) =
        cx.add_window_view(|window, cx| Sidebar::new(state.clone(), window, cx));
    let record = enrolled_machine(&host, window);
    sidebar.update(window, |sidebar, cx| {
        sidebar
            .machines
            .update(cx, |machines, cx| machines.refresh(cx))
    });
    host.connect(record.id()).expect("the link starts");
    wait_until(window, |window| {
        state.read_with(window, |state, _| {
            !state.remote_profiles().for_machine(record.id()).is_empty()
        })
    });
    let profile = state.read_with(window, |state, _| {
        state.remote_profiles().for_machine(record.id())[0].local_id
    });

    (
        Fixture {
            state,
            sidebar,
            machine_id: record.id().to_string(),
            profile,
            _directory: directory,
        },
        window,
    )
}

fn labels(fixture: &Fixture, item: SchemaNodeId, window: &mut VisualTestContext) -> Vec<String> {
    let item = item.to_string();
    fixture.sidebar.update(window, |sidebar, cx| {
        sidebar.open_menu_for_item(&item, gpui::Point::default(), cx);
        sidebar
            .context_menu
            .as_ref()
            .map(|menu| menu.items.iter().map(|item| item.label.clone()).collect())
            .unwrap_or_default()
    })
}

fn rename(fixture: &Fixture, name: &str, window: &mut VisualTestContext) {
    let item = SchemaNodeId::Profile {
        profile_id: fixture.profile,
    }
    .to_string();
    let name = name.to_string();
    window.update(|window, cx| {
        fixture.sidebar.update(cx, |sidebar, cx| {
            sidebar.start_rename(&item, window, cx);
            sidebar
                .rename_input
                .update(cx, |input, cx| input.set_value(&name, window, cx));
            sidebar.commit_rename(cx);
        })
    });
}

#[gpui::test]
fn a_machine_that_can_be_set_up_from_here_offers_new_edit_and_rename(cx: &mut TestAppContext) {
    let scripted = machine(unscripted(&OperatorOp::ListProfiles));
    let (fixture, window) = fixture(cx, &scripted);

    let of_machine = labels(
        &fixture,
        SchemaNodeId::Machine {
            machine_id: fixture.machine_id.clone(),
        },
        window,
    );
    let of_profile = labels(
        &fixture,
        SchemaNodeId::Profile {
            profile_id: fixture.profile,
        },
        window,
    );

    assert!(of_machine.contains(&dbflux_i18n::t!("sidebar.menu.new_connection")));
    assert!(of_profile.contains(&dbflux_i18n::t!("sidebar.menu.edit")));
    assert!(of_profile.contains(&dbflux_i18n::t!("sidebar.menu.rename")));
}

#[gpui::test]
fn a_machine_without_the_capabilities_offers_none_of_them(cx: &mut TestAppContext) {
    let capabilities = ALL_CAPABILITIES
        .iter()
        .copied()
        .filter(|capability| {
            !matches!(
                capability,
                OperatorCapability::ProfileEdit | OperatorCapability::ConnectionForm
            )
        })
        .collect();
    let scripted = ScriptedMachine::with_capabilities(capabilities, |op| match op {
        OperatorOp::ListProfiles => OperatorReply::Profiles {
            profiles: vec![ProfileSummary {
                id: "remote-1".to_string(),
                name: "shop-eu".to_string(),
                driver: "postgres".to_string(),
                environment: None,
                read_only: false,
                secret_source: "store".to_string(),
                driver_metadata: None,
            }],
        },
        other => unscripted(other),
    });
    let (fixture, window) = fixture(cx, &scripted);

    let of_machine = labels(
        &fixture,
        SchemaNodeId::Machine {
            machine_id: fixture.machine_id.clone(),
        },
        window,
    );
    let of_profile = labels(
        &fixture,
        SchemaNodeId::Profile {
            profile_id: fixture.profile,
        },
        window,
    );

    for key in [
        "sidebar.menu.new_connection",
        "sidebar.menu.edit",
        "sidebar.menu.rename",
    ] {
        let label = dbflux_i18n::t!(key);
        assert!(
            !of_machine.contains(&label) && !of_profile.contains(&label),
            "{key}"
        );
    }
}

#[gpui::test]
fn renaming_hands_every_other_setting_back_as_read(cx: &mut TestAppContext) {
    let scripted = machine(OperatorReply::ProfileUpdated {
        profile_id: "remote-1".to_string(),
        sessions_closed: 0,
        warning: None,
        auth_profile_name: None,
        auth_profile_added: None,
    });
    let (fixture, window) = fixture(cx, &scripted);
    let listings = |scripted: &ScriptedMachine| {
        scripted
            .requests()
            .iter()
            .filter(|op| matches!(op, OperatorOp::ListProfiles))
            .count()
    };
    let before = listings(&scripted);

    rename(&fixture, "shop-emea", window);
    wait_until(window, |_| listings(&scripted) > before);

    let update = scripted
        .requests()
        .into_iter()
        .find_map(|op| match op {
            OperatorOp::UpdateProfile { update } => Some(update),
            _ => None,
        })
        .expect("an update");
    assert_eq!(update.profile["name"], "shop-emea");
    assert_eq!(update.profile["kept"], true);
    assert!(update.secrets.is_empty() && update.cleared.is_empty());
    fixture.state.read_with(window, |state, _| {
        assert!(state.profiles().is_empty(), "nothing is written here");
    });
}

#[gpui::test]
fn a_refused_rename_is_reported_and_changes_nothing(cx: &mut TestAppContext) {
    let scripted = machine(OperatorReply::Error {
        code: error_code::SECRETS_LOCKED.to_string(),
        message: "locked".to_string(),
        confirmation: None,
        file_kind: None,
    });
    let (fixture, window) = fixture(cx, &scripted);

    rename(&fixture, "shop-emea", window);
    wait_until(window, |window| {
        window.update(|_, cx| {
            cx.global::<dbflux_ui_base::toast::ToastGlobal>()
                .host
                .read(cx)
                .toast_count()
                > 0
        })
    });

    fixture.state.read_with(window, |state, _| {
        let name = state
            .remote_profile(fixture.profile)
            .map(|entry| entry.summary.name.clone());
        assert_eq!(name.as_deref(), Some("shop-eu"));
    });
}

#[gpui::test]
fn a_rename_shows_the_machines_durability_warning(cx: &mut TestAppContext) {
    let scripted = machine(OperatorReply::ProfileUpdated {
        profile_id: "remote-1".to_string(),
        sessions_closed: 0,
        warning: Some("it may not survive a crash".to_string()),
        auth_profile_name: None,
        auth_profile_added: None,
    });
    let (fixture, window) = fixture(cx, &scripted);

    rename(&fixture, "shop-emea", window);

    wait_until(window, |window| {
        window.update(|_, cx| {
            cx.global::<dbflux_ui_base::toast::ToastGlobal>()
                .host
                .read(cx)
                .toast_count()
                == 1
        })
    });
    window.update(|_, cx| {
        let host = cx
            .global::<dbflux_ui_base::toast::ToastGlobal>()
            .host
            .read(cx);
        assert_eq!(
            host.last_toast_title().as_deref(),
            Some("it may not survive a crash")
        );
        assert_eq!(
            host.last_toast_kind(),
            Some(dbflux_ui_base::toast::ToastKind::Warning)
        );
    });
}

#[gpui::test]
fn a_rename_offers_reconnect_though_the_session_is_dropped_first(cx: &mut TestAppContext) {
    let scripted = machine(OperatorReply::ProfileUpdated {
        profile_id: "remote-1".to_string(),
        sessions_closed: 1,
        warning: None,
        auth_profile_name: None,
        auth_profile_added: None,
    });
    let (fixture, window) = fixture(cx, &scripted);
    let mut profile =
        dbflux_core::ConnectionProfile::new("open", dbflux_core::DbConfig::default_sqlite());
    if let dbflux_core::DbConfig::SQLite { path, .. } = &mut profile.config {
        *path = ":memory:".into();
    }
    profile.id = fixture.profile;
    fixture.state.update(window, |state, _| {
        let connection = state.drivers()["sqlite"]
            .connect_with_secrets(&profile, None, None)
            .expect("an open connection");
        state.apply_connect_profile(
            profile,
            connection.into(),
            None,
            None,
            false,
            dbflux_core::WritePrivilege::Unknown,
        );
    });
    scripted.hold(|op| matches!(op, OperatorOp::UpdateProfile { .. }));

    rename(&fixture, "shop-emea", window);
    wait_until(window, |_| {
        scripted
            .requests()
            .iter()
            .any(|op| matches!(op, OperatorOp::UpdateProfile { .. }))
    });
    fixture.state.update(window, |state, _| {
        let _teardown = state.disconnect(fixture.profile);
    });
    scripted.release(OperatorReply::ProfileUpdated {
        profile_id: "remote-1".to_string(),
        sessions_closed: 1,
        warning: None,
        auth_profile_name: None,
        auth_profile_added: None,
    });

    let offered = crate::labels::profile_updated_label("shop-eu");
    wait_until(window, |window| {
        window.update(|_, cx| {
            cx.global::<dbflux_ui_base::toast::ToastGlobal>()
                .host
                .read(cx)
                .last_toast_title()
                .is_some_and(|title| title == offered)
        })
    });
}
