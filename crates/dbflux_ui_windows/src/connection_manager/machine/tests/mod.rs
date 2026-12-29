//! The connection window against a scripted machine: what it reads, what it
//! sends, what it shows for each answer, and that nothing is written here.

mod followup;
mod picks;
mod review;
mod stored;

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use dbflux_app::machine_links::MachinesHost;
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    AccessKind, ConnectionProfile, DbConfig, DbError, ProxyProfile, SecretStore, SshAuthMethod,
    SshTunnelConfig,
};
use dbflux_ipc::daemon_socket::{
    ALL_CAPABILITIES, OperatorCapability, OperatorOp, OperatorReply, ProfileSettings,
    ProfileSummary, ProfileUpdate, SecretValue, ServedDriver, StoreState, StoredCredential,
    error_code,
};
use dbflux_machine_link::scripted::{ScriptedMachine, fleet, unscripted};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use dbflux_ui_base::{AppStateEntity, MachineProfilesChanged, MachineSignInRequested};
use gpui::prelude::*;
use gpui::{Entity, TestAppContext, WindowHandle};

use super::{
    MachineConnection, MachineSettings, MachineTarget, machine_drivers, read_machine_connection,
};
use crate::connection_manager::{
    ActiveTab, ConnectionManagerWindow, FormFocus, SslCertSlot, TestStatus, View,
};

/// Counts what is written, so a test can say nothing was.
#[derive(Clone, Default)]
struct Keyring {
    writes: Arc<Mutex<Vec<String>>>,
    /// What this computer already had saved.
    saved: Arc<Mutex<HashMap<String, String>>>,
    /// This computer has no keyring.
    missing: Arc<std::sync::atomic::AtomicBool>,
    /// A secret the keyring refuses to read.
    unreadable: Arc<Mutex<Option<String>>>,
}

impl Keyring {
    fn record(&self, secret_ref: &str) {
        self.writes
            .lock()
            .expect("writes")
            .push(secret_ref.to_string());
    }
}

impl SecretStore for Keyring {
    fn is_available(&self) -> bool {
        !self.missing.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        if self
            .unreadable
            .lock()
            .is_ok_and(|unreadable| unreadable.as_deref() == Some(secret_ref))
        {
            return Err(DbError::connection_failed("the keyring is locked"));
        }
        let saved = self
            .saved
            .lock()
            .map(|saved| saved.get(secret_ref).cloned());
        Ok(saved.ok().flatten().map(SecretString::from))
    }

    fn set(&self, secret_ref: &str, _value: &SecretString) -> Result<(), DbError> {
        self.record(secret_ref);
        Ok(())
    }

    fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
        self.record(secret_ref);
        Ok(())
    }
}

#[derive(Clone)]
struct Answers {
    settings: Arc<Mutex<OperatorReply>>,
    update: Arc<Mutex<OperatorReply>>,
    tests: Arc<Mutex<Vec<OperatorReply>>>,
    cancels: Arc<Mutex<Vec<OperatorReply>>>,
    listed: Arc<Mutex<Vec<ProfileSummary>>>,
    /// A login that stays waiting for the person.
    login_waits: Arc<std::sync::atomic::AtomicBool>,
}

fn stored(name: &str) -> StoredCredential {
    StoredCredential {
        name: name.to_string(),
        stored: Some(true),
    }
}

fn postgres() -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("shop-eu", DbConfig::default_postgres());
    if let DbConfig::Postgres {
        host,
        database,
        user,
        ..
    } = &mut profile.config
    {
        *host = "db.eu.example.com".to_string();
        *database = "shop".to_string();
        *user = "app".to_string();
    }
    profile
}

fn settings_of(
    profile: &ConnectionProfile,
    stored_names: &[&str],
    proxy: Option<&ProxyProfile>,
    auth_profile_name: Option<&str>,
) -> OperatorReply {
    OperatorReply::ProfileSettings {
        settings: Box::new(ProfileSettings {
            profile: serde_json::to_value(profile).expect("profile"),
            proxy_profile: proxy.map(|proxy| serde_json::to_value(proxy).expect("proxy")),
            stored: stored_names.iter().map(|name| stored(name)).collect(),
            auth_profile_name: auth_profile_name.map(str::to_string),
        }),
    }
}

fn updated() -> OperatorReply {
    OperatorReply::ProfileUpdated {
        profile_id: "remote-1".to_string(),
        sessions_closed: 0,
        warning: None,
        auth_profile_name: None,
        auth_profile_added: None,
    }
}

fn error(code: &str, message: &str) -> OperatorReply {
    OperatorReply::Error {
        code: code.to_string(),
        message: message.to_string(),
        confirmation: None,
        file_kind: None,
    }
}

fn tested(rtt_ms: u64) -> OperatorReply {
    OperatorReply::ProfileTested {
        test_id: "any".to_string(),
        rtt_ms: Some(rtt_ms),
    }
}

fn answers(profile: &ConnectionProfile, stored_names: &[&str]) -> Answers {
    Answers {
        settings: Arc::new(Mutex::new(settings_of(profile, stored_names, None, None))),
        update: Arc::new(Mutex::new(updated())),
        tests: Arc::new(Mutex::new(vec![tested(7)])),
        cancels: Arc::default(),
        listed: Arc::default(),
        login_waits: Arc::default(),
    }
}

fn scripted(answers: Answers, capabilities: Vec<OperatorCapability>) -> ScriptedMachine {
    ScriptedMachine::with_capabilities(capabilities, move |op| match op {
        OperatorOp::ReadProfile { .. } => answers.settings.lock().expect("settings").clone(),
        OperatorOp::UpdateProfile { .. } => answers.update.lock().expect("update").clone(),
        OperatorOp::CopyProfile { .. } => OperatorReply::ProfileCopied {
            profile_id: "remote-2".to_string(),
            warning: None,
        },
        OperatorOp::TestProfile { .. } => {
            let mut tests = answers.tests.lock().expect("tests");
            if tests.len() > 1 {
                tests.remove(0)
            } else {
                tests[0].clone()
            }
        }
        OperatorOp::CancelProfileTest { test_id } => {
            let mut cancels = answers.cancels.lock().expect("cancels");
            if cancels.is_empty() {
                OperatorReply::ProfileTestCancelled {
                    test_id: test_id.clone(),
                }
            } else {
                cancels.remove(0)
            }
        }
        OperatorOp::ListProfiles => OperatorReply::Profiles {
            profiles: answers.listed.lock().expect("listed").clone(),
        },
        OperatorOp::StartSsoLogin { .. } => {
            if answers
                .login_waits
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                OperatorReply::SsoLoginStarted {
                    login_id: "login-1".to_string(),
                    verification_url: SecretValue::new(
                        "https://device.sso.us-east-1.amazonaws.com/",
                    ),
                    user_code: SecretValue::new("ABCD-EFGH"),
                    expires_in_seconds: 600,
                }
            } else {
                OperatorReply::SsoLoginSignedIn
            }
        }
        OperatorOp::CancelSsoLogin { auth_profile } => OperatorReply::SsoLoginCancelled {
            auth_profile: auth_profile.clone(),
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

struct Rig {
    machine: ScriptedMachine,
    target: MachineTarget,
    app_state: Entity<AppStateEntity>,
    keyring: Keyring,
    changed: Rc<RefCell<Vec<String>>>,
    sign_ins: Rc<RefCell<Vec<uuid::Uuid>>>,
    _subscriptions: Vec<gpui::Subscription>,
    _directory: tempfile::TempDir,
}

fn rig(cx: &mut TestAppContext, machine: ScriptedMachine) -> Rig {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });
    cx.executor().allow_parking();

    let keyring = Keyring::default();
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("test storage runtime"),
            )
            .expect("test app state")
        })
    });
    app_state.update(cx, |state, _| {
        *state.secret_store().write().expect("secret store") = Box::new(keyring.clone());
    });

    let directory = tempfile::tempdir().expect("temp dir");
    let fleet = fleet(directory.path(), &[("vps-agents", &machine)]);
    let host = Arc::new(MachinesHost::new(fleet.links).expect("host"));
    let machine_id = fleet.records[0].id().to_string();
    host.connect(&machine_id).expect("the link starts");
    wait_until(cx, |_| {
        host.advertises(&machine_id, OperatorCapability::Sessions)
    });

    let changed = Rc::new(RefCell::new(Vec::new()));
    let sign_ins: Rc<RefCell<Vec<uuid::Uuid>>> = Rc::default();
    let subscriptions = cx.update(|cx| {
        let sink = changed.clone();
        let count = sign_ins.clone();
        vec![
            cx.subscribe(&app_state, move |_, event: &MachineProfilesChanged, _| {
                sink.borrow_mut().push(event.machine_id.clone());
            }),
            cx.subscribe(&app_state, move |_, event: &MachineSignInRequested, _| {
                count.borrow_mut().push(event.profile_id);
            }),
        ]
    });

    Rig {
        machine,
        target: MachineTarget {
            host,
            machine_id,
            machine_name: "vps-agents".to_string(),
        },
        app_state,
        keyring,
        changed,
        sign_ins,
        _subscriptions: subscriptions,
        _directory: directory,
    }
}

/// The link answers on the host's own threads, so the test must wait.
fn wait_until(cx: &mut TestAppContext, mut done: impl FnMut(&mut TestAppContext) -> bool) {
    for _ in 0..500 {
        cx.run_until_parked();
        if done(cx) {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("the window did not settle");
}

fn open_window(
    cx: &mut TestAppContext,
    build: impl FnOnce(
        &mut gpui::Window,
        &mut gpui::Context<ConnectionManagerWindow>,
    ) -> ConnectionManagerWindow
    + 'static,
) -> WindowHandle<ConnectionManagerWindow> {
    let opened = cx.update(|cx| {
        cx.open_window(gpui::WindowOptions::default(), move |window, cx| {
            cx.new(|cx| build(window, cx))
        })
    });
    cx.foreground_executor()
        .block_test(opened)
        .expect("the window opens")
}

fn read_settings(cx: &mut TestAppContext, rig: &Rig) -> Result<MachineSettings, Vec<String>> {
    cx.foreground_executor()
        .block_test(read_machine_connection(&rig.target, "remote-1"))
}

fn open_edit(cx: &mut TestAppContext, rig: &Rig) -> WindowHandle<ConnectionManagerWindow> {
    let connection = MachineConnection {
        remote_id: "remote-1".to_string(),
        settings: read_settings(cx, rig).expect("the machine answers"),
    };
    let (app_state, target) = (rig.app_state.clone(), rig.target.clone());
    open_window(cx, move |window, cx| {
        ConnectionManagerWindow::new_for_edit_on_machine(app_state, target, connection, window, cx)
    })
}

fn read<R>(
    cx: &mut TestAppContext,
    window: WindowHandle<ConnectionManagerWindow>,
    read: impl FnOnce(&ConnectionManagerWindow) -> R,
) -> R {
    window
        .update(cx, |manager, _, _| read(manager))
        .expect("the window is open")
}

fn input(
    cx: &mut TestAppContext,
    window: WindowHandle<ConnectionManagerWindow>,
    field: &str,
) -> (String, String) {
    let field = field.to_string();
    window
        .update(cx, |manager, _, cx| {
            let input = match field.as_str() {
                "name" => &manager.form.input_name,
                "password" => &manager.form.input_password,
                "ssh_password" => &manager.access.input_ssh_password,
                "ssh_host" => &manager.access.input_ssh_host,
                other => &manager.form.driver_inputs[other],
            };
            let state = input.read(cx);
            (
                state.value().to_string(),
                state.presentation().placeholder().to_string(),
            )
        })
        .expect("the window is open")
}

fn save(cx: &mut TestAppContext, window: WindowHandle<ConnectionManagerWindow>) {
    window
        .update(cx, |manager, window, cx| manager.save_profile(window, cx))
        .expect("the window is open");
}

fn start_test(cx: &mut TestAppContext, window: WindowHandle<ConnectionManagerWindow>) {
    window
        .update(cx, |manager, window, cx| {
            manager.test_connection(window, cx)
        })
        .expect("the window is open");
}

fn wait_closed(cx: &mut TestAppContext, window: WindowHandle<ConnectionManagerWindow>) {
    wait_until(cx, |cx| window.update(cx, |_, _, _| ()).is_err());
}

fn updates(machine: &ScriptedMachine) -> Vec<ProfileUpdate> {
    machine
        .requests()
        .into_iter()
        .filter_map(|op| match op {
            OperatorOp::UpdateProfile { update } => Some(*update),
            _ => None,
        })
        .collect()
}

fn sent(update: &ProfileUpdate) -> Vec<(String, String)> {
    update
        .secrets
        .iter()
        .map(|entry| (entry.field.clone(), entry.value.expose().to_string()))
        .collect()
}

fn assert_nothing_written_here(cx: &mut TestAppContext, rig: &Rig) {
    cx.update(|cx| {
        let state = rig.app_state.read(cx);
        assert!(state.profiles().is_empty(), "no local profile is written");
        assert!(state.pending_edit_reconnect_prompt.is_none());
    });
    assert!(
        rig.keyring.writes.lock().expect("writes").is_empty(),
        "nothing is written to this computer's keyring"
    );
}

#[gpui::test]
fn an_edit_reads_the_settings_and_saving_keeps_what_is_stored(cx: &mut TestAppContext) {
    let profile = postgres();
    let machine = scripted(answers(&profile, &["password"]), ALL_CAPABILITIES.to_vec());
    let rig = rig(cx, machine);
    let window = open_edit(cx, &rig);

    assert_eq!(input(cx, window, "name").0, "shop-eu");
    assert_eq!(input(cx, window, "host").0, "db.eu.example.com");
    let titled = window
        .read_with(cx, |manager, _| manager.titled("Edit".to_string()))
        .expect("the window");
    assert_eq!(titled, format!("Edit — {}", rig.target.machine_name));
    assert_eq!(
        input(cx, window, "password"),
        (
            String::new(),
            "Leave blank to keep the current value.".to_string()
        )
    );

    save(cx, window);
    wait_closed(cx, window);

    let updates = updates(&rig.machine);
    assert_eq!(updates.len(), 1);
    assert!(sent(&updates[0]).is_empty(), "no secret travels");
    assert!(updates[0].cleared.is_empty());
    assert_eq!(updates[0].profile["id"], profile.id.to_string());
    assert_eq!(
        updates[0].profile["config"]["Postgres"]["host"],
        "db.eu.example.com"
    );
    assert!(updates[0].proxy_profile.is_none());
    assert_eq!(
        rig.changed.borrow().as_slice(),
        std::slice::from_ref(&rig.target.machine_id)
    );
    assert_nothing_written_here(cx, &rig);
}

#[gpui::test]
fn a_typed_password_replaces_the_stored_one(cx: &mut TestAppContext) {
    let machine = scripted(
        answers(&postgres(), &["password"]),
        ALL_CAPABILITIES.to_vec(),
    );
    let rig = rig(cx, machine);
    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, window, cx| {
            manager
                .form
                .input_password
                .update(cx, |input, cx| input.set_value("rotated", window, cx));
        })
        .expect("type");

    save(cx, window);
    wait_closed(cx, window);

    let updates = updates(&rig.machine);
    assert_eq!(
        sent(&updates[0]),
        [("password".to_string(), "rotated".to_string())]
    );
    assert!(!updates[0].profile.to_string().contains("rotated"));
    assert_nothing_written_here(cx, &rig);
}

fn tunneled() -> ConnectionProfile {
    let mut profile = postgres();
    profile.config.assign_ssh_tunnel(
        Some(SshTunnelConfig {
            host: "bastion.eu".to_string(),
            port: 22,
            user: "ops".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        }),
        None,
    );
    profile
}

#[gpui::test]
fn an_inline_tunnel_survives_an_edit_and_turning_it_off_drops_it(cx: &mut TestAppContext) {
    let machine = scripted(
        answers(&tunneled(), &["password", "ssh_secret"]),
        ALL_CAPABILITIES.to_vec(),
    );
    let rig = rig(cx, machine);

    let window = open_edit(cx, &rig);
    assert_eq!(input(cx, window, "ssh_host").0, "bastion.eu");
    assert_eq!(
        input(cx, window, "ssh_password").1,
        "Leave blank to keep the current value."
    );
    save(cx, window);
    wait_closed(cx, window);

    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, _, _| manager.access.ssh_enabled = false)
        .expect("turn the tunnel off");
    save(cx, window);
    wait_closed(cx, window);

    let updates = updates(&rig.machine);
    let tunnel =
        |update: &ProfileUpdate| update.profile["config"]["Postgres"]["ssh_tunnel"].clone();
    assert_eq!(tunnel(&updates[0])["host"], "bastion.eu");
    assert!(updates.iter().all(|update| update.cleared.is_empty()));
    assert!(sent(&updates[0]).is_empty());
    assert!(updates[0].bastion_host_key.is_none());
    assert!(tunnel(&updates[1]).is_null());
    assert!(sent(&updates[1]).is_empty());
}

#[gpui::test]
fn a_proxy_and_an_auth_profile_only_the_machine_has_are_kept(cx: &mut TestAppContext) {
    let proxy: ProxyProfile = serde_json::from_value(serde_json::json!({
        "id": uuid::Uuid::new_v4(),
        "name": "eu-egress",
        "kind": "Http",
        "host": "proxy.eu",
        "port": 3128,
        "auth": "None",
        "enabled": true,
        "save_secret": false,
    }))
    .expect("a proxy");
    let auth = uuid::Uuid::new_v4();
    let mut profile = postgres();
    profile.auth_profile_id = Some(auth);
    profile.proxy_profile_id = Some(proxy.id);
    profile.access_kind = Some(AccessKind::Proxy {
        proxy_profile_id: proxy.id,
    });
    let answers = answers(&profile, &["password"]);
    *answers.settings.lock().expect("settings") =
        settings_of(&profile, &["password"], Some(&proxy), Some("eu-sso"));
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));
    let window = open_edit(cx, &rig);

    let (names, auth_label) = window
        .update(cx, |manager, _, cx| {
            let names: Vec<String> = manager
                .proxy_choices(cx)
                .into_iter()
                .map(|proxy| proxy.name)
                .collect();
            (names, manager.dangling_auth_label(auth))
        })
        .expect("read");
    assert_eq!(names, ["eu-egress"]);
    assert_eq!(auth_label, "eu-sso");

    save(cx, window);
    wait_closed(cx, window);

    let updates = updates(&rig.machine);
    assert_eq!(updates[0].profile["auth_profile_id"], auth.to_string());
    assert_eq!(updates[0].profile["proxy_profile_id"], proxy.id.to_string());
    assert!(updates[0].auth_profile.is_none());
    assert!(updates[0].proxy_profile.is_none());
}

#[gpui::test]
fn a_refused_save_shows_in_the_form_and_keeps_what_was_typed(cx: &mut TestAppContext) {
    let answers = answers(&postgres(), &["password"]);
    let update = answers.update.clone();
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));
    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, window, cx| {
            manager
                .form
                .input_password
                .update(cx, |input, cx| input.set_value("typed", window, cx));
        })
        .expect("type");

    for (code, expected) in [
        (
            error_code::SECRETS_LOCKED,
            "The secret store of vps-agents is locked",
        ),
        (
            error_code::UNKNOWN_PROFILE,
            "The machine has no such connection any more. Its list refreshes on its own.",
        ),
        (error_code::DRIVER_UNAVAILABLE, "strict mode refuses it"),
    ] {
        *update.lock().expect("update") = error(code, "strict mode refuses it");
        save(cx, window);
        wait_until(cx, |cx| {
            read(cx, window, |manager| !manager.profile_save_in_flight)
        });

        let errors = read(cx, window, |manager| manager.validation_errors.clone());
        assert_eq!(errors[0], expected, "{code}");
        assert_eq!(input(cx, window, "password").0, "typed");
    }
    assert!(rig.changed.borrow().is_empty());
    assert_nothing_written_here(cx, &rig);
}

#[gpui::test]
fn settings_that_cannot_be_read_give_the_reason_and_no_window(cx: &mut TestAppContext) {
    let answers = answers(&postgres(), &[]);
    *answers.settings.lock().expect("settings") = error(
        error_code::INVALID_PROFILE,
        "external drivers are not served",
    );
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));

    let lines = read_settings(cx, &rig).err();

    assert_eq!(
        lines,
        Some(vec!["external drivers are not served".to_string()])
    );
}

fn test_finished(cx: &mut TestAppContext, window: WindowHandle<ConnectionManagerWindow>) {
    wait_until(cx, |cx| {
        read(cx, window, |manager| {
            manager.test_status != TestStatus::Testing
        })
    });
}

#[gpui::test]
fn a_test_runs_on_the_machine_and_shows_as_a_local_one(cx: &mut TestAppContext) {
    let answers = answers(&postgres(), &["password"]);
    let tests = answers.tests.clone();
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));
    let window = open_edit(cx, &rig);

    start_test(cx, window);
    test_finished(cx, window);
    assert_eq!(
        read(cx, window, |manager| (
            manager.test_status,
            manager
                .test_result
                .as_ref()
                .and_then(|result| result.rtt_ms)
        )),
        (TestStatus::Success, Some(7))
    );

    *tests.lock().expect("tests") = vec![error(
        error_code::CONNECT_FAILED,
        "Connection failed: Connection failed: refused",
    )];
    start_test(cx, window);
    test_finished(cx, window);
    assert_eq!(
        read(cx, window, |manager| (
            manager.test_status,
            manager.test_error.clone()
        )),
        (
            TestStatus::Failed,
            Some("Connection failed: refused".to_string())
        )
    );
    assert!(updates(&rig.machine).is_empty(), "a test saves nothing");
    assert_nothing_written_here(cx, &rig);
}

#[gpui::test]
fn a_test_that_needs_a_login_signs_in_and_runs_again(cx: &mut TestAppContext) {
    let answers = answers(&postgres(), &[]);
    *answers.tests.lock().expect("tests") = vec![
        OperatorReply::LoginRequired {
            code: "login_required".to_string(),
            message: "sign in".to_string(),
            auth_profile: "eu-sso".to_string(),
        },
        tested(3),
    ];
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));
    let window = open_edit(cx, &rig);

    start_test(cx, window);
    test_finished(cx, window);

    assert_eq!(rig.sign_ins.borrow().len(), 1);
    assert_eq!(
        read(cx, window, |manager| manager.test_status),
        TestStatus::Success
    );
}

fn test_ids(machine: &ScriptedMachine) -> (Vec<String>, Vec<String>) {
    let mut started = Vec::new();
    let mut cancelled = Vec::new();
    for op in machine.requests() {
        match op {
            OperatorOp::TestProfile { test_id, .. } => started.push(test_id),
            OperatorOp::CancelProfileTest { test_id } => cancelled.push(test_id),
            _ => {}
        }
    }
    (started, cancelled)
}

#[gpui::test]
fn a_second_test_and_closing_the_window_cancel_the_running_one(cx: &mut TestAppContext) {
    let machine = scripted(answers(&postgres(), &[]), ALL_CAPABILITIES.to_vec());
    machine.hold(|op| matches!(op, OperatorOp::TestProfile { .. }));
    let rig = rig(cx, machine);
    let window = open_edit(cx, &rig);

    start_test(cx, window);
    wait_until(cx, |_| test_ids(&rig.machine).0.len() == 1);
    window
        .update(cx, |manager, _, _| manager.test_status = TestStatus::None)
        .expect("the form moved on");
    start_test(cx, window);
    wait_until(cx, |_| {
        let (started, cancelled) = test_ids(&rig.machine);
        started.len() == 2 && cancelled.len() == 1
    });

    window
        .update(cx, |_, window, _| window.remove_window())
        .expect("close");
    wait_until(cx, |_| test_ids(&rig.machine).1.len() == 2);

    let (started, cancelled) = test_ids(&rig.machine);
    assert_eq!(started, cancelled);
}

#[gpui::test]
fn a_new_connection_offers_the_served_drivers_and_is_created_there(cx: &mut TestAppContext) {
    let rig = rig(
        cx,
        scripted(answers(&postgres(), &[]), ALL_CAPABILITIES.to_vec()),
    );
    let builtin: Vec<String> =
        cx.update(|cx| rig.app_state.read(cx).drivers().keys().cloned().collect());
    let served: Vec<ServedDriver> = builtin
        .iter()
        .map(String::as_str)
        .chain(["rpc:custom", "unknown"])
        .map(|id| {
            let metadata = cx.update(|cx| {
                rig.app_state.read(cx).drivers()["postgres"]
                    .metadata()
                    .clone()
            });
            ServedDriver {
                id: id.to_string(),
                metadata,
            }
        })
        .collect();
    let drivers = cx.update(|cx| machine_drivers(rig.app_state.read(cx), &served));
    // Every driver a server can be built with, but those of a local file.
    for id in ["postgres", "mssql", "cloudwatch", "dynamodb"] {
        assert!(drivers.iter().any(|driver| driver == id), "{id}");
    }
    assert!(
        !drivers
            .iter()
            .any(|driver| ["sqlite", "rpc:custom", "unknown"].contains(&driver.as_str()))
    );
    let expected = drivers.len();

    let (app_state, target) = (rig.app_state.clone(), rig.target.clone());
    let window = open_window(cx, move |window, cx| {
        ConnectionManagerWindow::new_on_machine(app_state, target, &drivers, window, cx)
    });
    window
        .update(cx, |manager, window, cx| {
            let offered: Vec<&str> = manager
                .available_drivers
                .iter()
                .map(|driver| driver.id.as_str())
                .collect();
            assert_eq!(offered.len(), expected);

            manager.open_import(window, cx);
            assert!(manager.view == View::DriverSelect, "nothing is imported");

            manager.select_driver("postgres", window, cx);
            let values = [("host", "db.new"), ("database", "shop"), ("user", "app")];
            for (field, value) in values {
                manager.form.driver_inputs[field]
                    .update(cx, |input, cx| input.set_value(value, window, cx));
            }
            manager
                .form
                .input_name
                .update(cx, |input, cx| input.set_value("shop-new", window, cx));
            manager
                .form
                .input_password
                .update(cx, |input, cx| input.set_value("first", window, cx));
            manager.test_connection(window, cx);
        })
        .expect("fill the form");
    test_finished(cx, window);
    assert!(
        rig.machine
            .requests()
            .iter()
            .any(|op| matches!(op, OperatorOp::TestProfile { stored: false, .. })),
        "a new connection is tested as one"
    );
    save(cx, window);
    wait_closed(cx, window);

    let copies: Vec<_> = rig
        .machine
        .requests()
        .into_iter()
        .filter_map(|op| match op {
            OperatorOp::CopyProfile {
                profile, secrets, ..
            } => Some((profile, secrets)),
            _ => None,
        })
        .collect();
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].0["name"], "shop-new");
    assert_eq!(copies[0].1[0].field, "password");
    assert_eq!(copies[0].1[0].value.expose(), "first");
    assert_eq!(
        rig.changed.borrow().as_slice(),
        std::slice::from_ref(&rig.target.machine_id)
    );
    assert_nothing_written_here(cx, &rig);
}

#[gpui::test]
fn the_cursor_steps_over_what_a_machine_leaves_out(cx: &mut TestAppContext) {
    let machine = scripted(
        answers(&tunneled(), &["password"]),
        ALL_CAPABILITIES.to_vec(),
    );
    let rig = rig(cx, machine);
    let window = open_edit(cx, &rig);

    window
        .update(cx, |manager, _, cx| {
            let mut visited = Vec::new();
            for tab in [ActiveTab::Main, ActiveTab::Access, ActiveTab::Settings] {
                manager.active_tab = tab;
                manager.form_focus = FormFocus::Name;
                for _ in 0..40 {
                    manager.focus_down(cx);
                    visited.push(manager.form_focus);
                }
            }
            for focus in visited {
                assert!(!manager.is_left_out(focus));
                assert!(focus == manager.redirect_left_out(focus, cx));
            }
            assert!(manager.tab_is_left_out(ActiveTab::Mcp));
            assert!(manager.tab_is_left_out(ActiveTab::Diagnostics));
        })
        .expect("walk the rings");
}

#[gpui::test]
fn a_server_that_cannot_test_offers_no_test(cx: &mut TestAppContext) {
    let capabilities = ALL_CAPABILITIES
        .iter()
        .copied()
        .filter(|capability| *capability != OperatorCapability::ConnectionForm)
        .collect();
    let rig = rig(cx, scripted(answers(&postgres(), &[]), capabilities));
    let window = open_edit(cx, &rig);

    assert!(!read(cx, window, |manager| manager.offers_test()));
}

#[gpui::test]
fn the_window_of_a_local_connection_leaves_nothing_out(cx: &mut TestAppContext) {
    let rig = rig(
        cx,
        scripted(answers(&postgres(), &[]), ALL_CAPABILITIES.to_vec()),
    );
    let (app_state, profile) = (rig.app_state.clone(), postgres());
    let window = open_window(cx, move |window, cx| {
        ConnectionManagerWindow::new_for_edit(app_state, &profile, window, cx)
    });

    window
        .update(cx, |manager, _, cx| {
            assert!(!manager.on_machine() && manager.offers_test());
            assert!(manager.shows_value_source(&manager.form.host_value_source_selector, cx));
            assert!(!manager.is_left_out(FormFocus::Diagnose));
            assert!(!manager.is_left_out(FormFocus::TestSsh));
            assert!(!manager.tab_is_left_out(ActiveTab::Mcp));
            assert!(!manager.tab_is_left_out(ActiveTab::Diagnostics));
            assert_eq!(manager.stored_placeholder("password"), None);
        })
        .expect("read");
}

#[gpui::test]
fn saving_on_a_machine_warns_as_a_local_save_does(cx: &mut TestAppContext) {
    let rig = rig(
        cx,
        scripted(answers(&postgres(), &[]), ALL_CAPABILITIES.to_vec()),
    );
    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, _, _| {
            manager.settings_tab.conn_override_refresh_interval = true;
        })
        .expect("override without a number");
    window
        .update(cx, |manager, window, cx| {
            manager
                .settings_tab
                .conn_refresh_interval_input
                .update(cx, |input, cx| input.set_value("soon", window, cx));
        })
        .expect("type");

    save(cx, window);

    let toasts = cx.update(|cx| cx.global::<ToastGlobal>().host.read(cx).toast_count());
    assert_eq!(toasts, 1);
    wait_closed(cx, window);
}
