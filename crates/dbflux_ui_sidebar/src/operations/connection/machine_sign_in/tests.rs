use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use dbflux_app::machine_links::{MachinesHost, SignInAudit, SignInProgress, SignInRun};
use dbflux_core::PipelineState;
use dbflux_driver_remote::AuditUnavailable;
use dbflux_ipc::daemon_socket::{
    ALL_CAPABILITIES, OperatorCapability, OperatorEvent, OperatorOp, OperatorReply, ProfileSummary,
    SecretValue, SsoLoginOutcome, error_code,
};
use dbflux_ipc::driver_protocol::{DriverHelloResponse, DriverRequestBody, DriverResponseBody};
use dbflux_machine_link::scripted::{ScriptedConnector, ScriptedMachine, unscripted};
use dbflux_machine_link::{Connector, LinkEvent, MachineRecord, Transport};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::app_state_entity::AppStateEntity;
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
use tokio::io::{AsyncBufReadExt as _, AsyncRead, AsyncWriteExt as _, BufReader, DuplexStream};
use uuid::Uuid;

use crate::Sidebar;
use crate::machines::test_support::{enrolled_machine, test_host_with_connector, wait_until};

const URL: &str = "https://device.sso.us-east-1.amazonaws.com/?user_code=ABCD-EFGH";
const LOGIN_REQUIRED_TEXT: &str = "Login required for auth profile 'dev'";

fn metadata() -> dbflux_core::DriverMetadata {
    dbflux_core::DriverMetadataBuilder::new(
        "postgres",
        "PostgreSQL",
        dbflux_core::DatabaseCategory::Relational,
        dbflux_core::QueryLanguage::Sql,
    )
    .build()
}

fn tunnelled(body: DriverResponseBody) -> OperatorReply {
    OperatorReply::DriverResponse {
        body: Box::new(body),
        classification: "Metadata".to_string(),
        environment: "allow".to_string(),
        page: None,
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

fn started(url: &str) -> OperatorReply {
    started_login(url, "login-1", 600)
}

fn started_login(url: &str, login_id: &str, expires_in_seconds: u64) -> OperatorReply {
    OperatorReply::SsoLoginStarted {
        login_id: login_id.to_string(),
        verification_url: SecretValue::new(url),
        user_code: SecretValue::new("ABCD-EFGH"),
        expires_in_seconds,
    }
}

fn answer_driver(body: &DriverRequestBody, signed_in: bool, auth_profile: &str) -> OperatorReply {
    match body {
        DriverRequestBody::Hello(_) => tunnelled(DriverResponseBody::Hello(DriverHelloResponse {
            server_name: "dbflux-server".to_string(),
            server_version: "9.9.9".to_string(),
            selected_version: dbflux_ipc::DRIVER_RPC_VERSION,
            capabilities: Vec::new(),
            driver_kind: dbflux_core::DbKind::Postgres,
            driver_metadata: metadata(),
            form_definition: dbflux_core::DriverFormDef { tabs: Vec::new() },
            settings_schema: None,
        })),
        DriverRequestBody::OpenSession { .. } if !signed_in => OperatorReply::LoginRequired {
            code: error_code::LOGIN_REQUIRED.to_string(),
            message: "sign in".to_string(),
            auth_profile: auth_profile.to_string(),
        },
        DriverRequestBody::OpenSession { .. } => tunnelled(DriverResponseBody::SessionOpened {
            session_id: Uuid::from_u128(7),
            kind: dbflux_core::DbKind::Postgres,
            metadata: metadata(),
            schema_loading_strategy: dbflux_core::SchemaLoadingStrategy::SingleDatabase,
            schema_features: dbflux_core::SchemaFeatures::empty(),
            code_gen_capabilities: dbflux_core::CodeGenCapabilities::empty(),
        }),
        _ => tunnelled(DriverResponseBody::Pong),
    }
}

fn responder(
    signed_in: Arc<AtomicBool>,
    start: OperatorReply,
) -> impl Fn(&OperatorOp) -> OperatorReply + Send + Sync + 'static {
    move |op| match op {
        OperatorOp::OpenSession { profile_id } => OperatorReply::SessionOpened {
            session_id: profile_id.clone(),
        },
        OperatorOp::CloseSession { session_id } => OperatorReply::SessionClosed {
            session_id: session_id.clone(),
        },
        OperatorOp::DriverRequest {
            session_id, body, ..
        } => {
            // `dev-` profiles have an auth profile of their own.
            let auth_profile = if session_id.starts_with("dev-") {
                session_id
            } else {
                "dev"
            };
            answer_driver(body, signed_in.load(Ordering::SeqCst), auth_profile)
        }
        OperatorOp::StartSsoLogin { .. } => start.clone(),
        OperatorOp::CancelSsoLogin { auth_profile } => OperatorReply::SsoLoginCancelled {
            auth_profile: auth_profile.clone(),
        },
        other => unscripted(other),
    }
}

const NOTICE: &str = "the audit row was not written";

/// The scripted machine sends no audit notice with a reply, so this adds the
/// daemon's to every finished sign-in and refused start that passes through.
struct NoticingConnector {
    inner: Arc<ScriptedConnector>,
    unaudited: Arc<AtomicBool>,
}

impl Connector for NoticingConnector {
    fn open<'a, 'b, 'c, 'out>(
        &'a self,
        machine: &'b MachineRecord,
        pin_file: &'c Path,
    ) -> Pin<Box<dyn Future<Output = Result<Transport, String>> + Send + 'out>>
    where
        'a: 'out,
        'b: 'out,
        'c: 'out,
        Self: 'out,
    {
        Box::pin(async move {
            let inner = self.inner.open(machine, pin_file).await?;
            let (noticed, feed) = tokio::io::duplex(1024 * 1024);
            tokio::spawn(add_notices(inner.reader, feed, self.unaudited.clone()));
            Ok(Transport {
                reader: Box::new(noticed),
                writer: inner.writer,
                process: inner.process,
            })
        })
    }
}

async fn add_notices(
    reader: Box<dyn AsyncRead + Send + Unpin>,
    mut feed: DuplexStream,
    unaudited: Arc<AtomicBool>,
) {
    let mut lines = BufReader::new(reader).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let mut frame: serde_json::Value = serde_json::from_str(&line).expect("a frame");
        let ends_a_start =
            frame["type"] == "sso_login_signed_in" || frame["code"] == error_code::SSO_LOGIN_FAILED;
        if ends_a_start && unaudited.load(Ordering::SeqCst) {
            frame["audit_unavailable"] = NOTICE.into();
        }
        if feed
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .is_err()
        {
            return;
        }
    }
}

struct Started {
    profile_id: Uuid,
    profile_name: String,
    watcher: dbflux_core::StateWatcher,
}

struct Fixture {
    host: Arc<MachinesHost>,
    machine_id: String,
    machine: ScriptedMachine,
    signed_in: Arc<AtomicBool>,
    state: Entity<AppStateEntity>,
    sidebar: Entity<Sidebar>,
    profiles: Vec<Uuid>,
    started: Arc<Mutex<Vec<Started>>>,
    audit_notices: Box<dyn FnMut() -> Vec<AuditUnavailable>>,
    /// While set, sign-in replies arrive with the daemon's audit notice.
    unaudited_replies: Arc<AtomicBool>,
    _directory: tempfile::TempDir,
}

fn summary(id: &str, name: &str) -> ProfileSummary {
    ProfileSummary {
        id: id.to_string(),
        name: name.to_string(),
        driver: "postgres".to_string(),
        environment: None,
        read_only: false,
        secret_source: "store".to_string(),
        driver_metadata: Some(metadata()),
    }
}

fn fixture(cx: &mut TestAppContext) -> (Fixture, &mut VisualTestContext) {
    fixture_with(ALL_CAPABILITIES.to_vec(), cx)
}

fn fixture_with(
    capabilities: Vec<OperatorCapability>,
    cx: &mut TestAppContext,
) -> (Fixture, &mut VisualTestContext) {
    cx.update(|cx| {
        gpui_component::init(cx);
        let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
        cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
    });
    let signed_in = Arc::new(AtomicBool::new(false));
    let machine = ScriptedMachine::with_capabilities(
        capabilities,
        responder(signed_in.clone(), started(URL)),
    );
    let unaudited_replies = Arc::new(AtomicBool::new(false));
    let (host, directory, _keyring) = test_host_with_connector(Arc::new(NoticingConnector {
        inner: machine.connector(),
        unaudited: unaudited_replies.clone(),
    }));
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
    host.connect(record.id()).expect("the link starts");
    wait_until(window, |_| {
        host.link_state(record.id())
            .is_some_and(|link| link.is_connected())
    });
    let profiles = state.update(window, |state, _| {
        state.replace_remote_profiles(
            record.id(),
            "vps-agents",
            vec![
                summary("remote-1", "shop-eu"),
                summary("remote-2", "shop-us"),
                summary("dev-admin", "shop-admin"),
            ],
        );
        state
            .remote_profiles()
            .for_machine(record.id())
            .iter()
            .map(|entry| entry.local_id)
            .collect::<Vec<_>>()
    });
    let started = Arc::new(Mutex::new(Vec::new()));
    window.update(|_, cx| {
        let started = started.clone();
        cx.subscribe(&sidebar, move |_, event: &crate::SidebarEvent, _| {
            if let crate::SidebarEvent::PipelineStarted {
                profile_id,
                profile_name,
                watcher,
            } = event
            {
                started.lock().expect("started").push(Started {
                    profile_id: *profile_id,
                    profile_name: profile_name.clone(),
                    watcher: watcher.clone(),
                });
            }
        })
        .detach();
    });

    let mut receiver = state.read_with(window, |state, _| {
        state.remote_audit_notices().take().expect("the notices")
    });
    let audit_notices: Box<dyn FnMut() -> Vec<AuditUnavailable>> =
        Box::new(move || std::iter::from_fn(|| receiver.try_recv().ok()).collect());

    (
        Fixture {
            machine_id: record.id().to_string(),
            host,
            audit_notices,
            unaudited_replies,
            machine,
            signed_in,
            state,
            sidebar,
            profiles,
            started,
            _directory: directory,
        },
        window,
    )
}

impl Fixture {
    fn connect(&self, index: usize, window: &mut VisualTestContext) {
        let profile_id = self.profiles[index];
        self.sidebar.update(window, |sidebar, cx| {
            sidebar.connect_to_profile(profile_id, cx)
        });
    }

    /// What the dialog of the `index`th announced sign-in was last told.
    fn shown(&self, index: usize) -> Option<PipelineState> {
        let started = self.started.lock().expect("started");
        started
            .get(index)
            .map(|started| started.watcher.borrow().clone())
    }

    fn shown_text(&self, index: usize) -> Option<String> {
        self.shown(index).map(|state| state.to_string())
    }

    fn shows_url(&self, index: usize) -> bool {
        matches!(
            self.shown(index),
            Some(PipelineState::WaitingForLogin { verification_url: Some(url), .. }) if url == URL
        )
    }

    /// A login joined directly, so the test runs it one step at a time.
    fn join(
        &self,
        window: &mut VisualTestContext,
    ) -> (dbflux_app::machine_links::SignInWait, SignInRun) {
        let audit = SignInAudit {
            machine_name: "vps-agents".to_string(),
            notices: self
                .state
                .read_with(window, |state, _| state.remote_audit_notices().clone()),
        };
        let (wait, run) = self
            .host
            .join_sign_in(&self.machine_id, "dev", Uuid::new_v4(), audit);
        (wait, run.expect("no login is running"))
    }

    /// Returns once a request sent now was answered, so one queued earlier
    /// has reached the machine.
    fn round_trip(&self, window: &mut VisualTestContext) {
        let reply = self
            .host
            .request(&self.machine_id, OperatorOp::ListProfiles);
        wait_until(window, |_| reply.is_finished());
    }

    fn connected(&self, index: usize, window: &mut VisualTestContext) -> bool {
        let profile_id = self.profiles[index];
        self.state.read_with(window, |state, _| {
            state.connections().contains_key(&profile_id)
        })
    }

    fn settled(&self, index: usize, window: &mut VisualTestContext) -> bool {
        let profile_id = self.profiles[index];
        self.state.read_with(window, |state, _| {
            !state.is_task_target_claimed(&dbflux_core::TaskTarget::connection(profile_id))
        })
    }

    fn failure(&self, index: usize, window: &mut VisualTestContext) -> Option<String> {
        let profile_id = self.profiles[index];
        self.state.read_with(window, |state, _| {
            state.connect_failure(profile_id).map(str::to_string)
        })
    }

    fn count(&self, matches: fn(&OperatorOp) -> bool) -> usize {
        self.machine
            .requests()
            .iter()
            .filter(|op| matches(op))
            .count()
    }

    fn starts(&self) -> usize {
        self.count(
            |op| matches!(op, OperatorOp::StartSsoLogin { auth_profile } if auth_profile == "dev"),
        )
    }

    fn cancels(&self) -> usize {
        self.count(
            |op| matches!(op, OperatorOp::CancelSsoLogin { auth_profile } if auth_profile == "dev"),
        )
    }

    fn opens(&self) -> usize {
        self.count(|op| matches!(op, OperatorOp::OpenSession { .. }))
    }

    fn finish_login(&self, outcome: SsoLoginOutcome) {
        self.machine.push(OperatorEvent::SsoLoginFinished {
            login_id: "login-1".to_string(),
            outcome,
            audit_unavailable: None,
        });
    }

    fn finish_login_of(&self, login_id: &str) {
        self.machine.push(OperatorEvent::SsoLoginFinished {
            login_id: login_id.to_string(),
            outcome: SsoLoginOutcome::SignedIn,
            audit_unavailable: None,
        });
    }

    fn finish_login_unaudited(&self, outcome: SsoLoginOutcome) {
        self.machine.push(OperatorEvent::SsoLoginFinished {
            login_id: "login-1".to_string(),
            outcome,
            audit_unavailable: Some(NOTICE.to_string()),
        });
    }

    /// The audit notices reported since the last call, as machine and words.
    fn notices(&mut self) -> Vec<(String, String)> {
        (self.audit_notices)()
            .into_iter()
            .map(|notice| (notice.machine, notice.detail))
            .collect()
    }

    /// What closing the sign-in dialog of the `index`th profile does.
    fn dismiss(&self, index: usize, window: &mut VisualTestContext) {
        let profile_id = self.profiles[index];
        self.state.update(window, |state, _| {
            state.dismiss_machine_sign_in(profile_id);
            state.cancel_running_connect_tasks_for_profile(profile_id);
        });
    }
}

#[gpui::test]
fn a_machine_that_needs_a_login_is_signed_in_and_the_connect_retried_once(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);

    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));
    assert!(!fixture.connected(0, window));
    assert!(
        !fixture.settled(0, window),
        "the connect waits for the login"
    );
    {
        let started = fixture.started.lock().expect("started");
        assert_eq!(started[0].profile_id, fixture.profiles[0]);
        assert_eq!(started[0].profile_name, "shop-eu");
    }

    fixture.signed_in.store(true, Ordering::SeqCst);
    fixture.finish_login(SsoLoginOutcome::SignedIn);

    wait_until(window, |window| fixture.connected(0, window));
    assert_eq!(fixture.shown_text(0).as_deref(), Some("Connected"));
    assert_eq!((fixture.starts(), fixture.opens()), (1, 2));
}

#[gpui::test]
fn a_retry_that_needs_a_login_again_shows_the_error_and_stops(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);

    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));
    fixture.finish_login(SsoLoginOutcome::SignedIn);

    wait_until(window, |window| fixture.settled(0, window));
    let failure = fixture.failure(0, window).expect("a failure");
    assert!(failure.contains(LOGIN_REQUIRED_TEXT), "{failure}");
    assert!(matches!(
        fixture.shown(0),
        Some(PipelineState::Failed { error, .. }) if error.contains(LOGIN_REQUIRED_TEXT)
    ));
    assert_eq!((fixture.starts(), fixture.opens()), (1, 2));
}

#[gpui::test]
fn closing_the_dialog_before_the_address_arrives_cancels_the_login(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture
        .machine
        .hold(|op| matches!(op, OperatorOp::StartSsoLogin { .. }));

    fixture.connect(0, window);
    wait_until(window, |_| fixture.starts() == 1);
    assert!(matches!(
        fixture.shown(0),
        Some(PipelineState::WaitingForLogin {
            verification_url: None,
            ..
        })
    ));
    fixture.dismiss(0, window);

    wait_until(window, |_| fixture.cancels() == 1);
    fixture
        .machine
        .release(error(error_code::SSO_LOGIN_FAILED, "cancelled"));
    wait_until(window, |window| fixture.settled(0, window));
    assert!(!fixture.connected(0, window));
    assert_eq!(fixture.shown_text(0).as_deref(), Some("Cancelled"));
    assert_eq!(fixture.failure(0, window), None);
    assert_eq!(fixture.opens(), 1);
}

#[gpui::test]
fn closing_the_dialog_after_the_address_cancels_the_login(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);

    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));
    fixture.dismiss(0, window);

    wait_until(window, |window| {
        fixture.settled(0, window) && fixture.cancels() == 1
    });
    assert!(!fixture.connected(0, window));
    assert_eq!(fixture.shown_text(0).as_deref(), Some("Cancelled"));
    assert_eq!(fixture.failure(0, window), None);
}

#[gpui::test]
fn every_way_a_login_fails_shows_its_reason(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    let outcomes = [
        (
            SsoLoginOutcome::Denied,
            "The sign-in was refused in the browser.",
        ),
        (
            SsoLoginOutcome::Expired,
            "The sign-in code expired before it was approved.",
        ),
        (
            SsoLoginOutcome::Failed {
                reason: "the server may not reach AWS".to_string(),
            },
            "the server may not reach AWS",
        ),
        (
            SsoLoginOutcome::Cancelled,
            "vps-agents ended the sign-in before it finished.",
        ),
    ];

    for (attempt, (outcome, reason)) in outcomes.into_iter().enumerate() {
        fixture.connect(0, window);
        wait_until(window, |_| fixture.shows_url(attempt));
        fixture.finish_login(outcome);
        wait_until(window, |window| fixture.settled(0, window));

        assert_eq!(fixture.failure(0, window).as_deref(), Some(reason));
        assert_eq!(
            fixture.shown_text(attempt),
            Some(format!("Failed at authentication: {reason}"))
        );
    }

    for (attempt, (reply, reason)) in [
        (
            error(error_code::AWS_CLI_MISSING, "no aws"),
            "The AWS CLI is not installed on vps-agents.",
        ),
        (
            error(error_code::SSO_LOGIN_FAILED, "the daemon's reason"),
            "the daemon's reason",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        fixture
            .machine
            .answer_with(responder(fixture.signed_in.clone(), reply));
        fixture.connect(0, window);
        wait_until(window, |window| {
            fixture.shown(4 + attempt).is_some() && fixture.settled(0, window)
        });

        assert_eq!(fixture.failure(0, window).as_deref(), Some(reason));
    }
    assert_eq!(fixture.cancels(), 0);
}

#[gpui::test]
fn an_address_that_is_not_aws_is_never_shown_and_ends_the_login(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.machine.answer_with(responder(
        fixture.signed_in.clone(),
        started("https://evil.example.com/?user_code=ABCD"),
    ));

    fixture
        .machine
        .hold(|op| matches!(op, OperatorOp::CancelSsoLogin { .. }));

    fixture.connect(0, window);
    wait_until(window, |_| fixture.cancels() == 1);
    // The login ends only once the cancel is answered, so whatever was
    // published before the cancel is still the last thing shown.
    window.run_until_parked();
    assert!(matches!(
        fixture.shown(0),
        Some(PipelineState::WaitingForLogin {
            verification_url: None,
            ..
        })
    ));
    assert_eq!((fixture.starts(), fixture.opens()), (1, 1));

    fixture.machine.release(OperatorReply::SsoLoginCancelled {
        auth_profile: "dev".to_string(),
    });
    wait_until(window, |window| fixture.settled(0, window));

    let reason = "vps-agents sent a sign-in address that is not an AWS one.";
    assert_eq!(fixture.failure(0, window).as_deref(), Some(reason));
    assert_eq!(
        fixture.shown_text(0),
        Some(format!("Failed at authentication: {reason}"))
    );
}

#[gpui::test]
fn a_server_without_sign_in_keeps_showing_its_error(cx: &mut TestAppContext) {
    let capabilities = ALL_CAPABILITIES
        .iter()
        .copied()
        .filter(|capability| *capability != OperatorCapability::SsoLogin)
        .collect();
    let (fixture, window) = fixture_with(capabilities, cx);

    fixture.connect(0, window);
    wait_until(window, |window| fixture.settled(0, window));

    let failure = fixture.failure(0, window).expect("a failure");
    assert!(failure.contains(LOGIN_REQUIRED_TEXT), "{failure}");
    assert!(fixture.started.lock().expect("started").is_empty());
    assert_eq!((fixture.starts(), fixture.opens()), (0, 1));
}

#[gpui::test]
fn two_connects_that_need_the_same_login_share_it(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);

    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));
    fixture.connect(1, window);
    wait_until(window, |_| fixture.shows_url(1));
    assert_eq!(fixture.starts(), 1);

    fixture.signed_in.store(true, Ordering::SeqCst);
    fixture.finish_login(SsoLoginOutcome::SignedIn);

    wait_until(window, |window| {
        fixture.connected(0, window) && fixture.connected(1, window)
    });
}

#[gpui::test]
fn cancelling_one_connect_from_the_tasks_panel_keeps_the_login_for_the_other(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = fixture(cx);
    fixture.connect(0, window);
    fixture.connect(1, window);
    wait_until(window, |_| fixture.shows_url(0) && fixture.shows_url(1));

    fixture.state.update(window, |state, _| {
        state.cancel_running_connect_tasks_for_profile(fixture.profiles[0])
    });
    wait_until(window, |window| fixture.settled(0, window));
    assert_eq!(fixture.cancels(), 0);

    fixture.signed_in.store(true, Ordering::SeqCst);
    fixture.finish_login(SsoLoginOutcome::SignedIn);
    wait_until(window, |window| fixture.connected(1, window));
    assert!(!fixture.connected(0, window));
}

#[gpui::test]
fn closing_the_shared_dialog_cancels_every_connect_waiting_on_it(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.connect(0, window);
    fixture.connect(1, window);
    wait_until(window, |_| fixture.shows_url(0) && fixture.shows_url(1));

    fixture.dismiss(1, window);

    wait_until(window, |window| {
        fixture.settled(0, window) && fixture.settled(1, window) && fixture.cancels() == 1
    });
    assert!(!fixture.connected(0, window) && !fixture.connected(1, window));
}

#[gpui::test]
fn a_link_lost_while_waiting_says_so(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));

    fixture.machine.drop_connections();

    wait_until(window, |window| fixture.settled(0, window));
    assert_eq!(
        fixture.failure(0, window).as_deref(),
        Some("The link to vps-agents was lost while signing in.")
    );
}

#[gpui::test]
fn cancelling_the_only_connect_from_the_tasks_panel_cancels_the_login(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));

    fixture.state.update(window, |state, _| {
        state.cancel_running_connect_tasks_for_profile(fixture.profiles[0])
    });

    wait_until(window, |window| {
        fixture.settled(0, window) && fixture.cancels() == 1
    });
    assert_eq!(fixture.shown_text(0).as_deref(), Some("Cancelled"));
}

/// Two auth profiles of one SSO session get one login from the machine, and
/// cancelling either name there would end it for both.
#[gpui::test]
fn cancelling_one_of_two_auth_profiles_of_a_login_keeps_it_for_the_other(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));
    fixture.connect(2, window);
    wait_until(window, |_| fixture.shows_url(1));

    fixture.state.update(window, |state, _| {
        state.cancel_running_connect_tasks_for_profile(fixture.profiles[0])
    });
    wait_until(window, |window| fixture.settled(0, window));

    fixture.signed_in.store(true, Ordering::SeqCst);
    fixture.finish_login(SsoLoginOutcome::SignedIn);
    wait_until(window, |window| fixture.connected(2, window));
    let cancels = fixture.count(|op| matches!(op, OperatorOp::CancelSsoLogin { .. }));
    assert_eq!(cancels, 0);
}

#[gpui::test]
fn closing_the_dialog_ends_every_auth_profile_waiting_on_the_login(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));
    fixture.connect(2, window);
    wait_until(window, |_| fixture.shows_url(1));

    fixture.dismiss(2, window);

    wait_until(window, |window| {
        fixture.settled(0, window) && fixture.settled(2, window)
    });
    assert_eq!(fixture.failure(0, window), None);
    assert_eq!(fixture.failure(2, window), None);
}

fn unaudited() -> Vec<(String, String)> {
    vec![("vps-agents".to_string(), NOTICE.to_string())]
}

#[gpui::test]
fn an_unaudited_result_is_reported_once_and_the_connects_still_open(cx: &mut TestAppContext) {
    let (mut fixture, window) = fixture(cx);
    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));
    fixture.connect(1, window);
    wait_until(window, |_| fixture.shows_url(1));

    fixture.signed_in.store(true, Ordering::SeqCst);
    fixture.finish_login_unaudited(SsoLoginOutcome::SignedIn);

    wait_until(window, |window| {
        fixture.connected(0, window) && fixture.connected(1, window)
    });
    assert_eq!(fixture.notices(), unaudited());
}

#[gpui::test]
fn two_auth_profiles_of_an_unaudited_login_report_it_once(cx: &mut TestAppContext) {
    let (mut fixture, window) = fixture(cx);
    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));
    fixture.connect(2, window);
    wait_until(window, |_| fixture.shows_url(1));

    fixture.signed_in.store(true, Ordering::SeqCst);
    fixture.finish_login_unaudited(SsoLoginOutcome::SignedIn);

    wait_until(window, |window| {
        fixture.connected(0, window) && fixture.connected(2, window)
    });
    assert_eq!(fixture.notices(), unaudited());
}

#[gpui::test]
fn an_unaudited_failed_login_is_reported_and_still_fails(cx: &mut TestAppContext) {
    let (mut fixture, window) = fixture(cx);
    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));

    fixture.finish_login_unaudited(SsoLoginOutcome::Denied);

    wait_until(window, |window| fixture.settled(0, window));
    assert_eq!(
        fixture.failure(0, window).as_deref(),
        Some("The sign-in was refused in the browser.")
    );
    assert_eq!(fixture.notices(), unaudited());
}

#[gpui::test]
fn an_unaudited_signed_in_reply_is_reported_and_the_connect_opens(cx: &mut TestAppContext) {
    let (mut fixture, window) = fixture(cx);
    let signed_in = fixture.signed_in.clone();
    let respond = responder(signed_in.clone(), OperatorReply::SsoLoginSignedIn);
    fixture.machine.answer_with(move |op| {
        if matches!(op, OperatorOp::StartSsoLogin { .. }) {
            signed_in.store(true, Ordering::SeqCst);
        }
        respond(op)
    });

    fixture.connect(0, window);
    wait_until(window, |window| fixture.connected(0, window));
    assert_eq!(fixture.notices(), []);

    fixture.signed_in.store(false, Ordering::SeqCst);
    fixture.unaudited_replies.store(true, Ordering::SeqCst);
    fixture.connect(1, window);
    wait_until(window, |window| fixture.connected(1, window));
    assert_eq!(fixture.notices(), unaudited());
}

#[gpui::test]
fn an_unaudited_refused_start_is_reported_and_still_fails(cx: &mut TestAppContext) {
    let (mut fixture, window) = fixture(cx);
    fixture.machine.answer_with(responder(
        fixture.signed_in.clone(),
        error(error_code::SSO_LOGIN_FAILED, "the daemon's reason"),
    ));
    fixture.unaudited_replies.store(true, Ordering::SeqCst);

    fixture.connect(0, window);
    wait_until(window, |window| {
        fixture.shown(0).is_some() && fixture.settled(0, window)
    });

    assert_eq!(
        fixture.failure(0, window).as_deref(),
        Some("the daemon's reason")
    );
    assert_eq!(fixture.notices(), unaudited());
}

#[gpui::test]
fn a_cancelled_login_reports_the_notice_of_its_late_refusal(cx: &mut TestAppContext) {
    let (mut fixture, window) = fixture(cx);
    fixture
        .machine
        .hold(|op| matches!(op, OperatorOp::StartSsoLogin { .. }));
    fixture.unaudited_replies.store(true, Ordering::SeqCst);

    fixture.connect(0, window);
    wait_until(window, |_| fixture.starts() == 1);
    fixture.dismiss(0, window);
    wait_until(window, |_| fixture.cancels() == 1);
    fixture
        .machine
        .release(error(error_code::SSO_LOGIN_FAILED, "cancelled"));

    let mut notices = Vec::new();
    wait_until(window, |_| {
        notices.extend(fixture.notices());
        !notices.is_empty()
    });
    assert_eq!(notices, unaudited());
    wait_until(window, |window| fixture.settled(0, window));
    assert_eq!(fixture.shown_text(0).as_deref(), Some("Cancelled"));
    assert_eq!(fixture.failure(0, window), None);
}

fn any_cancels(fixture: &Fixture) -> usize {
    fixture.count(|op| matches!(op, OperatorOp::CancelSsoLogin { .. }))
}

fn any_starts(fixture: &Fixture) -> usize {
    fixture.count(|op| matches!(op, OperatorOp::StartSsoLogin { .. }))
}

fn cancel_from_tasks(fixture: &Fixture, index: usize, window: &mut VisualTestContext) {
    fixture.state.update(window, |state, _| {
        state.cancel_running_connect_tasks_for_profile(fixture.profiles[index])
    });
    wait_until(window, |window| fixture.settled(index, window));
}

#[gpui::test]
fn cancelling_before_the_address_keeps_the_login_of_another_auth_profile(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture
        .machine
        .hold(|op| matches!(op, OperatorOp::StartSsoLogin { .. }));
    fixture.connect(0, window);
    wait_until(window, |_| any_starts(&fixture) == 1);
    fixture.connect(2, window);
    wait_until(window, |_| any_starts(&fixture) == 2);

    cancel_from_tasks(&fixture, 0, window);
    assert_eq!(fixture.shown_text(0).as_deref(), Some("Cancelled"));
    assert_eq!(any_cancels(&fixture), 0);

    fixture.machine.release(started(URL));
    wait_until(window, |_| fixture.shows_url(1));
    fixture.signed_in.store(true, Ordering::SeqCst);
    fixture.finish_login(SsoLoginOutcome::SignedIn);

    wait_until(window, |window| fixture.connected(2, window));
    assert!(!fixture.connected(0, window));
    assert_eq!(any_cancels(&fixture), 0);
}

#[gpui::test]
fn a_cancelled_login_nobody_else_waits_for_is_cancelled_once_it_is_known(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.machine.answer_with(responder(
        fixture.signed_in.clone(),
        started_login(URL, "login-2", 600),
    ));
    fixture.connect(2, window);
    wait_until(window, |_| fixture.shows_url(0));
    fixture
        .machine
        .hold(|op| matches!(op, OperatorOp::StartSsoLogin { .. }));
    fixture.connect(0, window);
    wait_until(window, |_| any_starts(&fixture) == 2);

    cancel_from_tasks(&fixture, 0, window);
    assert_eq!(any_cancels(&fixture), 0);
    fixture.machine.release(started(URL));

    wait_until(window, |_| fixture.cancels() == 1);
    assert_eq!(any_cancels(&fixture), 1);
    assert!(!fixture.settled(2, window));
}

#[gpui::test]
fn cancelling_after_the_address_waits_for_a_start_not_yet_answered(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));
    fixture
        .machine
        .hold(|op| matches!(op, OperatorOp::StartSsoLogin { .. }));
    fixture.connect(2, window);
    wait_until(window, |_| any_starts(&fixture) == 2);

    cancel_from_tasks(&fixture, 0, window);
    fixture.machine.release(started(URL));
    wait_until(window, |_| fixture.shows_url(1));
    fixture.signed_in.store(true, Ordering::SeqCst);
    fixture.finish_login(SsoLoginOutcome::SignedIn);

    wait_until(window, |window| fixture.connected(2, window));
    assert_eq!(any_cancels(&fixture), 0);
}

const EXPIRED: &str = "The sign-in code expired before it was approved.";

#[gpui::test]
fn a_login_whose_result_never_arrives_expires_and_is_cancelled(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.machine.answer_with(responder(
        fixture.signed_in.clone(),
        started_login(URL, "login-1", 1),
    ));

    fixture.connect(0, window);
    wait_until(window, |window| {
        fixture.settled(0, window) && fixture.cancels() == 1
    });

    assert_eq!(fixture.failure(0, window).as_deref(), Some(EXPIRED));
    assert_eq!(
        fixture.shown_text(0),
        Some(format!("Failed at authentication: {EXPIRED}"))
    );
}

#[gpui::test]
fn a_shared_login_that_expires_is_cancelled_once(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.machine.answer_with(responder(
        fixture.signed_in.clone(),
        started_login(URL, "login-1", 1),
    ));

    fixture.connect(0, window);
    fixture.connect(2, window);
    wait_until(window, |window| {
        fixture.settled(0, window) && fixture.settled(2, window) && any_cancels(&fixture) >= 1
    });

    assert_eq!(fixture.failure(0, window).as_deref(), Some(EXPIRED));
    assert_eq!(fixture.failure(2, window).as_deref(), Some(EXPIRED));
    assert_eq!(any_cancels(&fixture), 1);
}

#[gpui::test]
fn events_missed_on_the_same_connection_keep_the_connect_waiting(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    let mut probe = fixture.state.read_with(window, |state, _| {
        let entry = state
            .remote_profile(fixture.profiles[0])
            .expect("a remote profile");
        let host = state.machines_host().expect("the host");
        host.subscribe_events(&entry.machine_id)
    });
    fixture
        .machine
        .hold(|op| matches!(op, OperatorOp::StartSsoLogin { .. }));
    fixture.connect(0, window);
    wait_until(window, |_| fixture.starts() == 1);

    // More than a follower's buffer holds, while the sign-in is not reading.
    for _ in 0..1000 {
        fixture.finish_login_of("another");
    }
    fixture.finish_login_of("last");
    wait_until(window, |_| {
        let mut context = Context::from_waker(Waker::noop());
        while let Poll::Ready(Some(event)) = std::pin::pin!(probe.next()).poll(&mut context) {
            if matches!(
                &event,
                LinkEvent::Frame(frame) if matches!(
                    &frame.event,
                    OperatorEvent::SsoLoginFinished { login_id, .. } if login_id == "last"
                )
            ) {
                return true;
            }
        }
        false
    });
    fixture.machine.release(started(URL));
    wait_until(window, |window| {
        fixture.shows_url(0) || fixture.settled(0, window)
    });
    fixture.signed_in.store(true, Ordering::SeqCst);
    fixture.finish_login(SsoLoginOutcome::SignedIn);

    wait_until(window, |window| fixture.settled(0, window));
    assert_eq!(fixture.failure(0, window), None);
    assert!(fixture.connected(0, window));
}

#[gpui::test]
fn the_auth_profile_name_from_the_machine_is_cleaned_in_the_audit_notice(cx: &mut TestAppContext) {
    let (mut fixture, window) = fixture(cx);
    let name = format!("dev\u{202e}\u{1b}[31m{}", "x".repeat(5000));
    let signed_in = fixture.signed_in.clone();
    let asked = name.clone();
    fixture.machine.answer_with({
        let respond = responder(signed_in.clone(), OperatorReply::SsoLoginSignedIn);
        move |op| match op {
            OperatorOp::DriverRequest { body, .. } => {
                answer_driver(body, signed_in.load(Ordering::SeqCst), &asked)
            }
            OperatorOp::StartSsoLogin { .. } => {
                signed_in.store(true, Ordering::SeqCst);
                respond(op)
            }
            op => respond(op),
        }
    });
    fixture.unaudited_replies.store(true, Ordering::SeqCst);

    fixture.connect(0, window);
    wait_until(window, |window| fixture.connected(0, window));

    let notices = (fixture.audit_notices)();
    assert_eq!(notices.len(), 1);
    assert_eq!(
        notices[0].profile_name,
        dbflux_driver_remote::sanitize_machine_text(&name)
    );
    assert_ne!(notices[0].profile_name, name);
}

fn holds_cancel(op: &OperatorOp) -> bool {
    matches!(op, OperatorOp::CancelSsoLogin { .. })
}

fn holds_start_and_cancel(op: &OperatorOp) -> bool {
    matches!(
        op,
        OperatorOp::StartSsoLogin { .. } | OperatorOp::CancelSsoLogin { .. }
    )
}

/// The machine puts a start that arrives before a cancel into the login the
/// cancel then ends.
fn assert_a_new_login_starts_after_the_cancel(fixture: &Fixture, window: &mut VisualTestContext) {
    let (_wait, mut run) = fixture.join(window);
    let mut context = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut context).is_pending());
    fixture.round_trip(window);
    assert_eq!(any_starts(fixture), 1, "the cancel is not answered yet");

    fixture.machine.release(OperatorReply::SsoLoginCancelled {
        auth_profile: "dev".to_string(),
    });
    wait_until(window, |_| {
        assert!(run.as_mut().poll(&mut context).is_pending());
        any_starts(fixture) == 2
    });
}

#[gpui::test]
fn a_login_joined_while_a_cancel_is_unanswered_starts_after_it(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.machine.hold(holds_cancel);
    fixture.connect(0, window);
    wait_until(window, |_| fixture.shows_url(0));
    fixture.dismiss(0, window);
    wait_until(window, |_| fixture.cancels() == 1);

    assert_a_new_login_starts_after_the_cancel(&fixture, window);
}

#[gpui::test]
fn a_login_joined_after_an_early_cancel_starts_after_it(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.machine.hold(holds_start_and_cancel);
    fixture.connect(0, window);
    wait_until(window, |_| fixture.starts() == 1);
    fixture.dismiss(0, window);
    wait_until(window, |_| fixture.cancels() == 1);

    assert_a_new_login_starts_after_the_cancel(&fixture, window);
}

#[gpui::test]
fn a_cancel_that_arrives_with_the_result_wins(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    fixture.machine.answer_with(responder(
        fixture.signed_in.clone(),
        OperatorReply::SsoLoginSignedIn,
    ));
    let (mut wait, mut run) = fixture.join(window);
    let connect = dbflux_core::CancelToken::new();
    let mut context = Context::from_waker(Waker::noop());
    let mut next = std::pin::pin!(wait.next(&connect));
    assert!(next.as_mut().poll(&mut context).is_pending());

    wait_until(window, |_| run.as_mut().poll(&mut context).is_ready());
    connect.cancel();

    assert!(matches!(
        next.as_mut().poll(&mut context),
        Poll::Ready(SignInProgress::Cancelled)
    ));
}
