//! Operator connects for a profile that uses an AWS auth profile. Every test
//! runs in a child process that is a daemon with a temporary `HOME`, so no test
//! reads a real `~/.aws`. Session states come from fake AWS files; an outage
//! and a slow AWS come from a fake provider, so nothing reaches a network.

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier};
use std::time::Duration;

use dbflux_core::auth::{
    AuthFormDef, AuthProfile, AuthSession, AuthSessionState, DynAuthProvider, ResolvedCredentials,
    UrlCallback, aws_profile_uuid,
};
use dbflux_core::{AccessKind, ConnectionProfile, DbConfig, DbError, ValueRef};
use dbflux_ipc::driver_protocol::DriverRequestBody;
use secrecy::SecretString;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use super::harness::{
    FakeDatabase, Harness, Peer, ProfileSetup, drop_endpoint_variables, execute_op, tunnel_op,
};
use super::sso_login::TOKEN_FILE;

const HOME_MARKER: &str = "DBFLUX_TEST_AUTH_CONNECT_HOME";
const BOUND: Duration = Duration::from_secs(10);
const CONFIG: &str = "[profile team]\nsso_session = corp\nsso_account_id = 111122223333\n\
    sso_role_name = Reader\nregion = us-east-1\n[sso-session corp]\nsso_region = us-east-1\n\
    sso_start_url = https://fake-org.awsapps.com/start\n[profile keys]\nregion = us-east-1\n";
const FAKE_KEYS: &str =
    "[keys]\naws_access_key_id = AKIAFAKE\naws_secret_access_key = fake-secret\n";
const VALID: &str = r#"{"accessToken":"fake-token","expiresAt":"2999-01-01T00:00:00Z"}"#;
const EXPIRED: &str = r#"{"accessToken":"fake-token","expiresAt":"2000-01-01T00:00:00Z"}"#;

/// The temporary `HOME` when this process is the isolated child of `test`;
/// otherwise runs that child, asserts it passed and returns `None`.
fn isolated(test: &str) -> Option<PathBuf> {
    if let Some(home) = std::env::var_os(HOME_MARKER) {
        dbflux_aws::egress::enter_daemon_mode();
        return Some(PathBuf::from(home));
    }
    let home = tempfile::tempdir().expect("a temporary HOME");
    let aws = home.path().join(".aws");
    std::fs::create_dir(&aws).expect("a directory");
    std::fs::write(aws.join("config"), CONFIG).expect("the config");
    std::fs::write(aws.join("credentials"), FAKE_KEYS).expect("the fake keys");

    let (_, module) = module_path!().split_once("::")?;
    let mut command =
        std::process::Command::new(std::env::current_exe().expect("this test binary"));
    drop_endpoint_variables(&mut command);
    let output = command
        .args(["--exact", &format!("{module}::{test}"), "--nocapture"])
        .env("HOME", home.path())
        .env(HOME_MARKER, home.path())
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env_remove("AWS_CONFIG_FILE")
        .env_remove("AWS_SHARED_CREDENTIALS_FILE")
        .env_remove("AWS_PROFILE")
        .env_remove("AWS_REGION")
        .env_remove("AWS_ACCESS_KEY_ID")
        .env_remove("AWS_SECRET_ACCESS_KEY")
        .env_remove("AWS_SESSION_TOKEN")
        .output()
        .expect("run the isolated test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "the isolated test failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    None
}

fn token_file(home: &Path) -> PathBuf {
    home.join(".aws/sso/cache").join(TOKEN_FILE)
}

fn sign_in(home: &Path, token: &str) {
    let file = token_file(home);
    std::fs::create_dir_all(file.parent().expect("a parent")).expect("the cache directory");
    std::fs::write(file, token).expect("the token file");
}

/// A daemon whose profile uses the reflected `auth` profile of `provider_id`.
async fn daemon(provider_id: &str, auth: &str, setup: ProfileSetup) -> Harness {
    let setup = ProfileSetup { aws: true, ..setup };
    let harness = Harness::start_with(FakeDatabase::new(), setup).await;
    let mut profiles = dbflux_aws::AwsSsoAuthProvider::new().reflect_profiles();
    profiles.extend(dbflux_aws::AwsSharedCredentialsAuthProvider::new().reflect_profiles());
    harness
        .server
        .state
        .auth_profile_manager
        .write()
        .await
        .items = profiles;
    harness.server.state.profile_manager.write().await.profiles[0].auth_profile_id =
        Some(aws_profile_uuid(provider_id, auth));
    harness
}

async fn sso_daemon() -> Harness {
    daemon("aws-sso", "team", ProfileSetup::default()).await
}

fn browse(session_id: &str) -> Value {
    json!({"op": "browse_schema", "session_id": session_id})
}

async fn connect(harness: &Harness, peer: &mut Peer) -> Value {
    let session_id = peer.open_session(&harness.profile_id).await;
    peer.call(browse(&session_id)).await
}

fn assert_connected(reply: &Value) {
    assert_eq!(reply["type"], "schema", "{reply}");
}

/// No way into the fake driver was taken.
fn assert_driver_untouched(database: &FakeDatabase) {
    assert_eq!(database.own_connects.load(Ordering::SeqCst), 0);
    assert!(database.transported.lock().expect("transported").is_empty());
    assert!(database.executed().is_empty());
    assert_eq!(database.catalog_calls.load(Ordering::SeqCst), 0);
    assert!(database.calls().is_empty());
}

fn assert_login_required(reply: &Value) {
    assert_eq!(reply["type"], "login_required", "{reply}");
    assert_eq!(reply["auth_profile"], "team", "{reply}");
    assert_refusal(reply);
}

fn assert_refusal(reply: &Value) {
    assert_eq!(reply["code"], "login_required", "{reply}");
    let message = reply["message"].as_str().expect("a message");
    assert!(message.contains("Login required"), "{message}");
    assert!(message.contains("team"), "{message}");
    assert!(!reply.to_string().contains("fake-token"), "{reply}");
}

#[tokio::test]
async fn a_valid_session_connects() {
    let Some(home) = isolated("a_valid_session_connects") else {
        return;
    };
    sign_in(&home, VALID);
    let harness = sso_daemon().await;
    let mut peer = harness.full_peer().await;

    assert_connected(&connect(&harness, &mut peer).await);
}

#[tokio::test]
async fn a_missing_session_is_login_required_until_a_login() {
    let Some(home) = isolated("a_missing_session_is_login_required_until_a_login") else {
        return;
    };
    let harness = sso_daemon().await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;

    assert_login_required(&peer.call(browse(&session_id)).await);
    assert_driver_untouched(&harness.database);

    sign_in(&home, VALID);
    assert_connected(&peer.call(browse(&session_id)).await);
}

#[tokio::test]
async fn an_expired_session_that_cannot_be_renewed_is_login_required() {
    let Some(home) = isolated("an_expired_session_that_cannot_be_renewed_is_login_required") else {
        return;
    };
    sign_in(&home, EXPIRED);
    let harness = sso_daemon().await;
    let mut peer = harness.full_peer().await;

    assert_login_required(&connect(&harness, &mut peer).await);
    assert_driver_untouched(&harness.database);
}

#[tokio::test]
async fn a_reconnect_checks_the_session_again() {
    let Some(home) = isolated("a_reconnect_checks_the_session_again") else {
        return;
    };
    sign_in(&home, VALID);
    let harness = sso_daemon().await;
    let mut peer = harness.full_peer().await;
    let first = peer.open_session(&harness.profile_id).await;
    assert_connected(&peer.call(browse(&first)).await);
    let closed = peer
        .call(json!({"op": "close_session", "session_id": first}))
        .await;
    assert_eq!(closed["type"], "session_closed", "{closed}");

    std::fs::remove_file(token_file(&home)).expect("sign out");

    assert_login_required(&connect(&harness, &mut peer).await);
}

#[tokio::test]
async fn the_driver_tunnel_is_refused_the_same_way() {
    let Some(_home) = isolated("the_driver_tunnel_is_refused_the_same_way") else {
        return;
    };
    let harness = sso_daemon().await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;

    let reply = peer
        .call(tunnel_op(&session_id, &DriverRequestBody::ListDatabases))
        .await;

    assert_login_required(&reply);
    assert_driver_untouched(&harness.database);
}

#[tokio::test]
async fn an_older_client_gets_a_readable_message() {
    let Some(_home) = isolated("an_older_client_gets_a_readable_message") else {
        return;
    };
    let harness = sso_daemon().await;
    let mut peer = harness.peer(&["sessions"]).await;

    let reply = connect(&harness, &mut peer).await;

    assert_eq!(reply["type"], "error", "{reply}");
    assert!(reply.get("auth_profile").is_none(), "{reply}");
    assert_refusal(&reply);
    assert_driver_untouched(&harness.database);
}

#[tokio::test]
async fn a_statement_is_refused_the_same_way() {
    let Some(_home) = isolated("a_statement_is_refused_the_same_way") else {
        return;
    };
    let harness = sso_daemon().await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;

    let reply = peer.execute(&session_id, "SELECT 1").await;

    assert_login_required(&reply);
    assert_driver_untouched(&harness.database);
}

#[tokio::test]
async fn an_auth_profile_the_aws_config_no_longer_has_is_not_a_login() {
    let Some(home) = isolated("an_auth_profile_the_aws_config_no_longer_has_is_not_a_login") else {
        return;
    };
    let harness = sso_daemon().await;
    std::fs::write(home.join(".aws/config"), "[profile keys]\n").expect("remove the profile");
    let mut peer = harness.full_peer().await;

    let reply = connect(&harness, &mut peer).await;

    assert_eq!(reply["code"], "invalid_profile", "{reply}");
    assert!(reply.get("auth_profile").is_none(), "{reply}");
    let message = reply["message"].as_str().expect("a message");
    assert!(message.contains("'team'"), "{message}");
    assert_driver_untouched(&harness.database);
}

#[tokio::test]
async fn an_auth_profile_with_a_value_reference_connects() {
    let Some(_home) = isolated("an_auth_profile_with_a_value_reference_connects") else {
        return;
    };
    let setup = ProfileSetup {
        unlocked_store: true,
        via_store: true,
        ..ProfileSetup::default()
    };
    let harness = daemon("aws-shared-credentials", "keys", setup).await;
    harness
        .server
        .store
        .set(
            &harness.profile_id,
            "password",
            &SecretString::from("database-password"),
        )
        .expect("keep the password");
    let mut peer = harness.full_peer().await;

    assert_connected(&connect(&harness, &mut peer).await);
}

/// Gives the harness's profile an auth profile the daemon cannot use.
async fn assert_refused_for_its_auth_profile(harness: &Harness) {
    let mut peer = harness.full_peer().await;

    let reply = connect(harness, &mut peer).await;

    assert_eq!(reply["code"], "invalid_profile", "{reply}");
    let message = reply["message"].as_str().expect("a message");
    assert!(message.contains("not an enabled auth profile"), "{message}");
    assert_driver_untouched(&harness.database);
}

#[tokio::test]
async fn an_auth_profile_id_that_matches_nothing_is_refused() {
    let Some(_home) = isolated("an_auth_profile_id_that_matches_nothing_is_refused") else {
        return;
    };
    let harness = sso_daemon().await;
    harness.server.state.profile_manager.write().await.profiles[0].auth_profile_id =
        Some(aws_profile_uuid("aws-sso", "gone"));

    assert_refused_for_its_auth_profile(&harness).await;
}

#[tokio::test]
async fn an_aws_profile_added_after_startup_connects_without_a_restart() {
    let Some(home) = isolated("an_aws_profile_added_after_startup_connects_without_a_restart")
    else {
        return;
    };
    sign_in(&home, VALID);
    let harness = sso_daemon().await;
    let late = CONFIG.replace("[profile team]", "[profile late]");
    std::fs::write(home.join(".aws/config"), late).expect("the edited config");
    harness.server.state.profile_manager.write().await.profiles[0].auth_profile_id =
        Some(aws_profile_uuid("aws-sso", "late"));
    let mut peer = harness.full_peer().await;

    assert_connected(&connect(&harness, &mut peer).await);
}

#[tokio::test]
async fn a_disabled_auth_profile_is_refused() {
    let Some(home) = isolated("a_disabled_auth_profile_is_refused") else {
        return;
    };
    sign_in(&home, VALID);
    let harness = sso_daemon().await;
    for profile in &mut harness
        .server
        .state
        .auth_profile_manager
        .write()
        .await
        .items
    {
        profile.enabled = false;
    }

    assert_refused_for_its_auth_profile(&harness).await;
}

#[tokio::test]
async fn managed_access_the_daemon_does_not_serve_stays_refused() {
    let Some(home) = isolated("managed_access_the_daemon_does_not_serve_stays_refused") else {
        return;
    };
    sign_in(&home, VALID);
    let harness = sso_daemon().await;
    harness.server.state.profile_manager.write().await.profiles[0].access_kind =
        Some(AccessKind::Managed {
            provider: "other-tunnel".to_string(),
            params: Default::default(),
        });
    let mut peer = harness.full_peer().await;

    let reply = connect(&harness, &mut peer).await;

    assert_eq!(reply["code"], "egress_unverifiable", "{reply}");
    assert_driver_untouched(&harness.database);
}

/// What the fake provider's session check does.
#[derive(Clone, Copy)]
enum Aws {
    SignedIn,
    Unreachable,
    /// Answers only once the test releases it, on a thread of its own that
    /// dropping the check does not stop, as a real request to AWS goes on.
    Held,
}

/// The test's side of the fake provider.
#[derive(Clone)]
struct FakeAuth {
    /// A permit per session check that started.
    started: Arc<Semaphore>,
    /// A permit per session check the connect no longer waits on.
    over: Arc<Semaphore>,
    /// Lets the held answer through.
    release: Arc<Barrier>,
    /// A permit per held answer that was given.
    answered: Arc<Semaphore>,
}

struct FakeProvider {
    aws: Aws,
    test: FakeAuth,
}

struct Over(Arc<Semaphore>);

impl Drop for Over {
    fn drop(&mut self) {
        self.0.add_permits(1);
    }
}

#[async_trait::async_trait]
impl DynAuthProvider for FakeProvider {
    fn provider_id(&self) -> &str {
        "aws-sso"
    }

    fn display_name(&self) -> &str {
        "AWS SSO"
    }

    fn form_def(&self) -> &AuthFormDef {
        static REAL: std::sync::LazyLock<dbflux_aws::AwsSsoAuthProvider> =
            std::sync::LazyLock::new(dbflux_aws::AwsSsoAuthProvider::new);
        REAL.form_def()
    }

    fn reflect_profiles(&self) -> Vec<AuthProfile> {
        dbflux_aws::AwsSsoAuthProvider::new().reflect_profiles()
    }

    async fn validate_session(&self, _: &AuthProfile) -> Result<AuthSessionState, DbError> {
        let _over = Over(Arc::clone(&self.test.over));
        self.test.started.add_permits(1);
        match self.aws {
            Aws::SignedIn => Ok(AuthSessionState::Valid { expires_at: None }),
            Aws::Unreachable => Err(DbError::connection_failed(
                "Could not reach AWS to renew the SSO session of auth profile 'team'; try again",
            )),
            Aws::Held => {
                let (answer, waiting) = tokio::sync::oneshot::channel();
                let (release, answered) = (
                    Arc::clone(&self.test.release),
                    Arc::clone(&self.test.answered),
                );
                std::thread::spawn(move || {
                    release.wait();
                    // Nobody listens once the connect gave up.
                    drop(answer.send(AuthSessionState::Valid { expires_at: None }));
                    answered.add_permits(1);
                });
                waiting
                    .await
                    .map_err(|error| DbError::connection_failed(error.to_string()))
            }
        }
    }

    async fn login(&self, _: &AuthProfile, _: UrlCallback) -> Result<AuthSession, DbError> {
        panic!("a connect never starts a login");
    }

    async fn resolve_credentials(&self, _: &AuthProfile) -> Result<ResolvedCredentials, DbError> {
        panic!("no profile here has a value to resolve with AWS");
    }
}

fn fake_provider(aws: Aws) -> (Arc<dyn DynAuthProvider>, FakeAuth) {
    let test = FakeAuth {
        started: Arc::new(Semaphore::new(0)),
        over: Arc::new(Semaphore::new(0)),
        release: Arc::new(Barrier::new(2)),
        answered: Arc::new(Semaphore::new(0)),
    };
    let provider: Arc<dyn DynAuthProvider> = Arc::new(FakeProvider {
        aws,
        test: test.clone(),
    });
    (provider, test)
}

/// A daemon whose AWS SSO provider behaves as `aws`.
async fn fake_daemon(aws: Aws) -> (Harness, FakeAuth) {
    let (provider, test) = fake_provider(aws);
    let setup = ProfileSetup {
        auth_provider: Some(provider),
        ..ProfileSetup::default()
    };
    (daemon("aws-sso", "team", setup).await, test)
}

async fn permit(semaphore: &Semaphore, what: &str) {
    tokio::time::timeout(BOUND, semaphore.acquire())
        .await
        .unwrap_or_else(|_| panic!("{what}"))
        .expect("an open semaphore")
        .forget();
}

/// Lets AWS answer after the connect gave up, and checks that nothing left
/// behind goes on to the database.
async fn answer_late(harness: &Harness, fake: &FakeAuth) {
    permit(&fake.over, "the connect still waits on AWS").await;
    fake.release.wait();
    permit(&fake.answered, "the held answer was never given").await;
    assert_driver_untouched(&harness.database);
}

#[tokio::test]
async fn an_unreachable_aws_is_a_failed_connect() {
    let Some(_home) = isolated("an_unreachable_aws_is_a_failed_connect") else {
        return;
    };
    let (harness, _) = fake_daemon(Aws::Unreachable).await;
    let mut peer = harness.full_peer().await;

    let reply = connect(&harness, &mut peer).await;

    assert_eq!(reply["code"], "connect_failed", "{reply}");
    assert!(reply.get("auth_profile").is_none(), "{reply}");
    assert!(reply.to_string().contains("Could not reach AWS"), "{reply}");
    assert_driver_untouched(&harness.database);
}

/// Sends `op`, cancels it with `cancel` once AWS has the request, and returns
/// both answers.
async fn cancel_while_waiting(
    peer: &mut Peer,
    fake: &FakeAuth,
    op: Value,
    cancel: Value,
) -> (Value, Value) {
    let waiting = peer.send(op).await;
    permit(&fake.started, "the session check never started").await;

    let cancelled = peer.call(cancel).await;
    let reply = peer.answer(waiting).await;

    (cancelled, reply)
}

fn cancel_statement(session_id: &str) -> Value {
    json!({"op": "cancel_statement", "session_id": session_id})
}

#[tokio::test]
async fn a_cancel_ends_the_wait_of_a_schema_call() {
    let Some(_home) = isolated("a_cancel_ends_the_wait_of_a_schema_call") else {
        return;
    };
    let (harness, fake) = fake_daemon(Aws::Held).await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;

    let (cancelled, reply) = cancel_while_waiting(
        &mut peer,
        &fake,
        browse(&session_id),
        cancel_statement(&session_id),
    )
    .await;

    assert_eq!(cancelled["outcome"], "requested", "{cancelled}");
    assert_eq!(reply["code"], "connect_failed", "{reply}");
    answer_late(&harness, &fake).await;
}

#[tokio::test]
async fn a_cancel_ends_the_wait_of_a_statement() {
    let Some(_home) = isolated("a_cancel_ends_the_wait_of_a_statement") else {
        return;
    };
    let (harness, fake) = fake_daemon(Aws::Held).await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;

    let (cancelled, reply) = cancel_while_waiting(
        &mut peer,
        &fake,
        execute_op(&session_id, "SELECT 1"),
        cancel_statement(&session_id),
    )
    .await;

    assert_eq!(cancelled["outcome"], "requested", "{cancelled}");
    assert_eq!(reply["code"], "connect_failed", "{reply}");
    answer_late(&harness, &fake).await;
}

#[tokio::test]
async fn a_cancel_ends_the_wait_of_a_tunnelled_request() {
    let Some(_home) = isolated("a_cancel_ends_the_wait_of_a_tunnelled_request") else {
        return;
    };
    let (harness, fake) = fake_daemon(Aws::Held).await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;

    let (cancelled, reply) = cancel_while_waiting(
        &mut peer,
        &fake,
        tunnel_op(&session_id, &DriverRequestBody::ListDatabases),
        tunnel_op(&session_id, &DriverRequestBody::CancelActive),
    )
    .await;

    assert_eq!(cancelled["type"], "driver_response", "{cancelled}");
    assert_eq!(reply["code"], "connect_failed", "{reply}");
    answer_late(&harness, &fake).await;
}

#[tokio::test]
async fn a_cancel_during_the_auth_profile_check_ends_the_connect() {
    let Some(_home) = isolated("a_cancel_during_the_auth_profile_check_ends_the_connect") else {
        return;
    };
    let (harness, fake) = fake_daemon(Aws::SignedIn).await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;
    // The check of the auth profile cannot end while this is held.
    let checking = harness.server.state.auth_profile_manager.write().await;
    let waiting = peer.send(browse(&session_id)).await;

    tokio::time::timeout(BOUND, async {
        // `starting` until the connect has begun.
        while peer.call(cancel_statement(&session_id)).await["outcome"] != "requested" {}
    })
    .await
    .expect("the cancel found no attempt");
    let reply = peer.answer(waiting).await;
    drop(checking);

    assert_eq!(reply["code"], "connect_failed", "{reply}");
    assert_eq!(fake.started.available_permits(), 0);
    assert_driver_untouched(&harness.database);
}

#[tokio::test]
async fn shutdown_ends_a_waiting_connect() {
    let Some(_home) = isolated("shutdown_ends_a_waiting_connect") else {
        return;
    };
    let (harness, fake) = fake_daemon(Aws::Held).await;
    let mut peer = harness.full_peer().await;
    let serving = peer.serving.take().expect("the connection's task");
    harness.server.connections.remember(serving);
    let session_id = peer.open_session(&harness.profile_id).await;
    peer.send(execute_op(&session_id, "SELECT 1")).await;
    permit(&fake.started, "the session check never started").await;

    harness.server.stop_connections(BOUND).await;

    answer_late(&harness, &fake).await;
    assert!(harness.server.close_sessions(BOUND).await.is_empty());
}

#[tokio::test]
async fn closing_the_session_ends_the_wait_for_a_slow_aws() {
    let Some(_home) = isolated("closing_the_session_ends_the_wait_for_a_slow_aws") else {
        return;
    };
    let (harness, fake) = fake_daemon(Aws::Held).await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;
    peer.send(browse(&session_id)).await;
    permit(&fake.started, "the session check never started").await;

    let closed = peer
        .call(json!({"op": "close_session", "session_id": session_id}))
        .await;

    assert_eq!(closed["type"], "session_closed", "{closed}");
    answer_late(&harness, &fake).await;
}

#[tokio::test]
async fn a_disconnect_ends_the_wait_for_a_slow_aws() {
    let Some(_home) = isolated("a_disconnect_ends_the_wait_for_a_slow_aws") else {
        return;
    };
    let (harness, fake) = fake_daemon(Aws::Held).await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;
    peer.send(browse(&session_id)).await;
    permit(&fake.started, "the session check never started").await;

    drop(peer);

    answer_late(&harness, &fake).await;
}

#[tokio::test]
async fn a_profile_without_an_auth_profile_is_not_checked() {
    let Some(_home) = isolated("a_profile_without_an_auth_profile_is_not_checked") else {
        return;
    };
    let (harness, fake) = fake_daemon(Aws::Held).await;
    {
        let mut profiles = harness.server.state.profile_manager.write().await;
        profiles.profiles[0].auth_profile_id = None;
        profiles.profiles[0]
            .value_refs
            .insert("user".to_string(), ValueRef::literal("reader"));
    }
    let mut peer = harness.full_peer().await;

    assert_connected(&connect(&harness, &mut peer).await);
    assert_eq!(fake.started.available_permits(), 0);
}

/// Copies `config` with a desktop AWS SSO auth profile named `team`, then opens
/// the copy as an operator. The daemon's own `team` differs, so the copy is
/// bound to `team-2`. The session check is faked and no SSO token exists, so
/// the real drivers stop before anything leaves this machine.
async fn connect_copy(
    config: DbConfig,
    settings: &[(&str, &str)],
    egress_mode: dbflux_core::DaemonEgressMode,
) -> Value {
    let (provider, _) = fake_provider(Aws::SignedIn);
    let setup = ProfileSetup {
        aws: true,
        real_drivers: true,
        unlocked_store: true,
        with_profile_store: true,
        auth_provider: Some(provider),
        egress_mode,
        ..ProfileSetup::default()
    };
    let harness = Harness::start_with(FakeDatabase::new(), setup).await;
    let mut peer = harness.full_peer().await;

    let auth_id = uuid::Uuid::new_v4();
    let mut profile = ConnectionProfile::new("orders", config);
    profile.auth_profile_id = Some(auth_id);
    if !settings.is_empty() {
        let settings = settings
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()));
        profile.connection_settings = Some(settings.collect());
    }
    let copied = peer
        .call(json!({
            "op": "copy_profile",
            "profile": profile,
            "auth_profile": {
                "id": auth_id,
                "name": "team",
                "provider_id": "aws-sso",
                "fields": {
                    "region": "eu-west-1",
                    "sso_session": "corp",
                    "sso_start_url": "https://fake-org.awsapps.com/start",
                    "sso_region": "us-east-1",
                    "sso_account_id": "111122223333",
                    "sso_role_name": "Writer",
                },
            },
        }))
        .await;
    let id = copied["profile_id"]
        .as_str()
        .unwrap_or_else(|| panic!("the copy failed: {copied}"));

    let session_id = peer.open_session(id).await;
    peer.call(browse(&session_id)).await
}

/// The RDS IAM signer failed for want of the SSO token, which it only reaches
/// once the driver holds the copy's own AWS profile name.
fn assert_signed_with_the_copied_profile(reply: &Value) {
    assert_eq!(reply["code"], "connect_failed", "{reply}");
    let message = reply["message"].as_str().expect("a message");
    assert!(
        message.contains("Could not sign the RDS IAM token (team-2)"),
        "{message}"
    );
}

#[tokio::test]
async fn a_copied_rds_iam_form_connects_with_the_bound_profile() {
    let Some(_home) = isolated("a_copied_rds_iam_form_connects_with_the_bound_profile") else {
        return;
    };
    let mut config = DbConfig::default_postgres();
    if let DbConfig::Postgres {
        host,
        port,
        user,
        database,
        ssl_mode,
        ..
    } = &mut config
    {
        *host = "127.0.0.1".to_string();
        *port = 1;
        *user = "reader".to_string();
        *database = "app".to_string();
        *ssl_mode = Some("verify-full".to_string());
    }

    let reply = connect_copy(config, &[("rds_iam", "true")], Default::default()).await;

    assert_signed_with_the_copied_profile(&reply);
}

#[tokio::test]
async fn a_copied_rds_iam_uri_connects_with_the_bound_profile() {
    let Some(_home) = isolated("a_copied_rds_iam_uri_connects_with_the_bound_profile") else {
        return;
    };
    for option in ["", "&awsProfile=team"] {
        let mut config = DbConfig::default_postgres();
        if let DbConfig::Postgres { use_uri, uri, .. } = &mut config {
            *use_uri = true;
            *uri = Some(format!(
                "postgresql://reader@127.0.0.1:1/app?dbfluxAuth=rds-iam&sslmode=verify-full{option}"
            ));
        }

        let reply = connect_copy(config, &[], Default::default()).await;

        assert_signed_with_the_copied_profile(&reply);
    }
}

/// MongoDB is served only with relaxed egress. It asks AWS for credentials
/// only after a server answers, and none listens here, so the error is the
/// driver's own connect failing.
#[tokio::test]
async fn a_copied_mongodb_iam_connection_gets_past_the_auth_binding() {
    let Some(_home) = isolated("a_copied_mongodb_iam_connection_gets_past_the_auth_binding") else {
        return;
    };
    let mut config = DbConfig::default_mongodb();
    if let DbConfig::MongoDB { use_uri, uri, .. } = &mut config {
        *use_uri = true;
        *uri = Some(
            "mongodb://127.0.0.1:1/app?authMechanism=MONGODB-AWS&authSource=%24external\
             &tls=true&directConnection=true&serverSelectionTimeoutMS=500"
                .to_string(),
        );
    }

    let reply = connect_copy(config, &[], dbflux_core::DaemonEgressMode::Relaxed).await;

    assert_eq!(reply["code"], "connect_failed", "{reply}");
    let message = reply["message"].as_str().expect("a message");
    assert!(
        !message.contains("Resolve the selected AWS auth profile"),
        "{message}"
    );
}
