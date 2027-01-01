//! Signing the daemon in to AWS SSO over the operator channel, with a fake
//! `aws` command. Every test runs in a child process that is a daemon, whose
//! `HOME` is a temporary directory and whose `PATH` starts with the fake, so
//! no test reads a real `~/.aws`, runs a real CLI or reaches a network.
//!
//! The fake prints what `aws sso login --no-browser --use-device-code` prints,
//! then blocks on a FIFO until the test says how the person answered.

use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use dbflux_core::auth::{AuthProfile, AuthSessionState, DynAuthProvider};
use dbflux_ipc::daemon_socket::SsoLoginOutcome;
use serde_json::{Value, json};

use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup, drop_endpoint_variables};

const HOME_MARKER: &str = "DBFLUX_TEST_SSO_LOGIN_HOME";
const URL: &str = "https://device.sso.us-east-1.amazonaws.com/?user_code=ABCD-EFGH";
const CONFIG: &str = "[profile team]\nsso_session = corp\nsso_account_id = 111122223333\n\
    sso_role_name = Reader\nregion = us-east-1\n[profile other]\nsso_session = corp\n\
    sso_account_id = 444455556666\nsso_role_name = Reader\n[sso-session corp]\n\
    sso_region = us-east-1\nsso_start_url = https://fake-org.awsapps.com/start\n";

/// The SDK's name for the `corp` session's token file: the SHA-1 of its name.
/// The fakes get it from here, so they need no `sha1sum`.
pub(super) const TOKEN_FILE: &str = "ee0bfd2552fbd840c02cc48b6e823320543c450f.json";

const FAKE_AWS: &str = r#"#!/bin/sh
state="$HOME/fake"
echo $$ >>"$state/pids"
printf '%s\n' "$@" >"$state/arguments"
env >"$state/environment"
echo "Browser will not be automatically opened."
if [ -f "$state/url" ]; then
    cat "$state/url"
else
    echo "Please visit the following URL:"
    echo "https://device.sso.us-east-1.amazonaws.com/"
    echo "Then enter the code:"
    echo "ABCD-EFGH"
    echo "https://device.sso.us-east-1.amazonaws.com/?user_code=ABCD-EFGH"
fi
read -r verdict <"$state/verdict"
leak="https://device.sso.us-east-1.amazonaws.com/?user_code=ABCD-EFGH"
case $verdict in
approve)
    cache="$HOME/.aws/sso/cache"
    mkdir -p "$cache"
    echo '{"accessToken":"fake","expiresAt":"2999-01-01T00:00:00Z"}' >"$cache/@TOKEN_FILE@"
    exit 0 ;;
deny)
    echo "An error occurred (AccessDeniedException) when calling CreateToken: $leak" >&2 ;;
expire)
    echo "The pending authorization to retrieve an SSO token has expired. $leak" >&2 ;;
*)
    echo "something broke near $leak" >&2 ;;
esac
exit 255
"#;

/// The temporary `HOME` when this process is the isolated child of `test`;
/// otherwise runs that child, asserts it passed and returns `None`.
fn isolated(test: &str) -> Option<PathBuf> {
    isolated_with(test, true, &[])
}

fn isolated_with(test: &str, installed: bool, environment: &[(&str, &str)]) -> Option<PathBuf> {
    if let Some(home) = std::env::var_os(HOME_MARKER) {
        dbflux_aws::egress::enter_daemon_mode();
        return Some(PathBuf::from(home));
    }
    let home = tempfile::tempdir().expect("a temporary HOME");
    let bin = home.path().join("bin");
    for directory in ["bin", "fake", ".aws"] {
        std::fs::create_dir(home.path().join(directory)).expect("a directory");
    }
    std::fs::write(home.path().join(".aws/config"), CONFIG).expect("the config");
    let made = std::process::Command::new("mkfifo")
        .arg(home.path().join("fake/verdict"))
        .status()
        .expect("run mkfifo");
    assert!(made.success());
    let mut path = bin.clone().into_os_string();
    if installed {
        install(home.path(), FAKE_AWS);
        path.push(":");
        path.push(std::env::var_os("PATH")?);
    }

    let (_, module) = module_path!().split_once("::")?;
    let mut command =
        std::process::Command::new(std::env::current_exe().expect("this test binary"));
    drop_endpoint_variables(&mut command);
    let output = command
        .args(["--exact", &format!("{module}::{test}"), "--nocapture"])
        .env("HOME", home.path())
        .env(HOME_MARKER, home.path())
        .env("PATH", path)
        .env_remove("AWS_CONFIG_FILE")
        .env_remove("AWS_SHARED_CREDENTIALS_FILE")
        .env_remove("AWS_PROFILE")
        .env("AWS_SECRET_ACCESS_KEY", "fake-inherited-key")
        .env("HTTPS_PROXY", "http://fake-proxy.invalid:1")
        .env("PYTHONPATH", "/fake-python-path")
        .env("LD_PRELOAD", "")
        .envs(environment.iter().copied())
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

/// Replaces the fake `aws`.
fn install(home: &Path, script: &str) {
    let aws = home.join("bin/aws");
    std::fs::write(&aws, script.replace("@TOKEN_FILE@", TOKEN_FILE)).expect("the fake aws");
    std::fs::set_permissions(&aws, std::fs::Permissions::from_mode(0o755)).expect("chmod");
}

async fn daemon() -> Harness {
    daemon_with(None).await
}

async fn daemon_with(sso_login_lifetime: Option<Duration>) -> Harness {
    daemon_over(FakeDatabase::new(), sso_login_lifetime).await
}

async fn daemon_over(database: FakeDatabase, sso_login_lifetime: Option<Duration>) -> Harness {
    let harness = Harness::start_with(
        database,
        ProfileSetup {
            aws: true,
            sso_login_lifetime,
            ..ProfileSetup::default()
        },
    )
    .await;
    harness
        .server
        .state
        .auth_profile_manager
        .write()
        .await
        .items = dbflux_aws::AwsSsoAuthProvider::new().reflect_profiles();
    harness
}

async fn daemon_with_agent_engine() -> Harness {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            aws: true,
            agent_engine: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    harness
        .server
        .state
        .auth_profile_manager
        .write()
        .await
        .items = dbflux_aws::AwsSsoAuthProvider::new().reflect_profiles();
    {
        let mut runtime = harness.server.state.runtime.write().await;
        runtime
            .upsert_trusted_client_mut(dbflux_mcp::TrustedClientDto {
                id: "claude".to_string(),
                name: "Claude on the link".to_string(),
                issuer: None,
                active: true,
            })
            .expect("the trusted client");
    }
    harness
}

#[tokio::test]
async fn a_switch_is_refused_while_an_sso_login_waits_and_allowed_after_it_ends() {
    let Some(_home) =
        isolated("a_switch_is_refused_while_an_sso_login_waits_and_allowed_after_it_ends")
    else {
        return;
    };
    let harness = daemon_with_agent_engine().await;
    let mut peer = harness.full_peer().await;
    let login_id = start(&mut peer).await;

    let refused = peer
        .call(json!({"op": "agent_session", "client": "claude"}))
        .await;
    assert_eq!(refused["type"], "error", "{refused}");
    assert_eq!(refused["code"], "invalid_request", "{refused}");

    let reply = peer.call(cancel_op("team")).await;
    assert_eq!(reply["type"], "sso_login_cancelled", "{reply}");
    assert_eq!(
        finished(&mut peer, &login_id).await,
        json!({"result": "cancelled"})
    );
    let switched = peer
        .call(json!({"op": "agent_session", "client": "claude"}))
        .await;
    assert_eq!(switched["type"], "agent_session_started", "{switched}");
}

fn start_op(auth_profile: &str) -> Value {
    json!({"op": "start_sso_login", "auth_profile": auth_profile})
}

async fn start(peer: &mut Peer) -> String {
    let reply = peer.call(start_op("team")).await;
    assert_eq!(reply["type"], "sso_login_started", "{reply}");
    reply["login_id"].as_str().expect("a login id").to_string()
}

async fn finished(peer: &mut Peer, login_id: &str) -> Value {
    let event = peer.next_event().await;
    assert_eq!(event["event"], "sso_login_finished", "{event}");
    assert_eq!(event["login_id"], login_id, "{event}");
    assert_hides_the_code(&event.to_string());
    event["outcome"].clone()
}

/// Answers the fake CLI that is waiting.
async fn answer(home: &Path, verdict: &'static str) {
    let fifo = home.join("fake/verdict");
    let written = tokio::task::spawn_blocking(move || std::fs::write(fifo, verdict));
    tokio::time::timeout(Duration::from_secs(20), written)
        .await
        .expect("the fake aws reads the verdict")
        .expect("the write ran")
        .expect("write the verdict");
}

fn processes(home: &Path) -> Vec<String> {
    std::fs::read_to_string(home.join("fake/pids"))
        .map(|pids| pids.lines().map(str::to_string).collect())
        .unwrap_or_default()
}

/// Neither running nor a zombie: `kill -0` succeeds for both.
fn assert_reaped(home: &Path) {
    let pids = processes(home);
    assert!(!pids.is_empty(), "the fake aws never ran");
    for pid in pids {
        let alive = std::process::Command::new("kill")
            .args(["-0", &pid])
            .output()
            .expect("run kill");
        assert!(!alive.status.success(), "process {pid} is still there");
    }
}

fn assert_hides_the_code(text: &str) {
    assert!(!text.contains("ABCD-EFGH"), "{text}");
    assert!(!text.contains("user_code"), "{text}");
}

/// The login rows, each as `action:outcome`, oldest first; none of the whole
/// trail holds the URL or the code.
async fn login_rows(harness: &Harness) -> Vec<String> {
    let rows = harness.audit_rows().await;
    assert_hides_the_code(&format!("{rows:?}"));
    let mut login: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            let action = row.action.as_deref()?;
            action
                .starts_with("operator_sso_login")
                .then(|| format!("{action}:{}", row.outcome.as_deref().unwrap_or_default()))
        })
        .collect();
    login.sort();
    login
}

async fn session_state(harness: &Harness) -> AuthSessionState {
    let (profile, provider) = team_auth(harness).await;
    provider
        .validate_session(&profile)
        .await
        .expect("the session check")
}

async fn team_auth(harness: &Harness) -> (AuthProfile, std::sync::Arc<dyn DynAuthProvider>) {
    let manager = harness.server.state.auth_profile_manager.read().await;
    let profile = manager
        .items
        .iter()
        .find(|profile| profile.name == "team")
        .expect("the team profile")
        .clone();
    let provider = harness.server.state.auth_provider_registry["aws-sso"].clone();
    (profile, provider)
}

#[tokio::test]
async fn an_approved_login_signs_the_daemon_in_without_a_restart() {
    let Some(home) = isolated("an_approved_login_signs_the_daemon_in_without_a_restart") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    assert!(
        peer.hello["capabilities"]
            .as_array()
            .expect("capabilities")
            .contains(&json!("sso_login"))
    );
    assert!(matches!(
        session_state(&harness).await,
        AuthSessionState::LoginRequired
    ));
    // Every other path keeps refusing to start one.
    let (profile, provider) = team_auth(&harness).await;
    let refused = provider.login(&profile, Box::new(|_| {})).await;
    assert!(matches!(
        refused,
        Err(dbflux_core::DbError::LoginRequired { .. })
    ));
    assert!(processes(&home).is_empty());

    let reply = peer.call(start_op("team")).await;
    assert_eq!(reply["type"], "sso_login_started", "{reply}");
    assert_eq!(reply["verification_url"], URL, "{reply}");
    assert_eq!(reply["user_code"], "ABCD-EFGH", "{reply}");
    let seconds = reply["expires_in_seconds"].as_u64().expect("a lifetime");
    assert!((590..=600).contains(&seconds), "{reply}");
    let login_id = reply["login_id"].as_str().expect("an id").to_string();

    // The connection keeps serving while the person has not answered.
    let profiles = peer.call(json!({"op": "list_profiles"})).await;
    assert_eq!(profiles["type"], "profiles", "{profiles}");

    answer(&home, "approve").await;
    assert_eq!(
        finished(&mut peer, &login_id).await,
        json!({"result": "signed_in"})
    );
    assert_reaped(&home);
    assert!(matches!(
        session_state(&harness).await,
        AuthSessionState::Valid { .. }
    ));
    assert_eq!(
        std::fs::read_to_string(home.join("fake/arguments")).expect("arguments"),
        "sso\nlogin\n--no-browser\n--use-device-code\n--profile=team\n"
    );
    let environment = std::fs::read_to_string(home.join("fake/environment")).expect("environment");
    // The last three are the fake's own shell's.
    let allowed = [
        "PATH",
        "HOME",
        "AWS_CONFIG_FILE",
        "AWS_SHARED_CREDENTIALS_FILE",
        "AWS_CA_BUNDLE",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "PWD",
        "SHLVL",
        "_",
    ];
    for line in environment.lines() {
        let name = line.split('=').next().unwrap_or_default();
        assert!(allowed.contains(&name), "the CLI was given {name}");
    }
    for withheld in ["fake-inherited-key", "fake-proxy", HOME_MARKER] {
        assert!(!environment.contains(withheld), "{environment}");
    }
    assert_eq!(
        login_rows(&harness).await,
        [
            "operator_sso_login_requested:success",
            "operator_sso_login_result:success"
        ]
    );
}

#[tokio::test]
async fn a_login_the_cli_ends_reports_how_without_its_output() {
    let Some(home) = isolated("a_login_the_cli_ends_reports_how_without_its_output") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    for (verdict, outcome) in [
        ("deny", json!({"result": "denied"})),
        ("expire", json!({"result": "expired"})),
        (
            "break",
            json!({"result": "failed", "reason": "the aws command exited with status 255"}),
        ),
    ] {
        let login_id = start(&mut peer).await;
        answer(&home, verdict).await;
        assert_eq!(finished(&mut peer, &login_id).await, outcome);
    }

    assert_reaped(&home);
    assert_eq!(processes(&home).len(), 3, "each request started its own");
    assert_eq!(login_rows(&harness).await.len(), 6);
}

#[tokio::test]
async fn a_code_that_runs_out_stops_the_cli() {
    let Some(home) = isolated("a_code_that_runs_out_stops_the_cli") else {
        return;
    };
    let harness = daemon_with(Some(Duration::from_secs(3))).await;
    let mut peer = harness.full_peer().await;

    let login_id = start(&mut peer).await;

    assert_eq!(
        finished(&mut peer, &login_id).await,
        json!({"result": "expired"})
    );
    assert_reaped(&home);
}

fn cancel_op(auth_profile: &str) -> Value {
    json!({"op": "cancel_sso_login", "auth_profile": auth_profile})
}

#[tokio::test]
async fn cancel_stops_the_cli_and_only_a_waiter_may_send_it() {
    let Some(home) = isolated("cancel_stops_the_cli_and_only_a_waiter_may_send_it") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let mut stranger = harness.full_peer().await;
    let login_id = start(&mut peer).await;

    let refused = stranger.call(cancel_op("team")).await;
    assert_eq!(refused["code"], "object_not_found", "{refused}");

    let reply = peer.call(cancel_op("team")).await;
    assert_eq!(reply["type"], "sso_login_cancelled", "{reply}");
    assert_eq!(
        finished(&mut peer, &login_id).await,
        json!({"result": "cancelled"})
    );
    assert_reaped(&home);
    let again = peer.call(cancel_op("team")).await;
    assert_eq!(again["code"], "object_not_found", "{again}");
    assert_eq!(
        login_rows(&harness).await,
        [
            "operator_sso_login_requested:success",
            "operator_sso_login_result:failure"
        ]
    );
}

/// Records itself, then waits without showing anything.
const SILENT_AWS: &str =
    "#!/bin/sh\necho $$ >>\"$HOME/fake/pids\"\nread -r verdict <\"$HOME/fake/verdict\"\n";

#[tokio::test]
async fn cancel_works_before_the_url_arrives() {
    let Some(home) = isolated("cancel_works_before_the_url_arrives") else {
        return;
    };
    install(&home, SILENT_AWS);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let request = peer.send(start_op("team")).await;
    let reply = peer.call(cancel_op("team")).await;

    assert_eq!(reply["type"], "sso_login_cancelled", "{reply}");
    let started = peer.answer(request).await;
    assert_eq!(started["code"], "sso_login_failed", "{started}");
    let message = started["message"].as_str().expect("why");
    assert!(message.contains("cancelled"), "{started}");
    assert_eq!(
        login_rows(&harness).await,
        [
            "operator_sso_login_requested:success",
            "operator_sso_login_result:failure"
        ]
    );
    assert_all_gone(&processes(&home));
}

/// Makes `aws` a wrapper that runs the fake as a child, without `exec`.
fn wrap(home: &Path) {
    std::fs::rename(home.join("bin/aws"), home.join("bin/real-aws")).expect("rename the fake");
    install(
        home,
        "#!/bin/sh\necho $$ >>\"$HOME/fake/pids\"\n\"$HOME/bin/real-aws\" \"$@\"\nexit $?\n",
    );
}

/// Ending a login ends the wrapper's child too, so nothing is left to store a
/// token.
fn assert_wrapper_and_child_gone(home: &Path) {
    let pids = processes(home);
    assert_eq!(pids.len(), 2, "the wrapper and its child: {pids:?}");
    assert_all_gone(&pids);
    let waiting = std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(home.join("fake/verdict"));
    assert!(waiting.is_err(), "something still waits for the person");
    assert!(!home.join(".aws/sso/cache").exists(), "a token was stored");
}

/// A child of a killed wrapper is reaped by init, so this waits for that and
/// kills whatever is left before it fails.
fn assert_all_gone(pids: &[String]) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let left: Vec<&String> = pids.iter().filter(|pid| alive(pid)).collect();
        if left.is_empty() {
            return;
        }
        if std::time::Instant::now() > deadline {
            for pid in &left {
                let killed = std::process::Command::new("kill")
                    .args(["-9", pid])
                    .status();
                assert!(killed.is_ok());
            }
            panic!("processes survived the login: {left:?}");
        }
        std::thread::yield_now();
    }
}

/// Running, as opposed to gone or only waiting to be reaped.
fn alive(pid: &str) -> bool {
    let state = std::process::Command::new("ps")
        .args(["-o", "stat=", "-p", pid])
        .output()
        .expect("run ps");
    let state = String::from_utf8_lossy(&state.stdout);
    !state.trim().is_empty() && !state.trim().starts_with('Z')
}

#[tokio::test]
async fn a_wrappers_child_does_not_survive_a_cancel() {
    let Some(home) = isolated("a_wrappers_child_does_not_survive_a_cancel") else {
        return;
    };
    wrap(&home);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let login_id = start(&mut peer).await;

    peer.call(cancel_op("team")).await;

    assert_eq!(
        finished(&mut peer, &login_id).await,
        json!({"result": "cancelled"})
    );
    assert_wrapper_and_child_gone(&home);
}

#[tokio::test]
async fn a_wrappers_child_does_not_survive_a_disconnect() {
    let Some(home) = isolated("a_wrappers_child_does_not_survive_a_disconnect") else {
        return;
    };
    wrap(&home);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    start(&mut peer).await;
    let mut outcome = harness.server.sso_logins.watch_outcome();

    drop(peer);

    tokio::time::timeout(Duration::from_secs(20), outcome.wait_for(Option::is_some))
        .await
        .expect("the login ends")
        .expect("with an outcome");
    assert_wrapper_and_child_gone(&home);
}

#[tokio::test]
async fn a_wrappers_child_does_not_survive_the_codes_expiry() {
    let Some(home) = isolated("a_wrappers_child_does_not_survive_the_codes_expiry") else {
        return;
    };
    wrap(&home);
    let harness = daemon_with(Some(Duration::from_secs(3))).await;
    let mut peer = harness.full_peer().await;
    let login_id = start(&mut peer).await;

    assert_eq!(
        finished(&mut peer, &login_id).await,
        json!({"result": "expired"})
    );
    assert_wrapper_and_child_gone(&home);
}

#[tokio::test]
async fn a_wrappers_child_does_not_survive_a_refused_url() {
    let Some(home) = isolated("a_wrappers_child_does_not_survive_a_refused_url") else {
        return;
    };
    wrap(&home);
    std::fs::write(
        home.join("fake/url"),
        "https://evil.example/?user_code=ABCD-EFGH\n",
    )
    .expect("the URL the fake prints");
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = peer.call(start_op("team")).await;

    assert_eq!(reply["code"], "sso_login_failed", "{reply}");
    assert_wrapper_and_child_gone(&home);
}

#[tokio::test]
async fn a_wrappers_child_does_not_survive_shutdown() {
    let Some(home) = isolated("a_wrappers_child_does_not_survive_shutdown") else {
        return;
    };
    wrap(&home);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    start(&mut peer).await;

    let reports = harness
        .server
        .stop_connections(Duration::from_secs(10))
        .await;

    assert!(reports.is_empty(), "{reports:?}");
    assert_wrapper_and_child_gone(&home);
}

/// Stores a token and exits without showing a URL, as the CLI may when nobody
/// has to approve.
const NO_URL_AWS: &str = r#"#!/bin/sh
cache="$HOME/.aws/sso/cache"
mkdir -p "$cache"
echo '{"accessToken":"fake","expiresAt":"2999-01-01T00:00:00Z"}' >"$cache/@TOKEN_FILE@"
echo "Successfully logged into Start URL: https://fake-org.awsapps.com/start"
"#;

#[tokio::test]
async fn a_login_that_needs_no_url_is_signed_in() {
    let Some(home) = isolated("a_login_that_needs_no_url_is_signed_in") else {
        return;
    };
    install(&home, NO_URL_AWS);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = peer.call(start_op("team")).await;

    assert_eq!(reply["type"], "sso_login_signed_in", "{reply}");
    assert_eq!(
        login_rows(&harness).await,
        [
            "operator_sso_login_requested:success",
            "operator_sso_login_result:success"
        ]
    );
}

#[tokio::test]
async fn success_without_a_usable_token_is_a_failure() {
    let Some(home) = isolated("success_without_a_usable_token_is_a_failure") else {
        return;
    };
    install(
        &home,
        "#!/bin/sh\necho 'https://a.awsapps.com/?user_code=AB-CD'\nread -r v <\"$HOME/fake/verdict\"\nexit 0\n",
    );
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let login_id = start(&mut peer).await;

    answer(&home, "approve").await;

    let outcome = finished(&mut peer, &login_id).await;
    assert_eq!(outcome["result"], "failed", "{outcome}");
    let reason = outcome["reason"].as_str().expect("why");
    assert!(reason.contains("token"), "{outcome}");

    install(&home, "#!/bin/sh\nexit 0\n");
    let reply = peer.call(start_op("team")).await;
    assert_eq!(reply["code"], "sso_login_failed", "{reply}");
    let message = reply["message"].as_str().expect("why");
    assert!(message.contains("token"), "{reply}");
}

#[tokio::test]
async fn the_token_is_private_whatever_the_umask_is() {
    let Some(home) = isolated("the_token_is_private_whatever_the_umask_is") else {
        return;
    };
    // SAFETY: `umask` cannot fail, and this process runs this test alone.
    #[expect(unsafe_code, reason = "the test sets the daemon's own umask")]
    unsafe {
        libc::umask(0);
    }
    let mode = |path: &str| {
        let metadata = std::fs::metadata(home.join(path)).expect("metadata");
        metadata.permissions().mode() & 0o777
    };
    let token = format!(".aws/sso/cache/{TOKEN_FILE}");
    let token = token.as_str();
    install(&home, NO_URL_AWS);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    peer.call(start_op("team")).await;

    for directory in [".aws/sso", ".aws/sso/cache"] {
        assert_eq!(mode(directory), 0o700, "{directory}");
    }
    assert_eq!(mode(token), 0o600);

    std::fs::set_permissions(home.join(token), std::fs::Permissions::from_mode(0o644))
        .expect("widen the token");
    peer.call(start_op("team")).await;
    assert_eq!(mode(token), 0o600, "a token that already existed");

    // SAFETY: as above.
    #[expect(unsafe_code, reason = "the test reads the daemon's own umask back")]
    let daemons = unsafe { libc::umask(0) };
    assert_eq!(daemons, 0, "the daemon's umask is left alone");
}

const UNREACHABLE: &str = "may not be able to reach AWS, and a proxy is not supported";

#[tokio::test]
async fn a_cli_that_ends_without_a_url_says_the_server_may_not_reach_aws() {
    let Some(home) = isolated("a_cli_that_ends_without_a_url_says_the_server_may_not_reach_aws")
    else {
        return;
    };
    install(
        &home,
        "#!/bin/sh\necho 'Could not connect to the endpoint ABCD-EFGH' >&2\nexit 255\n",
    );
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = peer.call(start_op("team")).await;

    assert_eq!(reply["code"], "sso_login_failed", "{reply}");
    let message = reply["message"].as_str().expect("why");
    assert!(message.contains(UNREACHABLE), "{reply}");
    assert!(!message.contains("endpoint"), "{reply}");
    assert_hides_the_code(message);
}

#[tokio::test]
async fn a_url_that_never_comes_says_the_server_may_not_reach_aws() {
    let Some(home) = isolated("a_url_that_never_comes_says_the_server_may_not_reach_aws") else {
        return;
    };
    install(&home, SILENT_AWS);
    let harness = daemon_with(Some(Duration::from_secs(2))).await;
    let mut peer = harness.full_peer().await;

    let reply = peer.call(start_op("team")).await;

    let message = reply["message"].as_str().expect("why");
    assert!(message.contains(UNREACHABLE), "{reply}");
    assert_reaped(&home);
}

#[tokio::test]
async fn the_cli_has_thirty_seconds_to_show_a_url() {
    let Some(home) = isolated("the_cli_has_thirty_seconds_to_show_a_url") else {
        return;
    };
    install(&home, SILENT_AWS);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let started = std::time::Instant::now();

    let request = peer.send(start_op("team")).await;
    let reply = peer.answer_within(request, Duration::from_secs(45)).await;

    assert_eq!(reply["code"], "sso_login_failed", "{reply}");
    assert!(started.elapsed() >= Duration::from_secs(30), "{reply}");
    assert_reaped(&home);
}

#[tokio::test]
async fn no_login_starts_once_shutdown_began() {
    let Some(home) = isolated("no_login_starts_once_shutdown_began") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    harness
        .server
        .stop_connections(Duration::from_secs(10))
        .await;

    let reply = peer.call(start_op("team")).await;

    assert_eq!(reply["code"], "sso_login_failed", "{reply}");
    assert!(processes(&home).is_empty());
}

#[tokio::test]
async fn a_repeated_request_gets_one_result() {
    let Some(home) = isolated("a_repeated_request_gets_one_result") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let login_id = start(&mut peer).await;
    assert_eq!(start(&mut peer).await, login_id);

    answer(&home, "approve").await;
    finished(&mut peer, &login_id).await;

    for _ in 0..3 {
        let profiles = peer.call(json!({"op": "list_profiles"})).await;
        assert_eq!(profiles["type"], "profiles", "{profiles}");
    }
    assert_eq!(peer.unclaimed_frames(), 0, "a second result");
}

#[tokio::test]
async fn an_endpoint_in_the_aws_config_starts_nothing() {
    let Some(home) = isolated("an_endpoint_in_the_aws_config_starts_nothing") else {
        return;
    };
    let config = CONFIG.replacen(
        "region = us-east-1\n",
        "region = us-east-1\nendpoint_url = https://fake.invalid\n",
        1,
    );
    std::fs::write(home.join(".aws/config"), config).expect("the config");
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = peer.call(start_op("team")).await;

    assert_eq!(reply["code"], "invalid_profile", "{reply}");
    assert!(processes(&home).is_empty());
}

#[tokio::test]
async fn requests_for_one_session_share_a_login_and_both_get_the_result() {
    let Some(home) = isolated("requests_for_one_session_share_a_login_and_both_get_the_result")
    else {
        return;
    };
    let harness = daemon().await;
    let mut first = harness.full_peer().await;
    let mut second = harness.full_peer().await;
    let mut leaver = harness.full_peer().await;

    let login_id = start(&mut first).await;
    // Another auth profile of the same SSO session joins it.
    let joined = second.call(start_op("other")).await;
    assert_eq!(joined["login_id"], login_id.as_str(), "{joined}");
    assert_eq!(joined["verification_url"], URL, "{joined}");
    assert_eq!(start(&mut leaver).await, login_id);
    drop(leaver);
    assert_eq!(processes(&home).len(), 1);

    answer(&home, "approve").await;

    for peer in [&mut first, &mut second] {
        assert_eq!(
            finished(peer, &login_id).await,
            json!({"result": "signed_in"})
        );
    }
    assert_reaped(&home);
}

#[tokio::test]
async fn the_last_waiting_connection_ending_stops_the_cli() {
    let Some(home) = isolated("the_last_waiting_connection_ending_stops_the_cli") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    start(&mut peer).await;
    let mut outcome = harness.server.sso_logins.watch_outcome();

    drop(peer);

    let outcome = tokio::time::timeout(Duration::from_secs(20), outcome.wait_for(Option::is_some))
        .await
        .expect("the login ends")
        .expect("with an outcome")
        .clone();
    assert_eq!(outcome, Some(SsoLoginOutcome::Cancelled));
    assert_reaped(&home);
}

#[tokio::test]
async fn shutdown_stops_the_cli_before_it_returns() {
    let Some(home) = isolated("shutdown_stops_the_cli_before_it_returns") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    start(&mut peer).await;

    let reports = harness
        .server
        .stop_connections(Duration::from_secs(10))
        .await;

    assert!(reports.is_empty(), "{reports:?}");
    assert_reaped(&home);
    assert_eq!(
        login_rows(&harness).await,
        [
            "operator_sso_login_requested:success",
            "operator_sso_login_result:failure"
        ]
    );
}

#[tokio::test]
async fn a_server_without_the_aws_cli_says_so() {
    let Some(home) = isolated_with("a_server_without_the_aws_cli_says_so", false, &[]) else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = peer.call(start_op("team")).await;

    assert_eq!(reply["code"], "aws_cli_missing", "{reply}");
    assert!(processes(&home).is_empty());
}

#[tokio::test]
async fn a_url_that_is_not_aws_is_never_handed_out() {
    let Some(home) = isolated("a_url_that_is_not_aws_is_never_handed_out") else {
        return;
    };
    std::fs::write(
        home.join("fake/url"),
        "https://evil.example/?user_code=ABCD-EFGH\n",
    )
    .expect("the URL the fake prints");
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = peer.call(start_op("team")).await;

    assert_eq!(reply["code"], "sso_login_failed", "{reply}");
    assert_hides_the_code(&reply.to_string());
    assert!(!reply.to_string().contains("evil"), "{reply}");
    assert_reaped(&home);
    assert_eq!(login_rows(&harness).await.len(), 2);
}

#[tokio::test]
async fn nothing_starts_when_the_request_cannot_be_audited() {
    let Some(home) = isolated("nothing_starts_when_the_request_cannot_be_audited") else {
        return;
    };
    let harness = daemon().await;
    dbflux_storage::test_support::execute_batch_at(
        &harness.audit_path(),
        "CREATE TRIGGER block_row BEFORE INSERT ON aud_audit_events \
         WHEN NEW.action = 'operator_sso_login_requested' \
         BEGIN SELECT RAISE(ABORT, 'the audit table refuses this row'); END;",
    )
    .expect("block the audit rows");
    let mut peer = harness.full_peer().await;

    let reply = peer.call(start_op("team")).await;

    assert_eq!(reply["code"], "audit_unavailable", "{reply}");
    assert!(processes(&home).is_empty());
}

#[tokio::test]
async fn a_peer_that_did_not_declare_the_capabilities_starts_nothing() {
    let Some(home) = isolated("a_peer_that_did_not_declare_the_capabilities_starts_nothing") else {
        return;
    };
    let harness = daemon().await;

    for capabilities in [["push_events"], ["sso_login"]] {
        let mut peer = harness.peer(&capabilities).await;
        let reply = peer.call(start_op("team")).await;
        assert_eq!(reply["code"], "not_supported", "{reply}");
    }
    let mut peer = harness.peer(&[]).await;
    let reply = peer.call(cancel_op("team")).await;
    assert_eq!(reply["code"], "not_supported", "{reply}");
    assert!(processes(&home).is_empty());
}

#[tokio::test]
async fn a_profile_added_to_the_aws_config_can_be_signed_in_without_a_restart() {
    let Some(home) =
        isolated("a_profile_added_to_the_aws_config_can_be_signed_in_without_a_restart")
    else {
        return;
    };
    install(&home, NO_URL_AWS);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let added = CONFIG.replacen("[profile team]", "[profile added]", 1);
    std::fs::write(home.join(".aws/config"), added).expect("the new config");

    let reply = peer.call(start_op("added")).await;

    assert_eq!(reply["type"], "sso_login_signed_in", "{reply}");
}

#[tokio::test]
async fn an_unlisted_profile_or_a_refused_environment_starts_nothing() {
    let Some(home) = isolated_with(
        "an_unlisted_profile_or_a_refused_environment_starts_nothing",
        true,
        &[("AWS_ENDPOINT_URL_SSO_OIDC", "https://fake.invalid")],
    ) else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let unknown = peer.call(start_op("--debug")).await;
    assert_eq!(unknown["code"], "unknown_profile", "{unknown}");
    let refused = peer.call(start_op("team")).await;
    assert_eq!(refused["code"], "invalid_profile", "{refused}");
    assert!(processes(&home).is_empty());
}

#[tokio::test]
async fn a_connection_cancels_only_by_the_profiles_it_asked_with() {
    let Some(home) = isolated("a_connection_cancels_only_by_the_profiles_it_asked_with") else {
        return;
    };
    let harness = daemon().await;
    let mut first = harness.full_peer().await;
    let mut second = harness.full_peer().await;
    let login_id = start(&mut first).await;
    let joined = second.call(start_op("other")).await;
    assert_eq!(joined["login_id"], login_id.as_str(), "{joined}");

    for (peer, others) in [(&mut first, "other"), (&mut second, "team")] {
        let refused = peer.call(cancel_op(others)).await;
        assert_eq!(refused["code"], "object_not_found", "{refused}");
    }
    assert_eq!(processes(&home).len(), 1);
    let reply = second.call(cancel_op("other")).await;

    assert_eq!(reply["type"], "sso_login_cancelled", "{reply}");
    for peer in [&mut first, &mut second] {
        assert_eq!(
            finished(peer, &login_id).await,
            json!({"result": "cancelled"})
        );
    }
}

#[tokio::test]
async fn a_disconnect_leaves_the_login_before_it_waits_for_a_driver() {
    let Some(home) = isolated("a_disconnect_leaves_the_login_before_it_waits_for_a_driver") else {
        return;
    };
    let (running, is_running) = std::sync::mpsc::channel();
    let (finish, finished_statement) = std::sync::mpsc::channel::<()>();
    let finished_statement = std::sync::Mutex::new(finished_statement);
    let (release_cancel, cancel_gate) = std::sync::mpsc::channel();
    let mut database = FakeDatabase::new().with_executor(move |_| {
        running.send(()).expect("the test listens");
        let released = finished_statement
            .lock()
            .expect("the gate")
            .recv_timeout(Duration::from_secs(30));
        assert!(released.is_ok(), "the statement was never released");
        Ok(dbflux_core::QueryResult::empty())
    });
    database.cancel_gate = Some(std::sync::Mutex::new(cancel_gate));
    let harness = daemon_over(database, None).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    peer.send(super::harness::execute_op(&session, "SELECT 1"))
        .await;
    tokio::task::spawn_blocking(move || is_running.recv_timeout(Duration::from_secs(10)))
        .await
        .expect("the wait ran")
        .expect("the statement runs");
    start(&mut peer).await;
    let mut outcome = harness.server.sso_logins.watch_outcome();

    drop(peer);

    let ended = tokio::time::timeout(Duration::from_secs(10), outcome.wait_for(Option::is_some))
        .await
        .map(|outcome| outcome.expect("with an outcome").clone());
    release_cancel.send(()).expect("release the cancel");
    finish.send(()).expect("release the statement");
    assert_eq!(
        ended.expect("the login ends while the driver's cancel runs"),
        Some(SsoLoginOutcome::Cancelled)
    );
    assert_reaped(&home);
}

/// Records each CLI, and marks one that started while an earlier one ran.
const ONE_AT_A_TIME: &str = r#"#!/bin/sh
for pid in $(cat "$HOME/fake/pids" 2>/dev/null); do
    if kill -0 "$pid" 2>/dev/null; then echo "$pid" >>"$HOME/fake/overlap"; fi
done
exec "$HOME/bin/real-aws" "$@"
"#;

fn mark_overlaps(home: &Path) {
    std::fs::rename(home.join("bin/aws"), home.join("bin/real-aws")).expect("rename the fake");
    install(home, ONE_AT_A_TIME);
}

/// Keeps the next CLI that is stopped alive until the gate is opened again.
fn hold_stops(harness: &Harness) {
    harness
        .server
        .sso_logins
        .stop_gate
        .closed
        .send_replace(true);
}

/// Waits until `count` CLIs in all have reached the point of being stopped.
async fn stops_are_held(harness: &Harness, count: usize) {
    let mut held = harness.server.sso_logins.stop_gate.held.subscribe();
    tokio::time::timeout(
        Duration::from_secs(20),
        held.wait_for(|held| *held >= count),
    )
    .await
    .expect("the CLI is about to be stopped")
    .expect("the gate");
}

fn open_stops(harness: &Harness) {
    harness
        .server
        .sso_logins
        .stop_gate
        .closed
        .send_replace(false);
}

#[tokio::test]
async fn a_request_waits_for_a_cancelled_login_to_be_reaped() {
    let Some(home) = isolated("a_request_waits_for_a_cancelled_login_to_be_reaped") else {
        return;
    };
    mark_overlaps(&home);
    let harness = daemon().await;
    let mut first = harness.full_peer().await;
    let mut second = harness.full_peer().await;
    let old = start(&mut first).await;
    hold_stops(&harness);
    first.call(cancel_op("team")).await;
    stops_are_held(&harness, 1).await;

    let request = second.send(start_op("team")).await;
    // Answered after the start was read, so the request is in by now.
    second.call(json!({"op": "list_profiles"})).await;
    open_stops(&harness);
    let reply = second.answer(request).await;

    assert_eq!(reply["type"], "sso_login_started", "{reply}");
    assert_ne!(reply["login_id"], old.as_str(), "{reply}");
    assert_eq!(processes(&home).len(), 2);
    assert!(!home.join("fake/overlap").exists(), "two CLIs ran at once");
}

/// The wait for the old CLI counts against the time there is for the address,
/// and neither a cancelled nor an expired login is ever joined.
#[tokio::test]
async fn a_login_that_does_not_end_in_time_is_neither_joined_nor_doubled() {
    let Some(home) = isolated("a_login_that_does_not_end_in_time_is_neither_joined_nor_doubled")
    else {
        return;
    };
    // The code's lifetime bounds the wait too, so this does not take 30 s.
    let harness = daemon_with(Some(Duration::from_secs(3))).await;
    let mut first = harness.full_peer().await;
    let mut second = harness.full_peer().await;

    for (round, cancelled) in [(1, true), (2, false)] {
        hold_stops(&harness);
        start(&mut first).await;
        if cancelled {
            first.call(cancel_op("team")).await;
        }
        stops_are_held(&harness, round).await;

        let reply = second.call(start_op("team")).await;

        assert_eq!(reply["code"], "sso_login_failed", "{reply}");
        let message = reply["message"].as_str().expect("why");
        assert!(message.contains("has not ended"), "{reply}");
        assert_eq!(processes(&home).len(), round);
        open_stops(&harness);
        first.next_event().await;
    }
}

fn refuse_result_rows(harness: &Harness) {
    dbflux_storage::test_support::execute_batch_at(
        &harness.audit_path(),
        "CREATE TRIGGER block_row BEFORE INSERT ON aud_audit_events \
         WHEN NEW.action = 'operator_sso_login_result' \
         BEGIN SELECT RAISE(ABORT, 'the audit table refuses this row'); END;",
    )
    .expect("block the audit rows");
}

fn assert_not_audited(frame: &Value) {
    let notice = frame["audit_unavailable"].as_str().unwrap_or_default();
    assert!(notice.contains("not in the audit trail"), "{frame}");
    assert_hides_the_code(notice);
}

#[tokio::test]
async fn a_login_whose_result_is_not_audited_says_so_and_stays_signed_in() {
    let Some(home) = isolated("a_login_whose_result_is_not_audited_says_so_and_stays_signed_in")
    else {
        return;
    };
    let harness = daemon().await;
    refuse_result_rows(&harness);
    let mut first = harness.full_peer().await;
    let mut second = harness.full_peer().await;
    let login_id = start(&mut first).await;
    assert_eq!(start(&mut second).await, login_id);

    answer(&home, "approve").await;

    for peer in [&mut first, &mut second] {
        let event = peer.next_event().await;
        assert_eq!(event["outcome"], json!({"result": "signed_in"}), "{event}");
        assert_not_audited(&event);
    }

    install(&home, NO_URL_AWS);
    let reply = first.call(start_op("team")).await;
    assert_eq!(reply["type"], "sso_login_signed_in", "{reply}");
    assert_not_audited(&reply);
    assert_eq!(
        login_rows(&harness).await,
        [
            "operator_sso_login_requested:success",
            "operator_sso_login_requested:success",
            "operator_sso_login_requested:success"
        ]
    );
}
