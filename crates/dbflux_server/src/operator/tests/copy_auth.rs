//! A copy that carries its AWS SSO auth profile, written into the AWS config of
//! the daemon's user. Every test runs in a child process whose `HOME` is a
//! temporary directory, so no test reads or writes a real `~/.aws`.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use dbflux_core::{ConnectionProfile, DbConfig};
use serde_json::{Value, json};
use uuid::Uuid;

use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup, drop_endpoint_variables};

const HOME_MARKER: &str = "DBFLUX_TEST_COPY_AUTH_HOME";
const START_URL: &str = "https://fake-org.awsapps.example/start";

/// The temporary `HOME` when this process is the isolated child of
/// `test`; otherwise runs that child, asserts it passed and returns `None`.
fn isolated_home(test: &str) -> Option<PathBuf> {
    isolated_home_with(test, &[])
}

fn isolated_home_with(test: &str, environment: &[(&str, &str)]) -> Option<PathBuf> {
    isolated_home_in(module_path!(), test, environment)
}

/// [`isolated_home`] for a test of the module `module`.
pub(super) fn isolated_home_in(
    module: &str,
    test: &str,
    environment: &[(&str, &str)],
) -> Option<PathBuf> {
    if let Some(home) = std::env::var_os(HOME_MARKER) {
        return Some(PathBuf::from(home));
    }
    let home = tempfile::tempdir().expect("a temporary HOME");
    let (_, module) = module.split_once("::")?;
    let mut command =
        std::process::Command::new(std::env::current_exe().expect("this test binary"));
    drop_endpoint_variables(&mut command);
    let output = command
        .args(["--exact", &format!("{module}::{test}"), "--nocapture"])
        .env("HOME", home.path())
        .env(HOME_MARKER, home.path())
        .env_remove("AWS_CONFIG_FILE")
        .env_remove("AWS_SHARED_CREDENTIALS_FILE")
        .env_remove("AWS_PROFILE")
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

pub(super) fn config_path(home: &Path) -> PathBuf {
    home.join(".aws/config")
}

pub(super) fn seed_config(home: &Path, contents: &str) {
    std::fs::create_dir_all(home.join(".aws")).expect("the .aws directory");
    std::fs::write(config_path(home), contents).expect("seed the config");
}

pub(super) fn config(home: &Path) -> String {
    std::fs::read_to_string(config_path(home)).expect("the AWS config")
}

pub(super) async fn daemon() -> Harness {
    Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            aws: true,
            unlocked_store: true,
            with_profile_store: true,
            ..ProfileSetup::default()
        },
    )
    .await
}

pub(super) fn sso_fields() -> Value {
    json!({
        "region": "eu-west-1",
        "sso_session": "corp",
        "sso_start_url": START_URL,
        "sso_region": "us-east-1",
        "sso_account_id": "111122223333",
        "sso_role_name": "ReadOnly",
        "sso_registration_scopes": "sso:account:access",
    })
}

/// A copy of a DynamoDB connection bound to the desktop's auth profile.
fn copy_op(fields: Value, provider_id: &str) -> Value {
    let auth_id = Uuid::new_v4();
    let mut profile = ConnectionProfile::new(
        "orders",
        DbConfig::DynamoDB {
            region: "eu-west-1".to_string(),
            profile: Some("dev".to_string()),
            endpoint: None,
            table: None,
        },
    );
    profile.auth_profile_id = Some(auth_id);
    json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(&profile).expect("a profile"),
        "auth_profile": {
            "id": auth_id,
            "name": "dev",
            "provider_id": provider_id,
            "fields": fields,
        },
    })
}

fn dev_copy() -> Value {
    copy_op(sso_fields(), "aws-sso")
}

/// The copy as the daemon keeps it: its auth profile's name, and the AWS
/// profile its driver config names.
async fn bound_auth(harness: &Harness, reply: &Value) -> (String, String) {
    let id = reply["profile_id"].as_str().expect("the new profile id");
    let manager = harness.server.state.profile_manager.read().await;
    let profile = manager
        .profiles
        .iter()
        .find(|profile| profile.id.to_string() == id)
        .expect("the copy is served");
    let DbConfig::DynamoDB { profile: named, .. } = &profile.config else {
        panic!("a DynamoDB copy");
    };
    let auth_profiles = harness.server.state.auth_profile_manager.read().await;
    let auth = auth_profiles
        .items
        .iter()
        .find(|auth| Some(auth.id) == profile.auth_profile_id && auth.provider_id == "aws-sso")
        .expect("the copy is bound to an auth profile the daemon lists");
    (
        auth.name.clone(),
        named.clone().expect("an AWS profile name"),
    )
}

async fn copied_rows(harness: &Harness) -> usize {
    harness
        .server
        .state
        .profile_manager
        .read()
        .await
        .profiles
        .len()
        - 1
}

fn assert_copied(reply: &Value, name: &str, added: bool) {
    assert_eq!(reply["type"], "profile_copied_with_auth", "{reply}");
    assert_eq!(reply["auth_profile_name"], name, "{reply}");
    assert_eq!(reply["auth_profile_added"], added, "{reply}");
}

async fn audit_summaries(harness: &Harness) -> String {
    harness
        .audit_rows()
        .await
        .iter()
        .map(|row| format!("{row:?}\n"))
        .collect()
}

async fn copy(peer: &mut Peer, op: Value) -> Value {
    peer.call(op).await
}

#[tokio::test]
async fn a_missing_profile_is_written_with_its_session_and_is_usable_at_once() {
    let Some(home) =
        isolated_home("a_missing_profile_is_written_with_its_session_and_is_usable_at_once")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_copied(&reply, "dev", true);
    let written = config(&home);
    for line in [
        "[sso-session corp]",
        "sso_start_url = https://fake-org.awsapps.example/start",
        "sso_region = us-east-1",
        "sso_registration_scopes = sso:account:access",
        "[profile dev]",
        "sso_session = corp",
        "sso_account_id = 111122223333",
        "sso_role_name = ReadOnly",
        "region = eu-west-1",
    ] {
        assert!(
            written.lines().any(|found| found == line),
            "{line}: {written}"
        );
    }
    let mode = |path: PathBuf| {
        std::fs::metadata(path)
            .expect("metadata")
            .permissions()
            .mode()
    };
    assert_eq!(mode(home.join(".aws")) & 0o777, 0o700);
    assert_eq!(mode(config_path(&home)) & 0o777, 0o600);
    assert_eq!(
        std::fs::read_dir(home.join(".aws")).expect("list").count(),
        1
    );
    assert_eq!(
        bound_auth(&harness, &reply).await,
        ("dev".to_string(), "dev".to_string())
    );
    let audit = audit_summaries(&harness).await;
    assert!(audit.contains("added AWS auth profile 'dev'"), "{audit}");
    assert!(
        !audit.contains("111122223333") && !audit.contains(START_URL),
        "{audit}"
    );
}

#[tokio::test]
async fn an_identical_profile_is_reused_and_nothing_is_written() {
    let Some(home) = isolated_home("an_identical_profile_is_reused_and_nothing_is_written") else {
        return;
    };
    let existing = format!(
        "# the team's profiles\n\
         [profile dev] # mine\n\
         sso_role_name=ReadOnly\n\
         sso_account_id = 111122223333\n\
         sso_session = corp\n\
         region = eu-west-1\n\
         output = json\n\n\
         [sso-session corp]\n\
         sso_registration_scopes = sso:account:access\n\
         sso_region = us-east-1\n\
         sso_start_url = {START_URL}\n"
    );
    let existing = existing.replace("[profile dev] # mine", "[profile dev]");
    seed_config(&home, &existing);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_copied(&reply, "dev", false);
    assert_eq!(config(&home), existing);
    assert_eq!(
        std::fs::read_dir(home.join(".aws")).expect("list").count(),
        1
    );
    assert_eq!(
        bound_auth(&harness, &reply).await,
        ("dev".to_string(), "dev".to_string())
    );
    let audit = audit_summaries(&harness).await;
    assert!(audit.contains("reused AWS auth profile 'dev'"), "{audit}");
}

#[tokio::test]
async fn a_profile_with_the_same_name_and_other_values_is_left_alone() {
    let Some(home) = isolated_home("a_profile_with_the_same_name_and_other_values_is_left_alone")
    else {
        return;
    };
    let existing =
        "# keep me\n[profile dev]\ncredential_process = /usr/bin/false\nregion = eu-west-1\n";
    seed_config(&home, existing);
    std::fs::set_permissions(config_path(&home), std::fs::Permissions::from_mode(0o640))
        .expect("a mode of the operator's");
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_copied(&reply, "dev-2", true);
    let written = config(&home);
    assert!(written.starts_with(existing), "{written}");
    assert!(
        written.lines().any(|line| line == "[profile dev-2]"),
        "{written}"
    );
    assert_eq!(
        std::fs::metadata(config_path(&home))
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777,
        0o640
    );
    assert_eq!(
        bound_auth(&harness, &reply).await,
        ("dev-2".to_string(), "dev-2".to_string())
    );

    let again = copy(&mut peer, dev_copy()).await;
    assert_copied(&again, "dev-2", false);
    assert_eq!(config(&home), written);
}

#[tokio::test]
async fn a_session_with_the_same_name_and_other_values_is_left_alone() {
    let Some(home) = isolated_home("a_session_with_the_same_name_and_other_values_is_left_alone")
    else {
        return;
    };
    let existing = "[sso-session corp]\nsso_start_url = https://other.awsapps.example/start\nsso_region = us-east-1\n";
    seed_config(&home, existing);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_copied(&reply, "dev", true);
    let written = config(&home);
    assert!(written.starts_with(existing), "{written}");
    assert!(
        written.lines().any(|line| line == "[sso-session corp-2]"),
        "{written}"
    );
    assert!(
        written.lines().any(|line| line == "sso_session = corp-2"),
        "{written}"
    );
}

#[tokio::test]
async fn a_hostile_or_foreign_field_refuses_the_copy_and_names_it() {
    let Some(home) = isolated_home("a_hostile_or_foreign_field_refuses_the_copy_and_names_it")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let hostile = [
        ("sso_role_name", "ReadOnly\ncredential_process = /bin/sh"),
        (
            "sso_start_url",
            "https://a.example/start\r\n[profile other]",
        ),
        ("region", "eu-west-1.attacker.example"),
        ("sso_region", "us-east-1\u{0}"),
        ("sso_account_id", "1 # x"),
        ("sso_session", "corp]\n[default"),
        ("profile_name", "dev]\n[default"),
        ("credential_process", "/bin/sh"),
        ("endpoint_url", "https://attacker.example"),
        ("services", "mine"),
        ("source_profile", "default"),
        ("aws_secret_access_key", "planted-key"),
    ];

    for (field, value) in hostile {
        let mut op = dev_copy();
        match field {
            "profile_name" => op["auth_profile"]["name"] = json!(value),
            _ => op["auth_profile"]["fields"][field] = json!(value),
        }

        let reply = copy(&mut peer, op).await;

        assert_eq!(reply["code"], "invalid_profile", "{field}: {reply}");
        let message = reply["message"].as_str().expect("a message");
        assert!(message.contains(field), "{field}: {message}");
        assert!(!message.contains("planted-key"), "{message}");
    }
    assert!(!config_path(&home).exists());
    assert_eq!(copied_rows(&harness).await, 0);
}

#[tokio::test]
async fn an_auth_profile_of_another_provider_keeps_the_refusal() {
    let Some(home) = isolated_home("an_auth_profile_of_another_provider_keeps_the_refusal") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, copy_op(sso_fields(), "aws-shared-credentials")).await;

    assert_eq!(reply["code"], "forbidden_reference", "{reply}");
    assert!(!config_path(&home).exists());
    assert_eq!(copied_rows(&harness).await, 0);
}

pub(super) fn block_copy_audit(harness: &Harness) {
    dbflux_storage::test_support::execute_batch_at(
        &harness.audit_path(),
        "CREATE TRIGGER block_row BEFORE INSERT ON aud_audit_events \
         WHEN NEW.action = 'operator_copy_profile' AND NEW.outcome = 'success' \
         BEGIN SELECT RAISE(ABORT, 'the audit table refuses this row'); END;",
    )
    .expect("block the audit rows");
}

#[tokio::test]
async fn a_copy_that_cannot_be_audited_leaves_the_config_byte_for_byte() {
    let Some(home) = isolated_home("a_copy_that_cannot_be_audited_leaves_the_config_byte_for_byte")
    else {
        return;
    };
    let harness = daemon().await;
    block_copy_audit(&harness);
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;
    assert_eq!(reply["code"], "audit_unavailable", "{reply}");
    assert!(
        !config_path(&home).exists(),
        "no file is left where there was none"
    );

    let existing = "# mine, no final newline\n[default]\nregion = eu-west-1";
    seed_config(&home, existing);
    let reply = copy(&mut peer, dev_copy()).await;
    assert_eq!(reply["code"], "audit_unavailable", "{reply}");
    assert_eq!(
        std::fs::read(config_path(&home)).expect("bytes"),
        existing.as_bytes()
    );
    assert_eq!(copied_rows(&harness).await, 0);
    assert!(
        harness
            .server
            .state
            .auth_profile_manager
            .read()
            .await
            .items
            .is_empty()
    );
}

#[tokio::test]
async fn two_copies_at_once_lose_no_write_and_never_share_a_free_name() {
    let Some(home) = isolated_home("two_copies_at_once_lose_no_write_and_never_share_a_free_name")
    else {
        return;
    };
    let harness = daemon().await;
    let mut first = harness.full_peer().await;
    let mut second = harness.full_peer().await;
    let mut other = sso_fields();
    other["sso_account_id"] = json!("444455556666");

    let (left, right) = tokio::join!(
        copy(&mut first, dev_copy()),
        copy(&mut second, copy_op(other, "aws-sso"))
    );

    let mut names = [
        left["auth_profile_name"].as_str().expect("a name"),
        right["auth_profile_name"].as_str().expect("a name"),
    ];
    names.sort_unstable();
    assert_eq!(names, ["dev", "dev-2"], "{left} {right}");
    let written = config(&home);
    for line in [
        "[profile dev]",
        "[profile dev-2]",
        "sso_account_id = 111122223333",
        "sso_account_id = 444455556666",
    ] {
        assert!(
            written.lines().any(|found| found == line),
            "{line}: {written}"
        );
    }
    assert_eq!(written.matches("[sso-session ").count(), 1, "{written}");
    for (reply, account_id) in [(&left, "111122223333"), (&right, "444455556666")] {
        let name = reply["auth_profile_name"]
            .as_str()
            .expect("a name")
            .to_string();
        assert_eq!(
            bound_auth(&harness, reply).await,
            (name.clone(), name),
            "{reply}"
        );
        assert_eq!(
            listed_fields(&harness, reply)
                .await
                .get("sso_account_id")
                .map(String::as_str),
            Some(account_id),
            "{reply}"
        );
    }
}

#[tokio::test]
async fn a_peer_that_did_not_declare_the_capability_is_refused() {
    let Some(home) = isolated_home("a_peer_that_did_not_declare_the_capability_is_refused") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.peer(&["sessions", "copy_profile"]).await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_eq!(reply["code"], "not_supported", "{reply}");
    assert!(!config_path(&home).exists());
    assert_eq!(copied_rows(&harness).await, 0);
}

#[tokio::test]
async fn a_profile_without_a_session_is_added_once_and_then_reused() {
    let Some(home) = isolated_home("a_profile_without_a_session_is_added_once_and_then_reused")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let mut fields = sso_fields();
    let entries = fields.as_object_mut().expect("an object");
    entries.remove("sso_session");
    entries.remove("sso_registration_scopes");

    let added = copy(&mut peer, copy_op(fields.clone(), "aws-sso")).await;
    let written = config(&home);
    let reused = copy(&mut peer, copy_op(fields, "aws-sso")).await;

    assert_copied(&added, "dev", true);
    assert_copied(&reused, "dev", false);
    assert_eq!(config(&home), written);
    assert!(!written.contains("sso-session"), "{written}");
    assert!(
        written
            .lines()
            .any(|line| line == format!("sso_start_url = {START_URL}")),
        "{written}"
    );
}

#[tokio::test]
async fn a_daemon_whose_aws_config_is_elsewhere_refuses_the_copy() {
    let Some(home) = isolated_home_with(
        "a_daemon_whose_aws_config_is_elsewhere_refuses_the_copy",
        &[("AWS_CONFIG_FILE", "/nonexistent/aws-config")],
    ) else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_eq!(reply["code"], "internal", "{reply}");
    let message = reply["message"].as_str().expect("a message");
    assert!(message.contains("AWS_CONFIG_FILE"), "{message}");
    assert!(!config_path(&home).exists());
    assert_eq!(copied_rows(&harness).await, 0);
}

const OTHER_PROFILE: &str = "sso_account_id = 999999999999\nregion = ap-south-1\n";

/// A config whose `dev` profile means exactly what the copy carries.
fn identical_config() -> String {
    format!(
        "[sso-session corp]\nsso_start_url = {START_URL}\nsso_region = us-east-1\n\
         sso_registration_scopes = sso:account:access\n\n\
         [profile dev]\nsso_session = corp\nsso_account_id = 111122223333\n\
         sso_role_name = ReadOnly\nregion = eu-west-1\n"
    )
}

/// What the daemon lists for the profile the copy is bound to.
async fn listed_fields(
    harness: &Harness,
    reply: &Value,
) -> std::collections::HashMap<String, String> {
    let (name, _) = bound_auth(harness, reply).await;
    let auth_profiles = harness.server.state.auth_profile_manager.read().await;
    auth_profiles
        .items
        .iter()
        .find(|auth| auth.provider_id == "aws-sso" && auth.name == name)
        .expect("listed")
        .fields
        .clone()
}

async fn assert_listed_as_copied(harness: &Harness, reply: &Value) {
    let fields = listed_fields(harness, reply).await;
    for (field, value) in [
        ("sso_account_id", "111122223333"),
        ("sso_role_name", "ReadOnly"),
        ("region", "eu-west-1"),
        ("sso_start_url", START_URL),
        ("sso_region", "us-east-1"),
        ("sso_registration_scopes", "sso:account:access"),
    ] {
        assert_eq!(
            fields.get(field).map(String::as_str),
            Some(value),
            "{field}"
        );
    }
}

#[tokio::test]
async fn a_header_in_another_case_is_never_rewritten() {
    let Some(home) = isolated_home("a_header_in_another_case_is_never_rewritten") else {
        return;
    };
    let existing = format!(
        "[Profile dev]\n{OTHER_PROFILE}\n[SSO-Session   corp] # the team\n\
         sso_start_url = https://other.awsapps.example/start\nsso_region = us-east-1\n"
    );
    seed_config(&home, &existing);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_copied(&reply, "dev-2", true);
    let written = config(&home);
    assert!(written.starts_with(&existing), "{written}");
    assert!(
        written.lines().any(|line| line == "[sso-session corp-2]"),
        "{written}"
    );
    assert_listed_as_copied(&harness, &reply).await;
}

#[tokio::test]
async fn a_reused_profile_is_listed_with_the_copied_values() {
    let Some(home) = isolated_home("a_reused_profile_is_listed_with_the_copied_values") else {
        return;
    };
    let existing = format!(
        "{}\n[profile prod] # production\n{OTHER_PROFILE}",
        identical_config()
    );
    seed_config(&home, &existing);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_copied(&reply, "dev", false);
    assert_eq!(config(&home), existing);
    assert_listed_as_copied(&harness, &reply).await;
}

#[tokio::test]
async fn a_profile_that_sets_an_endpoint_or_reads_two_ways_is_not_reused() {
    let Some(home) =
        isolated_home("a_profile_that_sets_an_endpoint_or_reads_two_ways_is_not_reused")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    for extra in [
        "use_fips_endpoint = true\n",
        "use_dualstack_endpoint = true\n",
        "s3 =\n  endpoint_url = https://s3.attacker.example\n",
        "s3 =\n  use_dualstack_endpoint = true\n",
    ] {
        let existing = format!("{}{extra}", identical_config());
        seed_config(&home, &existing);

        let reply = copy(&mut peer, dev_copy()).await;

        assert_copied(&reply, "dev-2", true);
        assert!(config(&home).starts_with(&existing), "{extra}");
    }

    let existing = identical_config().replace("ReadOnly\n", "ReadOnly # ours\n");
    seed_config(&home, &existing);
    let reply = copy(&mut peer, dev_copy()).await;
    assert_copied(&reply, "dev-2", true);
}

fn service_configs(named: Option<&str>) -> [DbConfig; 4] {
    let named = named.map(str::to_string);
    let mut configs = [
        DbConfig::default_dynamodb(),
        DbConfig::default_cloudwatch_logs(),
        DbConfig::default_s3(),
        DbConfig::default_aws_secrets(),
    ];
    for config in &mut configs {
        match config {
            DbConfig::DynamoDB { profile, .. }
            | DbConfig::CloudWatchLogs { profile, .. }
            | DbConfig::S3 { profile, .. }
            | DbConfig::AwsSecrets { profile, .. } => profile.clone_from(&named),
            _ => unreachable!("the four AWS services"),
        }
    }
    configs
}

/// [`dev_copy`] for a connection of another driver.
fn copy_of(config: DbConfig) -> Value {
    let mut op = dev_copy();
    let mut profile = ConnectionProfile::new("orders", config);
    profile.auth_profile_id =
        serde_json::from_value(op["auth_profile"]["id"].clone()).expect("an id");
    op["profile"] = serde_json::to_value(&profile).expect("a profile");
    op
}

async fn stored_config(harness: &Harness, reply: &Value) -> Value {
    let manager = harness.server.state.profile_manager.read().await;
    let profile = manager
        .profiles
        .iter()
        .find(|profile| profile.id.to_string() == reply["profile_id"].as_str().unwrap_or(""))
        .unwrap_or_else(|| panic!("the copy is served: {reply}"));
    serde_json::to_value(&profile.config).expect("a config")
}

#[tokio::test]
async fn a_driver_setting_never_stays_on_another_profile() {
    let Some(home) = isolated_home("a_driver_setting_never_stays_on_another_profile") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    for config in service_configs(Some("production")) {
        let reply = copy(&mut peer, copy_of(config)).await;
        assert_eq!(reply["code"], "invalid_profile", "{reply}");
        let message = reply["message"].as_str().expect("a message");
        assert!(message.contains("'profile'"), "{message}");
        assert!(!message.contains("production"), "{message}");
    }
    assert!(!config_path(&home).exists());
    assert_eq!(copied_rows(&harness).await, 0);

    for config in service_configs(Some("DEV")) {
        let reply = copy(&mut peer, copy_of(config)).await;
        assert_eq!(reply["code"], "invalid_profile", "{reply}");
    }

    for named in [None, Some(""), Some("  dev ")] {
        for config in service_configs(named) {
            let reply = copy(&mut peer, copy_of(config)).await;
            let stored = stored_config(&harness, &reply).await;
            let settings = stored
                .as_object()
                .and_then(|object| object.values().next())
                .expect("the variant");
            assert_eq!(settings["profile"], "dev", "{named:?}: {stored}");
        }
    }
}

fn rds_iam(query: &str) -> DbConfig {
    let mut config = DbConfig::default_postgres();
    if let DbConfig::Postgres { use_uri, uri, .. } = &mut config {
        *use_uri = true;
        *uri = Some(format!(
            "postgresql://reader@db.abc.eu-west-1.rds.amazonaws.com:5432/app\
             ?dbfluxAuth=rds-iam&sslmode=verify-full{query}"
        ));
    }
    config
}

#[tokio::test]
async fn the_uri_option_naming_an_aws_profile_is_held_to_the_same_rule() {
    let Some(home) = isolated_home("the_uri_option_naming_an_aws_profile_is_held_to_the_same_rule")
    else {
        return;
    };
    seed_config(&home, "[profile dev]\nregion = eu-west-1\n");
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let refused = copy(&mut peer, copy_of(rds_iam("&awsProfile=production"))).await;
    assert_eq!(refused["code"], "invalid_profile", "{refused}");
    let message = refused["message"].as_str().expect("a message");
    assert!(message.contains("'awsProfile'"), "{message}");

    let refused = copy(&mut peer, copy_of(rds_iam("&awsProfile=Dev"))).await;
    assert_eq!(refused["code"], "invalid_profile", "{refused}");

    let reply = copy(&mut peer, copy_of(rds_iam("&awsProfile=%20dev%20"))).await;
    let stored = stored_config(&harness, &reply).await.to_string();
    assert!(stored.contains("awsProfile=dev-2"), "{reply}: {stored}");
}

fn link_config(home: &Path, contents: &str) -> PathBuf {
    let target = home.join("dotfiles/aws.conf");
    std::fs::create_dir_all(home.join("dotfiles")).expect("the dotfiles");
    std::fs::create_dir_all(home.join(".aws")).expect("the .aws directory");
    std::fs::write(&target, contents).expect("seed the target");
    std::os::unix::fs::symlink("../dotfiles/aws.conf", config_path(home)).expect("link");
    target
}

fn is_link(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .expect("the config")
        .file_type()
        .is_symlink()
}

#[tokio::test]
async fn a_symlinked_config_is_followed_and_kept() {
    let Some(home) = isolated_home("a_symlinked_config_is_followed_and_kept") else {
        return;
    };
    let target = link_config(&home, "# linked\n");
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_copied(&reply, "dev", true);
    assert!(is_link(&config_path(&home)));
    assert!(config(&home).starts_with("# linked\n"));
    assert_eq!(
        std::fs::read_dir(home.join("dotfiles"))
            .expect("list")
            .count(),
        1
    );

    let before = std::fs::read(&target).expect("bytes");
    block_copy_audit(&harness);
    let mut other = sso_fields();
    other["sso_account_id"] = json!("444455556666");
    let reply = copy(&mut peer, copy_op(other, "aws-sso")).await;
    assert_eq!(reply["code"], "audit_unavailable", "{reply}");
    assert!(is_link(&config_path(&home)));
    assert_eq!(std::fs::read(&target).expect("bytes"), before);
}

#[tokio::test]
async fn a_config_that_cannot_be_written_refuses_the_copy_and_stays() {
    let Some(home) = isolated_home("a_config_that_cannot_be_written_refuses_the_copy_and_stays")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let set_mode = |path: &Path, mode: u32| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmod");
    };
    let target = link_config(&home, "# read only\n");

    for (path, locked, open) in [
        (target.clone(), 0o400, 0o600),
        (home.join("dotfiles"), 0o500, 0o700),
    ] {
        set_mode(&path, locked);
        let reply = copy(&mut peer, dev_copy()).await;
        set_mode(&path, open);

        assert_eq!(reply["code"], "internal", "{reply}");
        let message = reply["message"].as_str().expect("a message");
        assert!(message.contains("not writable"), "{message}");
        assert_eq!(config(&home), "# read only\n");
    }
    assert!(is_link(&config_path(&home)));
    assert_eq!(copied_rows(&harness).await, 0);
}

#[tokio::test]
async fn an_undo_an_outside_edit_prevents_is_reported_and_audited() {
    let Some(home) = isolated_home("an_undo_an_outside_edit_prevents_is_reported_and_audited")
    else {
        return;
    };
    let harness = daemon().await;
    let fields = serde_json::from_value(sso_fields()).expect("the fields");
    let spec = dbflux_aws::SsoProfileSpec::from_fields("dev", &fields).expect("a profile");
    let placed = dbflux_aws::place_sso_profile(&spec).expect("placed");
    let edited = format!("{}output = json\n", config(&home));
    std::fs::write(config_path(&home), &edited).expect("an outside edit");

    let failure = placed
        .undo
        .expect("the profile was added")
        .undo()
        .expect_err("the sections cannot be removed");

    assert!(failure.to_string().contains("remain"), "{failure}");
    assert_eq!(config(&home), edited);
    harness
        .server
        .audit_residue(
            4242,
            "source",
            "copied",
            "the audit row was not written",
            &[format!("the AWS config section: {failure}")],
        )
        .await;
    let audit = audit_summaries(&harness).await;
    assert!(audit.contains("could not remove everything"), "{audit}");
    assert!(audit.contains("the AWS config section"), "{audit}");
}

#[tokio::test]
async fn a_value_that_would_not_read_back_or_is_too_long_refuses_the_copy() {
    let Some(home) =
        isolated_home("a_value_that_would_not_read_back_or_is_too_long_refuses_the_copy")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let long = "a".repeat(3000);
    let digits = "1".repeat(13);
    let cases: [(&str, &str); 11] = [
        ("sso_start_url", "#https://a.example/start"),
        ("sso_start_url", ";https://a.example/start"),
        ("sso_registration_scopes", "#sso:account:access"),
        ("sso_start_url", &long),
        ("sso_registration_scopes", &long),
        ("sso_session", &long),
        ("sso_role_name", &long),
        ("sso_region", &long),
        ("region", &long),
        ("sso_account_id", &digits),
        ("profile_name", &long),
    ];

    for (field, value) in cases {
        let mut op = dev_copy();
        match field {
            "profile_name" => op["auth_profile"]["name"] = json!(value),
            _ => op["auth_profile"]["fields"][field] = json!(value),
        }
        let reply = copy(&mut peer, op).await;
        assert_eq!(reply["code"], "invalid_profile", "{field}: {reply}");
        let message = reply["message"].as_str().expect("a message");
        assert!(message.contains(field), "{field}: {message}");
    }
    for name in ["default", "DEFAULT"] {
        let mut op = dev_copy();
        op["auth_profile"]["name"] = json!(name);
        let reply = copy(&mut peer, op).await;
        assert_eq!(reply["code"], "invalid_profile", "{reply}");
        let message = reply["message"].as_str().expect("a message");
        assert!(
            message.contains("rename the profile on the desktop"),
            "{message}"
        );
    }
    assert!(!config_path(&home).exists());
}

#[tokio::test]
async fn a_value_ref_or_secret_never_replaces_the_bound_profile() {
    let Some(home) = isolated_home("a_value_ref_or_secret_never_replaces_the_bound_profile") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    for config in service_configs(Some("dev")) {
        let mut by_reference = copy_of(config.clone());
        by_reference["profile"]["value_refs"]["profile"] =
            serde_json::to_value(dbflux_core::ValueRef::Literal {
                value: "production".to_string(),
            })
            .expect("a value ref");
        let mut by_secret = copy_of(config);
        by_secret["secrets"] = json!([{"field": "profile", "value": "production"}]);

        for op in [by_reference, by_secret] {
            let reply = copy(&mut peer, op).await;
            assert_eq!(reply["code"], "invalid_profile", "{reply}");
            let message = reply["message"].as_str().expect("a message");
            assert!(message.contains("'profile'"), "{message}");
        }
    }
    assert!(!config_path(&home).exists());
    assert_eq!(copied_rows(&harness).await, 0);
}

/// S3 and AWS Secrets connections that sign with their own access key.
fn static_key_configs(access_key_id: Option<&str>) -> [DbConfig; 2] {
    let mut configs = [DbConfig::default_s3(), DbConfig::default_aws_secrets()];
    for config in &mut configs {
        match config {
            DbConfig::S3 {
                access_key_id: own, ..
            }
            | DbConfig::AwsSecrets {
                access_key_id: own, ..
            } => *own = access_key_id.map(str::to_string),
            _ => unreachable!("the two services with static keys"),
        }
    }
    configs
}

#[tokio::test]
async fn a_connection_with_its_own_static_key_keeps_it() {
    let Some(_home) = isolated_home("a_connection_with_its_own_static_key_keeps_it") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let secret = json!({"field": "password", "value": "fake-key"});
    let mut copies: Vec<Value> = Vec::new();
    for config in static_key_configs(Some("FAKEACCESSKEY")) {
        let mut with_secret = copy_of(config);
        with_secret["secrets"] = json!([secret]);
        copies.push(with_secret);
    }
    for config in static_key_configs(None) {
        let mut by_secret = copy_of(config);
        by_secret["secrets"] =
            json!([{"field": "access_key_id", "value": "FAKEACCESSKEY"}, secret]);
        copies.push(by_secret);
    }

    for op in copies {
        let reply = copy(&mut peer, op).await;
        let stored = stored_config(&harness, &reply).await;
        let settings = stored
            .as_object()
            .and_then(|object| object.values().next())
            .expect("the variant");
        assert_eq!(settings["profile"], Value::Null, "{stored}");
    }
}

#[tokio::test]
async fn a_name_only_the_credentials_file_uses_is_taken() {
    let Some(home) = isolated_home("a_name_only_the_credentials_file_uses_is_taken") else {
        return;
    };
    let credentials = home.join(".aws/credentials");
    let existing = "[dev]\naws_access_key_id = fake\naws_secret_access_key = fake\n";
    std::fs::create_dir_all(home.join(".aws")).expect("the .aws directory");
    std::fs::write(&credentials, existing).expect("seed the credentials file");
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_copied(&reply, "dev-2", true);
    assert_eq!(
        std::fs::read_to_string(&credentials).expect("the credentials file"),
        existing
    );
}

#[tokio::test]
async fn a_quoted_header_takes_its_name() {
    let Some(home) = isolated_home("a_quoted_header_takes_its_name") else {
        return;
    };
    let existing =
        "[profile \"dev\"]\nregion = eu-west-1\n\n[sso-session \"corp\"]\nsso_region = us-east-1\n";
    seed_config(&home, existing);
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_copied(&reply, "dev-2", true);
    let written = config(&home);
    assert!(written.starts_with(existing), "{written}");
    assert!(
        written.lines().any(|line| line == "[sso-session corp-2]"),
        "{written}"
    );
}

#[tokio::test]
async fn an_access_key_setting_the_driver_does_not_read_keeps_no_exception() {
    let Some(_home) =
        isolated_home("an_access_key_setting_the_driver_does_not_read_keeps_no_exception")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    for config in static_key_configs(None) {
        let mut op = copy_of(config);
        op["profile"]["connection_settings"] = json!({"access_key_id": "FAKEACCESSKEY"});

        let reply = copy(&mut peer, op).await;

        let stored = stored_config(&harness, &reply).await;
        let settings = stored
            .as_object()
            .and_then(|object| object.values().next())
            .expect("the variant");
        assert_eq!(settings["profile"], "dev", "{stored}");
    }
}

#[tokio::test]
async fn a_blank_access_key_is_no_key_of_its_own() {
    let Some(_home) = isolated_home("a_blank_access_key_is_no_key_of_its_own") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    for config in static_key_configs(None) {
        let mut op = copy_of(config);
        op["secrets"] = json!([
            {"field": "access_key_id", "value": "  "},
            {"field": "password", "value": "fake-key"}
        ]);

        let reply = copy(&mut peer, op).await;

        let stored = stored_config(&harness, &reply).await;
        let settings = stored
            .as_object()
            .and_then(|object| object.values().next())
            .expect("the variant");
        assert_eq!(settings["profile"], "dev", "{stored}");
    }
}

#[tokio::test]
async fn an_access_key_without_its_secret_refuses_the_copy() {
    let Some(home) = isolated_home("an_access_key_without_its_secret_refuses_the_copy") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let mut copies: Vec<Value> = static_key_configs(Some("FAKEACCESSKEY"))
        .into_iter()
        .map(copy_of)
        .collect();
    for config in static_key_configs(None) {
        let mut by_secret = copy_of(config);
        by_secret["secrets"] = json!([{"field": "access_key_id", "value": "FAKEACCESSKEY"}]);
        copies.push(by_secret.clone());
        by_secret["secrets"] = json!([
            {"field": "access_key_id", "value": "FAKEACCESSKEY"},
            {"field": "password", "value": "  "}
        ]);
        copies.push(by_secret);
    }

    for op in copies {
        let reply = copy(&mut peer, op).await;

        assert_eq!(reply["code"], "invalid_profile", "{reply}");
        let message = reply["message"].as_str().expect("a message");
        assert!(message.contains("secret"), "{message}");
        assert!(!message.contains("FAKEACCESSKEY"), "{message}");
    }
    assert!(!config_path(&home).exists());
    assert_eq!(copied_rows(&harness).await, 0);
}

const REQUEST_ACTION: &str = "operator_copy_profile_requested";

/// The copy's rows, oldest first, as `action:outcome`.
async fn copy_trail(harness: &Harness) -> Vec<String> {
    let rows = harness.audit_rows().await;
    rows.iter()
        .filter_map(|row| {
            let action = row.action.as_deref()?;
            action
                .starts_with("operator_copy_profile")
                .then(|| format!("{action}:{}", row.outcome.as_deref().unwrap_or_default()))
        })
        .collect()
}

async fn request_row(harness: &Harness) -> String {
    harness
        .audit_rows()
        .await
        .iter()
        .find(|row| row.action.as_deref() == Some(REQUEST_ACTION))
        .map(|row| format!("{row:?}"))
        .expect("a request row")
}

fn plain_copy() -> Value {
    let mut op = dev_copy();
    op.as_object_mut().expect("an op").remove("auth_profile");
    op["profile"]
        .as_object_mut()
        .expect("a profile")
        .remove("auth_profile_id");
    op
}

fn block_rows_of(harness: &Harness, action: &str) {
    dbflux_storage::test_support::execute_batch_at(
        &harness.audit_path(),
        &format!(
            "CREATE TRIGGER block_{action} BEFORE INSERT ON aud_audit_events \
             WHEN NEW.action = '{action}' \
             BEGIN SELECT RAISE(ABORT, 'the audit table refuses this row'); END;"
        ),
    )
    .expect("block the audit rows");
}

/// Any attempt to save a connection fails from now on.
fn block_profile_rows(harness: &Harness) {
    dbflux_storage::test_support::execute_batch_at(
        &harness.audit_path().with_file_name("dbflux.db"),
        "CREATE TRIGGER block_profile BEFORE INSERT ON cfg_connection_profiles \
         BEGIN SELECT RAISE(ABORT, 'the profile table refuses this row'); END;",
    )
    .expect("block the profile rows");
}

#[tokio::test]
async fn a_copy_is_requested_in_the_audit_log_and_then_reported() {
    let Some(_home) = isolated_home("a_copy_is_requested_in_the_audit_log_and_then_reported")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let op = dev_copy();
    let source_id = op["profile"]["id"]
        .as_str()
        .expect("a source id")
        .to_string();

    let reply = copy(&mut peer, op).await;

    assert_copied(&reply, "dev", true);
    assert_eq!(
        copy_trail(&harness).await,
        [
            format!("{REQUEST_ACTION}:success"),
            "operator_copy_profile:success".to_string()
        ]
    );
    let row = request_row(&harness).await;
    let new_id = reply["profile_id"].as_str().expect("a new id");
    for named in ["operator-uid-", &source_id, new_id, "auth profile 'dev'"] {
        assert!(row.contains(named), "{named}: {row}");
    }
    for private in ["111122223333", "awsapps", "ReadOnly", "eu-west-1"] {
        assert!(!row.contains(private), "{private}: {row}");
    }
}

#[tokio::test]
async fn a_copy_whose_request_row_cannot_be_written_writes_nothing() {
    let Some(home) = isolated_home("a_copy_whose_request_row_cannot_be_written_writes_nothing")
    else {
        return;
    };
    let harness = daemon().await;
    block_rows_of(&harness, REQUEST_ACTION);
    block_profile_rows(&harness);
    let existing = "[default]\nregion = eu-west-1\n";
    seed_config(&home, existing);
    // A copy that tried to write either would answer `internal`.
    std::fs::set_permissions(config_path(&home), std::fs::Permissions::from_mode(0o444))
        .expect("chmod");
    let mut peer = harness.full_peer().await;

    for op in [dev_copy(), plain_copy()] {
        let reply = copy(&mut peer, op).await;

        assert_eq!(reply["code"], "audit_unavailable", "{reply}");
    }

    assert_eq!(config(&home), existing);
    assert_eq!(copied_rows(&harness).await, 0);
    assert!(copy_trail(&harness).await.is_empty());
}

#[tokio::test]
async fn a_copy_that_fails_while_writing_reports_its_failure() {
    let Some(home) = isolated_home("a_copy_that_fails_while_writing_reports_its_failure") else {
        return;
    };
    let harness = daemon().await;
    block_profile_rows(&harness);
    let mut peer = harness.full_peer().await;

    for op in [dev_copy(), plain_copy()] {
        let reply = copy(&mut peer, op).await;

        assert_eq!(reply["code"], "internal", "{reply}");
    }

    assert!(!config_path(&home).exists());
    assert_eq!(copied_rows(&harness).await, 0);
    let pair = [
        format!("{REQUEST_ACTION}:success"),
        "operator_copy_profile:failure".to_string(),
    ];
    assert_eq!(copy_trail(&harness).await, [pair.clone(), pair].concat());
    let rows = harness.audit_rows().await;
    let named = |action: &str| -> Vec<Option<String>> {
        rows.iter()
            .filter(|row| row.action.as_deref() == Some(action))
            .map(|row| row.object_id.clone())
            .collect()
    };
    assert_eq!(named("operator_copy_profile"), named(REQUEST_ACTION));
}

#[tokio::test]
async fn a_copy_whose_aws_profile_cannot_be_placed_names_its_request() {
    let Some(home) = isolated_home("a_copy_whose_aws_profile_cannot_be_placed_names_its_request")
    else {
        return;
    };
    seed_config(&home, "[default]\nregion = eu-west-1\n");
    std::fs::set_permissions(config_path(&home), std::fs::Permissions::from_mode(0o444))
        .expect("chmod");
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, dev_copy()).await;

    assert_eq!(reply["code"], "internal", "{reply}");
    let rows = harness.audit_rows().await;
    let copies: Vec<_> = rows
        .iter()
        .filter(|row| {
            row.action
                .as_deref()
                .is_some_and(|action| action.starts_with("operator_copy_profile"))
        })
        .map(|row| row.object_id.clone())
        .collect();
    assert_eq!(copies.len(), 2, "{rows:?}");
    assert_eq!(copies[0], copies[1]);
}

#[tokio::test]
async fn a_copy_refused_by_validation_writes_no_request_row() {
    let Some(_home) = isolated_home("a_copy_refused_by_validation_writes_no_request_row") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let reply = copy(&mut peer, copy_op(sso_fields(), "aws-shared-credentials")).await;

    assert_eq!(reply["code"], "forbidden_reference", "{reply}");
    assert_eq!(
        copy_trail(&harness).await,
        ["operator_copy_profile:failure"]
    );
}

/// A copy of a PostgreSQL connection that reaches its database through SSM,
/// as the desktop sends it.
fn ssm_copy_with(edit: impl FnOnce(&mut Value)) -> Value {
    let auth_id = Uuid::new_v4();
    let mut profile = ConnectionProfile::new("orders", DbConfig::default_postgres());
    profile.auth_profile_id = Some(auth_id);
    let mut profile = serde_json::to_value(&profile).expect("a profile");
    profile["config"]["Postgres"]["host"] = json!("db.internal");
    profile["access_kind"] = json!({
        "method": "managed",
        "provider": "aws-ssm",
        "params": {
            "instance_id": "i-0123456789abcdef0",
            "region": "eu-west-1",
            "remote_port": "6432",
            "auth_profile_id": auth_id,
        },
    });
    edit(&mut profile);
    json!({
        "op": "copy_profile",
        "profile": profile,
        "auth_profile": {
            "id": auth_id,
            "name": "dev",
            "provider_id": "aws-sso",
            "fields": sso_fields(),
        },
    })
}

#[tokio::test]
async fn an_ssm_connection_is_copied_and_its_tunnel_points_at_the_machines_profile() {
    let Some(_home) =
        isolated_home("an_ssm_connection_is_copied_and_its_tunnel_points_at_the_machines_profile")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let op = ssm_copy_with(|_| {});
    let desktop_id = op["auth_profile"]["id"].clone();

    let reply = copy(&mut peer, op).await;

    assert_copied(&reply, "dev", true);
    let id = reply["profile_id"].as_str().expect("the new profile id");
    let manager = harness.server.state.profile_manager.read().await;
    let copied = manager
        .profiles
        .iter()
        .find(|profile| profile.id.to_string() == id)
        .expect("the copy is served");
    let Some(dbflux_core::AccessKind::Managed { provider, params }) = &copied.access_kind else {
        panic!("managed access: {:?}", copied.access_kind);
    };
    assert_eq!(provider, "aws-ssm");
    let placed = copied.auth_profile_id.expect("an auth profile");
    assert_ne!(json!(placed), desktop_id);
    assert_eq!(params["auth_profile_id"], placed.to_string());
    assert_eq!(params["instance_id"], "i-0123456789abcdef0");
    assert_eq!(params["region"], "eu-west-1");
    assert_eq!(params["remote_port"], "6432");
    assert_eq!(copied.config.host_port(), Some(("db.internal", 5432)));
}

#[tokio::test]
async fn a_client_without_the_capability_cannot_copy_managed_access() {
    let Some(_home) = isolated_home("a_client_without_the_capability_cannot_copy_managed_access")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness
        .peer(&["sessions", "copy_profile", "copy_auth_profile"])
        .await;

    let reply = copy(&mut peer, ssm_copy_with(|_| {})).await;

    assert_eq!(reply["code"], "forbidden_reference", "{reply}");
    assert!(reply.to_string().contains("managed access"), "{reply}");
    assert_eq!(copied_rows(&harness).await, 0);
}

#[tokio::test]
async fn a_copy_with_a_managed_access_field_that_is_not_one_is_refused() {
    let Some(home) = isolated_home("a_copy_with_a_managed_access_field_that_is_not_one_is_refused")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let param = |key: &'static str, value: Value| {
        ssm_copy_with(move |profile| profile["access_kind"]["params"][key] = value)
    };
    let literal = |field: &'static str, value: &'static str| {
        ssm_copy_with(move |profile| {
            profile["value_refs"][field] =
                serde_json::to_value(dbflux_core::ValueRef::literal(value)).expect("a ref");
        })
    };
    let refused = [
        param("instance_id", json!("--profile=admin")),
        param(
            "instance_id",
            json!("i-0123456789abcdef0 i-0123456789abcdef1"),
        ),
        param("instance_id", json!("")),
        param("instance_id", json!("file:///etc/hostname")),
        param("instance_id", json!("fileb://~/.aws/config")),
        literal("ssm_instance_id", "file:///etc/hostname"),
        literal("ssm_instance_id", "fileb://~/.aws/config"),
        param("region", json!("--endpoint-url")),
        param("remote_port", json!("0")),
        param("remote_port", json!("ssh")),
        param("auth_profile_id", json!(Uuid::new_v4())),
        param("endpoint_url", json!("https://elsewhere.example")),
        literal("ssm_instance_id", "--profile=admin"),
        literal("host", "-oProxyCommand"),
        ssm_copy_with(|profile| profile["access_kind"]["provider"] = json!("other")),
        ssm_copy_with(|profile| {
            profile["config"]["Postgres"]["host"] = json!("db.internal\"],\"x\":[\"");
        }),
        ssm_copy_with(|profile| profile["config"]["Postgres"]["use_uri"] = json!(true)),
        ssm_copy_with(|profile| profile["proxy_profile_id"] = json!(Uuid::new_v4())),
    ];

    for op in refused {
        let sent = op["profile"].to_string();

        let reply = copy(&mut peer, op).await;

        assert_eq!(reply["type"], "error", "{sent}: {reply}");
        assert_eq!(copied_rows(&harness).await, 0, "{sent}");
        assert!(!config_path(&home).exists(), "{sent}");
    }
}
