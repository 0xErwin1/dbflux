//! The AWS layer in a daemon: every call it makes takes the strict route, and
//! what cannot work there is refused with a reason.
//!
//! Entering daemon mode is process-wide and the SDK reads the process
//! environment, so each scenario runs in a child process with its own
//! environment, the way `named_profile_credentials.rs` does.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::result_large_err)]

use std::collections::HashMap;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use aws_credential_types::provider::ProvideCredentials;
use dbflux_aws::egress::{enter_daemon_mode, is_daemon_mode, process_egress};
use dbflux_aws::{
    AwsSharedCredentialsAuthProvider, AwsSsoAuthProvider, login_sso_blocking,
    named_profile_credentials, start_sso_login_blocking,
};
use dbflux_core::auth::{AuthProfile, DynAuthProvider};
use dbflux_core::values::{CompositeValueResolver, ValueCache};

const CHILD: &str = "DBFLUX_TEST_DAEMON_MODE_CHILD";

/// Runs `scenario` of this file in a child process whose AWS files are `config`
/// and whose extra environment is `variables`.
fn isolated(scenario: &str, config: &str, variables: &[(&str, &str)]) {
    if std::env::var_os(CHILD).is_some() {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("config"), config).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", scenario, "--nocapture"])
        .env(CHILD, "1")
        .env("HOME", directory.path())
        .env("AWS_CONFIG_FILE", directory.path().join("config"))
        .env(
            "AWS_SHARED_CREDENTIALS_FILE",
            directory.path().join("credentials"),
        )
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env_remove("AWS_PROFILE")
        .current_dir(directory.path());
    for (name, value) in variables {
        command.env(name, value);
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{scenario} failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn in_child() -> bool {
    std::env::var_os(CHILD).is_some()
}

fn profile(provider: &str, aws_profile: &str) -> AuthProfile {
    AuthProfile::new(
        aws_profile,
        provider,
        HashMap::from([
            ("profile_name".to_string(), aws_profile.to_string()),
            ("region".to_string(), "us-east-1".to_string()),
        ]),
    )
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

const RISKY: &str = "[profile risky]\nregion = us-east-1\ncredential_process = /bin/false\n";
const CLEAN: &str = "[profile clean]\nregion = us-east-1\naws_access_key_id = AKIATEST\naws_secret_access_key = secret\n";

#[test]
fn before_a_process_is_a_daemon_nothing_changes() {
    assert!(!is_daemon_mode());
    assert!(!process_egress().is_strict());
    dbflux_aws::egress::refuse_in_daemon_mode("AWS SSO login", "needs a browser")
        .expect("the desktop keeps interactive login");
}

#[test]
fn interactive_sso_login_is_refused_in_a_daemon_with_its_reason() {
    isolated(
        "interactive_sso_login_is_refused_in_a_daemon_with_its_reason",
        CLEAN,
        &[],
    );
    if !in_child() {
        return;
    }
    enter_daemon_mode();

    let refusal = start_sso_login_blocking("clean", |_| true)
        .err()
        .expect("no `aws` process is started");
    assert!(
        refusal.to_string().contains("not available in daemon mode"),
        "{refusal}"
    );
    login_sso_blocking(
        uuid::Uuid::new_v4(),
        "clean",
        "https://example.awsapps.com/start",
    )
    .expect_err("the blocking login goes through the same refusal");

    let provider = AwsSsoAuthProvider::new();
    let sso = profile("aws-sso", "clean");
    let refusal = runtime()
        .block_on(provider.login(&sso, Box::new(|_| {})))
        .expect_err("the provider's login is refused before it reads anything");
    assert!(
        refusal.to_string().contains("not available in daemon mode"),
        "{refusal}"
    );
}

#[test]
fn credentials_that_run_a_command_are_refused_on_every_path_in_a_daemon() {
    isolated(
        "credentials_that_run_a_command_are_refused_on_every_path_in_a_daemon",
        RISKY,
        &[],
    );
    if !in_child() {
        return;
    }
    enter_daemon_mode();
    let runtime = runtime();

    // The credentials a database handshake signs with.
    let error = runtime
        .block_on(named_profile_credentials("risky", Some("us-east-1")).provide_credentials())
        .expect_err("the named profile runs a command");
    // The provider error's text is generic; the refusal is its source.
    assert!(
        format!("{error:?}").contains("credential_process"),
        "{error:?}"
    );

    // The credentials an auth profile resolves.
    let shared = AwsSharedCredentialsAuthProvider::new();
    let error = runtime
        .block_on(shared.resolve_credentials(&profile("aws-shared-credentials", "risky")))
        .expect_err("the auth profile's credentials run a command");
    assert!(error.to_string().contains("credential_process"), "{error}");

    // The clients of the Secrets Manager and Parameter Store value sources.
    let mut resolver =
        CompositeValueResolver::new(Arc::new(ValueCache::new(Duration::from_secs(1))));
    let error = shared
        .register_value_providers(
            &profile("aws-shared-credentials", "risky"),
            None,
            &mut resolver,
        )
        .expect_err("the value sources load the same profile");
    assert!(error.to_string().contains("credential_process"), "{error}");
}

#[test]
fn an_endpoint_from_the_environment_is_refused_on_every_path_in_a_daemon() {
    isolated(
        "an_endpoint_from_the_environment_is_refused_on_every_path_in_a_daemon",
        CLEAN,
        &[("AWS_ENDPOINT_URL_SSM", "https://elsewhere.example.com")],
    );
    if !in_child() {
        return;
    }
    enter_daemon_mode();
    let shared = AwsSharedCredentialsAuthProvider::new();

    let error = runtime()
        .block_on(shared.resolve_credentials(&profile("aws-shared-credentials", "clean")))
        .expect_err("an endpoint the profile did not carry");
    assert!(
        error.to_string().contains("AWS_ENDPOINT_URL_SSM"),
        "{error}"
    );
}

#[test]
fn a_clean_profile_still_resolves_in_a_daemon() {
    isolated("a_clean_profile_still_resolves_in_a_daemon", CLEAN, &[]);
    if !in_child() {
        return;
    }
    enter_daemon_mode();
    let shared = AwsSharedCredentialsAuthProvider::new();

    let resolved = runtime()
        .block_on(shared.resolve_credentials(&profile("aws-shared-credentials", "clean")))
        .expect("static keys in the shared config need no call and are allowed");

    assert_eq!(
        resolved.fields.get("access_key_id").map(String::as_str),
        Some("AKIATEST")
    );
}

#[test]
fn a_daemon_forces_strict_egress_whatever_the_profile_says() {
    isolated(
        "a_daemon_forces_strict_egress_whatever_the_profile_says",
        CLEAN,
        &[],
    );
    if !in_child() {
        return;
    }
    let connection = |setting: Option<&str>| {
        let mut connection = dbflux_core::ConnectionProfile::new(
            "table",
            dbflux_core::DbConfig::DynamoDB {
                region: "us-east-1".to_string(),
                profile: None,
                endpoint: None,
                table: None,
            },
        );
        if let Some(value) = setting {
            connection.connection_settings = Some(dbflux_core::FormValues::from([(
                dbflux_aws::egress::STRICT_EGRESS_TLS_SETTING.to_string(),
                value.to_string(),
            )]));
        }
        connection
    };
    enter_daemon_mode();

    for setting in [None, Some("false"), Some("FALSE"), Some("true")] {
        let egress = dbflux_aws::egress::AwsEgress::from_profile(&connection(setting))
            .expect("a well-formed setting");
        assert!(egress.is_strict(), "{setting:?}");
    }
    dbflux_aws::egress::AwsEgress::from_profile(&connection(Some("yes")))
        .err()
        .expect("a malformed setting is still refused");
}
