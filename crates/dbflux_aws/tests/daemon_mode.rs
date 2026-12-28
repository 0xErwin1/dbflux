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
use dbflux_core::DbError;
use dbflux_core::auth::{AuthProfile, AuthSessionState, DynAuthProvider};
use dbflux_core::values::{CompositeValueResolver, ValueCache};

const CHILD: &str = "DBFLUX_TEST_DAEMON_MODE_CHILD";

/// Keeps the parent's AWS endpoint overrides out of an isolated test.
fn drop_endpoint_variables(command: &mut Command) {
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("AWS_ENDPOINT_URL") {
            command.env_remove(name);
        }
    }
}

/// Runs `scenario` of this file in a child process whose AWS files are `config`
/// and whose extra environment is `variables`.
fn isolated(scenario: &str, config: &str, variables: &[(&str, &str)]) {
    if std::env::var_os(CHILD).is_some() {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("config"), config).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    drop_endpoint_variables(&mut command);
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
        .env_remove("AWS_ACCESS_KEY_ID")
        .env_remove("AWS_SECRET_ACCESS_KEY")
        .env_remove("AWS_SESSION_TOKEN")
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
        matches!(&refusal, DbError::LoginRequired { profile_name } if profile_name == "clean"),
        "{refusal:?}"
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

const SSO_SESSION: &str = "[profile team]\nsso_session = corp\nsso_account_id = 123456789012\n\
    sso_role_name = Reader\nregion = us-east-1\n[sso-session corp]\nsso_region = us-east-1\n\
    sso_start_url = https://example.awsapps.com/start\n";

/// Writes the token file the SDK reads for `sso_session = corp`, expired an
/// hour ago, with or without what renews it.
fn write_expired_token(renewable: bool) {
    let home = std::path::PathBuf::from(std::env::var_os("HOME").unwrap());
    let cache = home.join(".aws").join("sso").join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let refresh = if renewable {
        r#","refreshToken":"fake","clientId":"fake","clientSecret":"fake","registrationExpiresAt":"2999-01-01T00:00:00Z""#
    } else {
        ""
    };
    std::fs::write(
        // sha1("corp")
        cache.join("ee0bfd2552fbd840c02cc48b6e823320543c450f.json"),
        format!(
            r#"{{"startUrl":"https://example.awsapps.com/start","accessToken":"fake","expiresAt":"2000-01-01T00:00:00Z"{refresh}}}"#
        ),
    )
    .unwrap();
}

/// The error the connect pipeline returns for an `aws-sso` profile.
fn pipeline_refusal() -> DbError {
    let auth = profile("aws-sso", "team");
    let input = dbflux_core::PipelineInput {
        profile: dbflux_core::ConnectionProfile::new(
            "db",
            dbflux_core::DbConfig::default_postgres(),
        ),
        auth_provider: Some(Box::new(AwsSsoAuthProvider::new())),
        auth_profile: Some(auth),
        database_auth: None,
        generated_password: None,
        resolver: CompositeValueResolver::new(Arc::new(ValueCache::new(Duration::from_secs(1)))),
        access_manager: Arc::new(NoAccess),
        cancel: dbflux_core::CancelToken::new(),
    };
    let (state_tx, _state_rx) = dbflux_core::pipeline_state_channel();
    runtime()
        .block_on(dbflux_core::run_pipeline(input, &state_tx))
        .err()
        .expect("the pipeline stops at authentication")
        .source
}

struct NoAccess;

#[async_trait::async_trait]
impl dbflux_core::access::AccessManager for NoAccess {
    async fn open(
        &self,
        _kind: &dbflux_core::access::AccessKind,
        _remote_host: &str,
        _remote_port: u16,
    ) -> Result<dbflux_core::access::AccessHandle, DbError> {
        Err(DbError::connection_failed(
            "access is not opened without a session",
        ))
    }
}

#[test]
fn a_missing_session_in_a_daemon_is_a_typed_login_required() {
    isolated(
        "a_missing_session_in_a_daemon_is_a_typed_login_required",
        SSO_SESSION,
        &[],
    );
    if !in_child() {
        return;
    }
    enter_daemon_mode();

    let error = pipeline_refusal();

    assert!(
        matches!(&error, DbError::LoginRequired { profile_name } if profile_name == "team"),
        "{error:?}"
    );
}

#[test]
fn an_expired_session_that_cannot_be_renewed_is_a_typed_login_required() {
    isolated(
        "an_expired_session_that_cannot_be_renewed_is_a_typed_login_required",
        SSO_SESSION,
        &[],
    );
    if !in_child() {
        return;
    }
    write_expired_token(false);
    enter_daemon_mode();

    let error = pipeline_refusal();

    assert!(
        matches!(&error, DbError::LoginRequired { profile_name } if profile_name == "team"),
        "{error:?}"
    );
}

/// The environment endpoint makes the SDK loader refuse before any request, so
/// reaching that refusal shows the renewal went to the loader.
#[test]
fn a_renewable_token_in_a_daemon_goes_to_the_sdk_loader_instead_of_asking_for_a_login() {
    isolated(
        "a_renewable_token_in_a_daemon_goes_to_the_sdk_loader_instead_of_asking_for_a_login",
        SSO_SESSION,
        &[("AWS_ENDPOINT_URL_SSO", "https://elsewhere.example.com")],
    );
    if !in_child() {
        return;
    }
    write_expired_token(true);
    enter_daemon_mode();

    let error = runtime()
        .block_on(AwsSsoAuthProvider::new().validate_session(&profile("aws-sso", "team")))
        .expect_err("the loader's refusal is reported as itself");

    assert!(
        error.to_string().contains("AWS_ENDPOINT_URL_SSO"),
        "{error:?}"
    );
}

/// DBFlux's by-URL search would take this newer file; the SDK never reads it
/// for `sso_session = corp`.
#[test]
fn a_daemon_judges_an_sso_session_from_the_file_the_sdk_reads() {
    isolated(
        "a_daemon_judges_an_sso_session_from_the_file_the_sdk_reads",
        SSO_SESSION,
        &[],
    );
    if !in_child() {
        return;
    }
    let home = std::path::PathBuf::from(std::env::var_os("HOME").unwrap());
    let cache = home.join(".aws").join("sso").join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(
        cache.join("other.json"),
        r#"{"startUrl":"https://example.awsapps.com/start","accessToken":"fake","expiresAt":"2999-01-01T00:00:00Z"}"#,
    )
    .unwrap();
    enter_daemon_mode();

    let state = runtime()
        .block_on(AwsSsoAuthProvider::new().validate_session(&profile("aws-sso", "team")))
        .unwrap();

    assert!(
        matches!(state, AuthSessionState::LoginRequired),
        "{state:?}"
    );
}

const LEGACY: &str = "[profile old]\nsso_start_url = https://example.awsapps.com/start/\n\
    sso_region = us-east-1\nsso_account_id = 123456789012\nsso_role_name = Reader\nregion = us-east-1\n";

/// Writes a token that is valid for centuries under `file` in the SSO cache.
fn write_valid_token(file: &str) {
    let home = std::path::PathBuf::from(std::env::var_os("HOME").unwrap());
    let cache = home.join(".aws").join("sso").join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(
        cache.join(file),
        r#"{"startUrl":"https://example.awsapps.com/start/","accessToken":"fake","expiresAt":"2999-01-01T00:00:00Z"}"#,
    )
    .unwrap();
}

fn daemon_validation(aws_profile: &str) -> Result<AuthSessionState, DbError> {
    enter_daemon_mode();
    runtime().block_on(AwsSsoAuthProvider::new().validate_session(&profile("aws-sso", aws_profile)))
}

#[test]
fn a_daemon_does_not_judge_a_legacy_profile_from_a_session_named_file() {
    isolated(
        "a_daemon_does_not_judge_a_legacy_profile_from_a_session_named_file",
        LEGACY,
        &[],
    );
    if !in_child() {
        return;
    }
    // sha1("corp"): same start URL, but not the file the SDK reads.
    write_valid_token("ee0bfd2552fbd840c02cc48b6e823320543c450f.json");

    let state = daemon_validation("old");

    // The pipeline turns this into `DbError::LoginRequired` through `login`.
    assert!(
        matches!(state, Ok(AuthSessionState::LoginRequired)),
        "{state:?}"
    );
}

#[test]
fn a_daemon_reads_a_legacy_token_under_the_start_url_as_it_is_written() {
    isolated(
        "a_daemon_reads_a_legacy_token_under_the_start_url_as_it_is_written",
        LEGACY,
        &[],
    );
    if !in_child() {
        return;
    }
    // sha1("https://example.awsapps.com/start/"), trailing slash included.
    write_valid_token("8be3a7791abdeea628d9fbf768cc17b92db6f738.json");

    let state = daemon_validation("old");

    assert!(
        matches!(state, Ok(AuthSessionState::Valid { .. })),
        "{state:?}"
    );
}

#[test]
fn a_profile_missing_from_the_config_is_a_configuration_error_in_a_daemon() {
    isolated(
        "a_profile_missing_from_the_config_is_a_configuration_error_in_a_daemon",
        CLEAN,
        &[],
    );
    if !in_child() {
        return;
    }

    let result = daemon_validation("absent");

    assert!(
        matches!(&result, Err(DbError::InvalidProfile(message)) if message.contains("'absent'")),
        "{result:?}"
    );
}

#[test]
fn a_missing_sso_session_section_is_a_configuration_error_in_a_daemon() {
    isolated(
        "a_missing_sso_session_section_is_a_configuration_error_in_a_daemon",
        "[profile team]\nsso_session = gone\nregion = us-east-1\n",
        &[],
    );
    if !in_child() {
        return;
    }

    let result = daemon_validation("team");

    assert!(
        matches!(&result, Err(DbError::InvalidProfile(message))
            if message.contains("[sso-session gone]")),
        "{result:?}"
    );
}

/// Runs `test` as a daemon over `config` with a valid token for session `corp`
/// and expects that token to be found.
fn assert_daemon_accepts(test: &str, config: &str) {
    isolated(test, config, &[]);
    if !in_child() {
        return;
    }
    // sha1("corp")
    write_valid_token("ee0bfd2552fbd840c02cc48b6e823320543c450f.json");

    let state = daemon_validation("team");

    assert!(
        matches!(state, Ok(AuthSessionState::Valid { .. })),
        "{state:?}"
    );
}

#[test]
fn a_daemon_accepts_a_comment_after_a_section_header() {
    assert_daemon_accepts(
        "a_daemon_accepts_a_comment_after_a_section_header",
        "[profile team]\nsso_session = corp\n[sso-session corp] ; work\nsso_region = us-east-1\n\
         sso_start_url = https://example.awsapps.com/start\n",
    );
}

#[test]
fn a_daemon_accepts_a_profile_split_into_two_blocks() {
    assert_daemon_accepts(
        "a_daemon_accepts_a_profile_split_into_two_blocks",
        "[profile team]\nregion = us-east-1\n[sso-session corp]\nsso_region = us-east-1\n\
         sso_start_url = https://example.awsapps.com/start\n[profile team]\nsso_session = corp\n",
    );
}

#[test]
fn a_daemon_accepts_a_comment_after_the_session_name() {
    assert_daemon_accepts(
        "a_daemon_accepts_a_comment_after_the_session_name",
        "[profile team]\nsso_session = corp # work\n[sso-session corp]\nsso_region = us-east-1\n\
         sso_start_url = https://example.awsapps.com/start\n",
    );
}

#[test]
fn the_desktop_still_treats_an_expired_renewable_token_as_expired() {
    isolated(
        "the_desktop_still_treats_an_expired_renewable_token_as_expired",
        SSO_SESSION,
        &[],
    );
    if !in_child() {
        return;
    }
    write_expired_token(true);

    let state = runtime()
        .block_on(AwsSsoAuthProvider::new().validate_session(&profile("aws-sso", "team")))
        .unwrap();

    // The pipeline starts the interactive login for `Expired`.
    assert!(matches!(state, AuthSessionState::Expired), "{state:?}");
}

#[test]
fn value_providers_register_from_inside_a_runtime() {
    isolated("value_providers_register_from_inside_a_runtime", CLEAN, &[]);
    if !in_child() {
        return;
    }
    enter_daemon_mode();

    runtime().block_on(async {
        let mut resolver =
            CompositeValueResolver::new(Arc::new(ValueCache::new(Duration::from_secs(1))));
        AwsSharedCredentialsAuthProvider::new()
            .register_value_providers(
                &profile("aws-shared-credentials", "clean"),
                None,
                &mut resolver,
            )
            .expect("the value sources load");
    });
}

const SIGNED_OUT: &str = "[profile team]\nsso_session = corp\nsso_account_id = 111122223333\n\
    sso_role_name = Reader\nregion = us-east-1\n[sso-session corp]\nsso_region = us-east-1\n\
    sso_start_url = https://fake-org.awsapps.com/start\n";

#[test]
fn credentials_without_a_token_file_need_a_login_in_a_daemon() {
    isolated(
        "credentials_without_a_token_file_need_a_login_in_a_daemon",
        SIGNED_OUT,
        &[],
    );
    if !in_child() {
        return;
    }
    enter_daemon_mode();

    let result = runtime()
        .block_on(AwsSsoAuthProvider::new().resolve_credentials(&profile("aws-sso", "team")));

    assert!(
        matches!(&result, Err(DbError::LoginRequired { profile_name }) if profile_name == "team"),
        "{:?}",
        result.err()
    );
}
