use std::time::Duration;

use dbflux_ipc::daemon_socket::{
    OperatorCapability, OperatorReply, OperatorResponse, SecretValue, error_code,
};

use super::{
    SsoLoginRefusal, SsoLoginStart, cancel_sso_login_op, read_sso_login_start, start_sso_login_op,
};

const URL: &str = "https://my-org.awsapps.com/start/#/device?user_code=ABCD-EFGH";

#[test]
fn both_calls_need_the_capability() {
    for op in [start_sso_login_op("dev"), cancel_sso_login_op("dev")] {
        assert_eq!(op.required_capability(), Some(OperatorCapability::SsoLogin));
    }
}

#[test]
fn a_started_login_is_read_and_its_debug_shows_neither_url_nor_code() {
    let reply = OperatorReply::SsoLoginStarted {
        login_id: "id".to_string(),
        verification_url: SecretValue::new(URL),
        user_code: SecretValue::new("ABCD-EFGH"),
        expires_in_seconds: 600,
    };
    let printed = format!("{reply:?}");

    let start = read_sso_login_start(reply).expect("a start");
    let SsoLoginStart::Waiting(prompt) = start else {
        panic!("a prompt: {start:?}");
    };

    assert_eq!(prompt.verification_url.expose(), URL);
    assert_eq!(prompt.user_code.expose(), "ABCD-EFGH");
    assert_eq!(prompt.expires_in, Duration::from_secs(600));
    for text in [printed, format!("{prompt:?}")] {
        assert!(!text.contains("ABCD"), "{text}");
        assert!(!text.contains("awsapps"), "{text}");
    }
}

#[test]
fn a_login_that_needs_no_prompt_is_read_as_signed_in() {
    let start = read_sso_login_start(OperatorReply::SsoLoginSignedIn).expect("a start");
    assert!(matches!(start, SsoLoginStart::SignedIn), "{start:?}");
}

#[test]
fn a_missing_cli_is_its_own_refusal() {
    let missing = OperatorResponse::error(1, error_code::AWS_CLI_MISSING, "no aws").reply;
    assert_eq!(
        read_sso_login_start(missing).expect_err("refused"),
        SsoLoginRefusal::AwsCliMissing
    );

    let other = OperatorResponse::error(1, error_code::SSO_LOGIN_FAILED, "why").reply;
    assert_eq!(
        read_sso_login_start(other).expect_err("refused"),
        SsoLoginRefusal::Other {
            code: error_code::SSO_LOGIN_FAILED.to_string(),
            message: "why".to_string(),
        }
    );
}
