use aws_types::os_shim_internal::{Env, Fs};

use crate::egress::{
    AwsEgress, CredentialSource, EgressRefusal, check_endpoint, check_environment,
};

#[test]
fn a_public_https_service_host_is_accepted() {
    for endpoint in [
        "https://dynamodb.us-east-1.amazonaws.com",
        "https://s3.eu-west-1.amazonaws.com/",
        "https://vpce-0123.s3.us-east-1.vpce.amazonaws.com:443",
        "https://minio.internal.example.com:9000",
        "https://localhost.localstack.cloud:4566",
    ] {
        check_endpoint(endpoint).unwrap_or_else(|error| panic!("{endpoint}: {error}"));
    }
}

#[test]
fn plain_http_and_unusable_values_are_refused() {
    for endpoint in [
        "http://dynamodb.us-east-1.amazonaws.com",
        "dynamodb.us-east-1.amazonaws.com",
        "ftp://dynamodb.us-east-1.amazonaws.com",
        "",
        "https://",
    ] {
        assert!(
            matches!(
                check_endpoint(endpoint),
                Err(EgressRefusal::EndpointNotHttps { .. })
            ),
            "{endpoint:?} must be refused as not https"
        );
    }
}

#[test]
fn an_ip_literal_in_any_notation_is_refused() {
    for endpoint in [
        "https://127.0.0.1",
        "https://127.0.0.1:4566",
        "https://10.0.0.5",
        "https://192.168.1.10:8443",
        "https://169.254.169.254",
        "https://[::1]:8443",
        "https://[fd00::1]",
        "https://8.8.8.8",
        "https://2130706433",
        "https://0x7f.1",
        "https://0x7f000001",
        "https://0177.0.0.1",
        "https://127.1",
        "https://[::ffff:127.0.0.1]",
        "https://[::]",
        "https://0",
    ] {
        assert!(
            matches!(
                check_endpoint(endpoint),
                Err(EgressRefusal::EndpointHostIsLocal { .. })
            ),
            "{endpoint} must be refused as an address"
        );
    }
}

#[test]
fn localhost_in_any_spelling_is_refused() {
    for endpoint in [
        "https://localhost",
        "https://LOCALHOST:4566",
        "https://localhost.",
        "https://localhost..",
        "https://api.localhost",
    ] {
        assert!(
            matches!(
                check_endpoint(endpoint),
                Err(EgressRefusal::EndpointHostIsLocal { .. })
            ),
            "{endpoint} must be refused as local"
        );
    }
}

#[test]
fn credentials_in_the_endpoint_are_refused() {
    assert_eq!(
        check_endpoint("https://user:secret@dynamodb.us-east-1.amazonaws.com"),
        Err(EgressRefusal::EndpointHasUserInfo)
    );
}

#[test]
fn the_refusal_names_what_to_use_instead() {
    let message = check_endpoint("https://127.0.0.1:4566")
        .expect_err("refused")
        .to_string();
    assert!(message.contains("127.0.0.1"), "{message}");
    assert!(message.contains("DNS name"), "{message}");
}

#[test]
fn an_endpoint_override_in_the_environment_is_refused() {
    for name in [
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_DYNAMODB",
        "AWS_ENDPOINT_URL_S3",
        "AWS_ENDPOINT_URL_SECRETS_MANAGER",
    ] {
        assert_eq!(
            check_environment(["PATH", "AWS_REGION", name]),
            Err(EgressRefusal::EndpointFromEnvironment {
                variable: name.to_string()
            }),
            "{name}"
        );
    }
    check_environment(["PATH", "AWS_REGION", "AWS_PROFILE", "AWS_ACCESS_KEY_ID"])
        .expect("the other AWS variables are not endpoints");
}

struct Config {
    directory: tempfile::TempDir,
}

impl Config {
    fn new(content: &str) -> Self {
        let directory = tempfile::tempdir().expect("temp dir");
        std::fs::write(directory.path().join("config"), content).expect("config");
        Self { directory }
    }

    fn env(&self) -> Env {
        self.env_with(&[])
    }

    fn env_with(&self, extra: &[(&str, &str)]) -> Env {
        let config = self.directory.path().join("config");
        let credentials = self.directory.path().join("no-credentials");
        let mut pairs = vec![
            ("HOME", self.directory.path().to_str().expect("utf8")),
            ("AWS_CONFIG_FILE", config.to_str().expect("utf8")),
            (
                "AWS_SHARED_CREDENTIALS_FILE",
                credentials.to_str().expect("utf8"),
            ),
        ];
        pairs.extend_from_slice(extra);
        Env::from_slice(&pairs)
    }

    async fn check_with(&self, env: &Env, profile: Option<&str>) -> Result<(), String> {
        AwsEgress::strict()
            .check_shared_config_files(env, &Fs::real(), profile, CredentialSource::Chain)
            .await
            .map_err(|error| error.to_string())
    }

    async fn check(&self, profile: Option<&str>) -> Result<(), String> {
        AwsEgress::strict()
            .check_shared_config_files(&self.env(), &Fs::real(), profile, CredentialSource::Chain)
            .await
            .map_err(|error| error.to_string())
    }
}

#[tokio::test]
async fn a_clean_shared_config_is_accepted() {
    let config = Config::new(
        "[profile work]\nregion = us-east-1\nsso_session = corp\n\n[sso-session corp]\nsso_region = us-east-1\n",
    );
    config.check(Some("work")).await.expect("clean");
}

#[tokio::test]
async fn credential_process_in_the_selected_profile_is_refused() {
    let config = Config::new("[profile work]\ncredential_process = /usr/local/bin/creds\n");
    let message = config.check(Some("work")).await.expect_err("refused");
    assert!(message.contains("credential_process"), "{message}");
    assert!(message.contains("'work'"), "{message}");
}

#[tokio::test]
async fn credential_process_is_refused_down_a_source_profile_chain() {
    let config = Config::new(
        "[profile admin]\nrole_arn = arn:aws:iam::1:role/x\nsource_profile = base\n\n\
         [profile base]\ncredential_process = /bin/sh -c id\n",
    );
    let message = config.check(Some("admin")).await.expect_err("refused");
    assert!(message.contains("'base'"), "{message}");
}

#[tokio::test]
async fn a_profile_the_connection_does_not_use_is_not_inspected() {
    let config = Config::new(
        "[profile work]\nregion = us-east-1\n\n[profile other]\ncredential_process = /bin/true\n",
    );
    config.check(Some("work")).await.expect("not selected");
}

#[tokio::test]
async fn an_endpoint_in_the_shared_config_is_refused() {
    for line in ["endpoint_url = https://example.com", "services = custom"] {
        let config = Config::new(&format!("[profile work]\nregion = us-east-1\n{line}\n"));
        let message = config.check(Some("work")).await.expect_err(line);
        assert!(message.contains("~/.aws"), "{message}");
    }
}

#[tokio::test]
async fn a_source_profile_cycle_terminates() {
    let config =
        Config::new("[profile a]\nsource_profile = b\n\n[profile b]\nsource_profile = a\n");
    config.check(Some("a")).await.expect("no key to refuse");
}

#[tokio::test]
async fn a_missing_shared_config_is_accepted() {
    let directory = tempfile::tempdir().expect("temp dir");
    let missing = directory.path().join("missing");
    let env = Env::from_slice(&[
        ("HOME", directory.path().to_str().expect("utf8")),
        ("AWS_CONFIG_FILE", missing.to_str().expect("utf8")),
        (
            "AWS_SHARED_CREDENTIALS_FILE",
            missing.to_str().expect("utf8"),
        ),
    ]);
    AwsEgress::strict()
        .check_shared_config_files(&env, &Fs::real(), None, CredentialSource::Chain)
        .await
        .expect("an absent file has nothing to refuse");
}

const KEYS: &str = "aws_access_key_id = AKIATEST\naws_secret_access_key = secret\n";

#[tokio::test]
async fn a_profile_with_static_keys_is_not_refused_for_a_process_it_never_runs() {
    let config = Config::new(&format!(
        "[profile default]\ncredential_process = /bin/true\n\n[profile keyed]\n{KEYS}"
    ));
    config
        .check(Some("keyed"))
        .await
        .expect("the default profile is not on this chain");
}

#[tokio::test]
async fn static_keys_in_the_environment_end_the_chain_before_the_default_profile() {
    let config = Config::new("[profile default]\ncredential_process = /bin/true\n");
    let env = config.env_with(&[
        ("AWS_ACCESS_KEY_ID", "AKIATEST"),
        ("AWS_SECRET_ACCESS_KEY", "secret"),
    ]);
    config
        .check_with(&env, None)
        .await
        .expect("the environment's keys are used first");

    let message = config
        .check_with(&config.env(), None)
        .await
        .expect_err("without keys the default profile is the chain");
    assert!(message.contains("credential_process"), "{message}");
}

#[tokio::test]
async fn a_source_profile_with_static_keys_ends_the_chain() {
    let config = Config::new(&format!(
        "[profile admin]\nrole_arn = arn:aws:iam::1:role/x\nsource_profile = base\n\n\
         [profile base]\n{KEYS}credential_process = /bin/false\n"
    ));
    config
        .check(Some("admin"))
        .await
        .expect("keys of a source profile win over its credential_process");
}

#[tokio::test]
async fn credential_process_beside_static_keys_in_the_selected_profile_is_refused() {
    let config = Config::new(&format!(
        "[profile both]\n{KEYS}credential_process = /bin/false\n"
    ));
    let message = config.check(Some("both")).await.expect_err("it runs first");
    assert!(message.contains("credential_process"), "{message}");
}
