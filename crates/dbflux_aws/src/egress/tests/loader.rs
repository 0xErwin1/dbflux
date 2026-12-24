//! The shared loader: what strict egress installs and what it refuses.

use std::sync::Arc;

use aws_credential_types::provider::ProvideCredentials;
use aws_types::os_shim_internal::{Env, Fs};
use dbflux_egress_http::testing::{Authority, FakeServer, PairDialer};

use super::client::{RelaxedHop, xml};
use crate::egress::{AwsEgress, CredentialSource};

const ASSUMED_ROLE: &str = r#"<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><AssumedRoleUser><AssumedRoleId>AROATEST:session</AssumedRoleId><Arn>arn:aws:sts::123456789012:assumed-role/target/session</Arn></AssumedRoleUser><Credentials><AccessKeyId>ASIAASSUMED</AccessKeyId><SecretAccessKey>assumed-secret</SecretAccessKey><SessionToken>assumed-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleResult><ResponseMetadata><RequestId>request-2</RequestId></ResponseMetadata></AssumeRoleResponse>"#;

struct Home {
    directory: tempfile::TempDir,
    env: Env,
}

impl Home {
    fn new(config: &str, variables: &[(&str, &str)]) -> Self {
        let directory = tempfile::tempdir().expect("temp dir");
        let config_path = directory.path().join("config");
        std::fs::write(&config_path, config).expect("config");
        let credentials = directory.path().join("no-credentials");
        let mut pairs = vec![
            ("HOME", directory.path().to_str().expect("utf8")),
            ("AWS_CONFIG_FILE", config_path.to_str().expect("utf8")),
            (
                "AWS_SHARED_CREDENTIALS_FILE",
                credentials.to_str().expect("utf8"),
            ),
            ("AWS_EC2_METADATA_DISABLED", "true"),
        ];
        pairs.extend_from_slice(variables);
        let env = Env::from_slice(&pairs);
        Self { directory, env }
    }

    async fn load(
        &self,
        egress: &AwsEgress,
        names: &[&str],
        profile: Option<&str>,
    ) -> Result<aws_config::SdkConfig, String> {
        self.load_from(egress, names, profile, CredentialSource::Chain)
            .await
    }

    async fn load_from(
        &self,
        egress: &AwsEgress,
        names: &[&str],
        profile: Option<&str>,
        credentials: CredentialSource,
    ) -> Result<aws_config::SdkConfig, String> {
        let names: Vec<String> = names.iter().map(|name| name.to_string()).collect();
        let env = self.env.clone();
        let _keep = &self.directory;
        egress
            .load_with(
                &names,
                (&self.env, &Fs::real()),
                "us-east-1",
                profile,
                credentials,
                move |loader| loader.env(env).fs(Fs::real()),
            )
            .await
            .map_err(|error| error.to_string())
    }
}

const ASSUME: &str = "[profile base]\naws_access_key_id = AKIABASE\naws_secret_access_key = base-secret\n\n\
    [profile assume]\nrole_arn = arn:aws:iam::123456789012:role/target\nsource_profile = base\n";

#[tokio::test(flavor = "multi_thread")]
async fn the_credential_calls_of_the_loader_take_the_same_hop() {
    let authority = Authority::new();
    let server = Arc::new(FakeServer::with_handler(
        authority.issue(&["sts.us-east-1.amazonaws.com"]),
        xml(ASSUMED_ROLE),
    ));
    let dialer = PairDialer::new(Arc::clone(&server));
    let egress = AwsEgress::through(dialer.clone()).with_authority_pem(authority.pem.as_bytes());
    let home = Home::new(ASSUME, &[]);

    let sdk = home
        .load(&egress, &[], Some("assume"))
        .await
        .expect("a clean profile loads");
    let credentials = sdk
        .credentials_provider()
        .expect("a credentials provider")
        .provide_credentials()
        .await
        .expect("AssumeRole answers through the hop");

    assert_eq!(credentials.access_key_id(), "ASIAASSUMED");
    let dialed = dialer.dialed.lock().expect("dialed");
    assert!(
        dialed
            .iter()
            .all(|(host, port)| host.starts_with("sts.") && *port == 443),
        "only the STS endpoint was dialed: {dialed:?}"
    );
    assert!(!dialed.is_empty(), "AssumeRole used the hop");
    assert_eq!(
        server.observed.lock().expect("observed").server_names[0],
        Some(dialed[0].0.clone())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_strict_load_installs_the_verified_client_and_the_desktop_load_does_not() {
    let home = Home::new(ASSUME, &[]);

    let strict = home
        .load(&AwsEgress::strict(), &[], Some("base"))
        .await
        .expect("strict load");
    assert!(strict.http_client().is_some());

    let desktop = home
        .load(&AwsEgress::desktop(), &[], Some("base"))
        .await
        .expect("desktop load");
    assert!(
        desktop.http_client().is_none(),
        "the desktop keeps the SDK's own client"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_strict_load_refuses_an_endpoint_the_environment_supplies() {
    let home = Home::new(ASSUME, &[]);
    let message = home
        .load(
            &AwsEgress::strict(),
            &["AWS_ENDPOINT_URL_DYNAMODB"],
            Some("base"),
        )
        .await
        .expect_err("refused");
    assert!(message.contains("AWS_ENDPOINT_URL_DYNAMODB"), "{message}");

    home.load(
        &AwsEgress::desktop(),
        &["AWS_ENDPOINT_URL_DYNAMODB"],
        Some("base"),
    )
    .await
    .expect("the desktop keeps honoring it");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_global_endpoint_the_loader_resolved_is_refused_even_if_the_scan_missed_it() {
    let home = Home::new(ASSUME, &[("AWS_ENDPOINT_URL", "https://example.com")]);
    let message = home
        .load(&AwsEgress::strict(), &[], Some("base"))
        .await
        .expect_err("refused after the load");
    assert!(message.contains("AWS_ENDPOINT_URL"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_strict_load_refuses_credential_process() {
    let home = Home::new("[profile risky]\ncredential_process = /bin/true\n", &[]);
    let message = home
        .load(&AwsEgress::strict(), &[], Some("risky"))
        .await
        .expect_err("refused");
    assert!(message.contains("credential_process"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_strict_load_refuses_an_endpoint_in_the_shared_config() {
    let home = Home::new(
        "[profile local]\nservices = custom\n\n[services custom]\ndynamodb =\n  endpoint_url = https://example.com\n",
        &[],
    );
    let message = home
        .load(&AwsEgress::strict(), &[], Some("local"))
        .await
        .expect_err("refused");
    assert!(message.contains("services"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn credentials_the_caller_supplies_skip_the_credential_source_check_only() {
    let risky_default = "[profile default]\ncredential_process = /bin/true\n";
    let home = Home::new(risky_default, &[]);
    let message = home
        .load(&AwsEgress::strict(), &[], None)
        .await
        .expect_err("the default chain would run the command");
    assert!(message.contains("credential_process"), "{message}");
    home.load_from(&AwsEgress::strict(), &[], None, CredentialSource::Supplied)
        .await
        .expect("static keys the driver sets never read the default profile");

    let endpoint = Home::new(
        "[profile default]\ncredential_process = /bin/true\nendpoint_url = https://example.com\n",
        &[],
    );
    let message = endpoint
        .load_from(&AwsEgress::strict(), &[], None, CredentialSource::Supplied)
        .await
        .expect_err("an endpoint in the shared config is refused whoever signs");
    assert!(message.contains("endpoint_url"), "{message}");
    let environment = Home::new("", &[]);
    environment
        .load_from(
            &AwsEgress::strict(),
            &["AWS_ENDPOINT_URL_S3"],
            None,
            CredentialSource::Supplied,
        )
        .await
        .expect_err("an endpoint from the environment is refused too");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relaxed_egress_still_refuses_a_credential_process() {
    let egress = AwsEgress::through(Arc::new(RelaxedHop));
    let home = Home::new("[profile runs]\ncredential_process = /usr/bin/true\n", &[]);

    let error = home
        .load(&egress, &[], Some("runs"))
        .await
        .expect_err("a command is refused in both modes");

    assert!(error.contains("credential_process"), "{error}");
}
