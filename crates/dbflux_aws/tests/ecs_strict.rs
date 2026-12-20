//! Strict egress and the container credentials endpoint. The test sets process
//! environment variables the SDK reads, so it has a binary of its own.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::result_large_err)]

use std::sync::Arc;

use dbflux_aws::egress::AwsEgress;
use std::error::Error;

use dbflux_egress_http::testing::{Authority, FakeServer, PairDialer};

const CHILD: &str = "DBFLUX_TEST_ECS_STRICT_CHILD";
const SCENARIO: &str =
    "a_plain_http_container_credentials_endpoint_is_refused_and_nothing_is_dialed";

#[test]
fn a_plain_http_container_credentials_endpoint_is_refused_and_nothing_is_dialed() {
    if std::env::var_os(CHILD).is_none() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("config"), "").unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", SCENARIO, "--nocapture"])
            .env(CHILD, "1")
            .env("HOME", directory.path())
            .env("AWS_CONFIG_FILE", directory.path().join("config"))
            .env(
                "AWS_SHARED_CREDENTIALS_FILE",
                directory.path().join("credentials"),
            )
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env(
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                "http://169.254.170.2/v2/creds",
            )
            .env_remove("AWS_PROFILE")
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY")
            .current_dir(directory.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _entered = runtime.enter();
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(
        authority.issue(&["sts.us-east-1.amazonaws.com"]),
    ));
    let dialer = PairDialer::new(server);
    let egress = AwsEgress::through(dialer.clone()).with_authority_pem(authority.pem.as_bytes());

    let message = runtime.block_on(async {
        let loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new("us-east-1"));
        let sdk = egress
            .load_configured(loader, None)
            .await
            .expect("the config loads; the credentials resolve lazily");
        let provider = sdk.credentials_provider().expect("a provider");
        use aws_credential_types::provider::ProvideCredentials;
        let error = provider
            .provide_credentials()
            .await
            .expect_err("the plain http endpoint is refused");
        let mut chain = vec![error.to_string()];
        let mut source = error.source();
        while let Some(cause) = source {
            chain.push(cause.to_string());
            source = cause.source();
        }
        chain.join(": ")
    });

    assert!(
        message.contains("refused a plain http request"),
        "{message}"
    );
    assert!(
        dialer.dialed.lock().unwrap().is_empty(),
        "nothing was dialed: {:?}",
        dialer.dialed.lock().unwrap()
    );
}
