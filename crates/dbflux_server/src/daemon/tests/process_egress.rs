//! What the daemon declares process-wide at start: the private certificate
//! authority of `egress_ca_file` and, for the AWS layer, that it runs in a
//! daemon.

#![cfg(any(
    feature = "aws",
    feature = "dynamodb",
    feature = "cloudwatch",
    feature = "s3",
    feature = "aws_secrets"
))]

use std::fs;
use std::path::Path;

use super::{ConfigFixture, run_in_a_child_process, valid_body_with};

#[test]
fn starting_the_daemon_puts_the_aws_layer_on_the_strict_route() {
    let fixture = ConfigFixture::new();
    let authority = dbflux_egress_http::testing::Authority::new().pem;
    let file = fixture.directory().join("corp-ca.pem");
    fs::write(&file, &authority).expect("write the authority");
    let settings = fixture
        .load(&valid_body_with(&format!(
            "egress_ca_file = \"{}\"",
            file.display()
        )))
        .expect("a valid configuration");
    assert!(
        !dbflux_aws::egress::is_daemon_mode(),
        "a process that did not start as a daemon keeps the desktop behavior"
    );

    crate::daemon::apply_process_egress(&settings, Path::new("daemon.toml")).expect("applies");
    crate::daemon::apply_process_egress(&settings, Path::new("daemon.toml"))
        .expect("applying the same configuration again is fine");

    assert!(dbflux_aws::egress::is_daemon_mode());
    assert!(dbflux_aws::egress::process_egress().is_strict());
    dbflux_aws::egress::refuse_in_daemon_mode("AWS SSO login", "needs a browser")
        .expect_err("interactive login is refused once the process is a daemon");
}

const CHILD_MODE: &str = "DBFLUX_EGRESS_TEST_MODE";

/// The process-wide egress state cannot be undone, so each mode runs in its own
/// child process.
#[cfg(all(feature = "dynamodb", feature = "clickhouse"))]
#[test]
fn applying_the_process_egress_sets_the_endpoint_rule_of_each_mode() {
    const NAME: &str = "daemon::tests::process_egress::applying_the_process_egress_sets_the_endpoint_rule_of_each_mode";
    let Ok(mode) = std::env::var(CHILD_MODE) else {
        for mode in ["strict", "relaxed"] {
            run_in_a_child_process(NAME, &[(CHILD_MODE, mode)]);
        }
        return;
    };
    let relaxed = mode == "relaxed";
    let fixture = ConfigFixture::new();
    let settings = fixture
        .load(&valid_body_with(&format!("egress = \"{mode}\"")))
        .expect("a valid configuration");
    crate::daemon::apply_process_egress(&settings, Path::new("daemon.toml")).expect("applies");

    let profile =
        dbflux_core::ConnectionProfile::new("p", dbflux_core::DbConfig::default_postgres());
    let aws = dbflux_aws::egress::AwsEgress::from_profile(&profile).expect("policy");
    let http =
        dbflux_egress_http::EgressPolicy::from_settings(Some(&std::collections::HashMap::from([
            (
                dbflux_egress_http::STRICT_EGRESS_TLS_SETTING.to_string(),
                (!relaxed).to_string(),
            ),
        ])))
        .expect("policy");

    let local = "http://127.0.0.1:4566";
    assert_eq!(aws.check_endpoint(Some(local)).is_ok(), relaxed, "{mode}");
    assert_eq!(http.check_url(local).is_ok(), relaxed, "{mode}");
    if relaxed {
        let metadata = "http://169.254.169.254";
        aws.check_endpoint(Some(metadata))
            .expect_err("metadata stays refused");
        http.check_url(metadata)
            .expect_err("metadata stays refused");
    }
}
