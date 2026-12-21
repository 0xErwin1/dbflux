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

use super::{ConfigFixture, valid_body_with};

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
