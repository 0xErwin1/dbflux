use super::{ServerVerification, TlsNotice, tls_notice};
use crate::driver::capabilities::SslModeOption;

const fn mode(
    id: &'static str,
    label: &'static str,
    verifies: ServerVerification,
) -> SslModeOption {
    SslModeOption {
        id,
        label,
        verifies,
    }
}

const MODES: &[SslModeOption] = &[
    mode("DISABLED", "disabled", ServerVerification::Unencrypted),
    mode("PREFERRED", "preferred", ServerVerification::Unverified),
    mode("VERIFY_CA", "verify-ca", ServerVerification::Certificate),
    mode(
        "VERIFY_IDENTITY",
        "verify-identity",
        ServerVerification::CertificateAndHost,
    ),
];

#[test]
fn a_remote_host_with_an_unverified_mode_names_the_verifying_mode() {
    for (selected, verifies) in [
        ("DISABLED", ServerVerification::Unencrypted),
        ("PREFERRED", ServerVerification::Unverified),
        ("VERIFY_CA", ServerVerification::Certificate),
    ] {
        for host in [
            "db.example.com",
            " db.example.com ",
            "10.0.0.5",
            "192.168.1.20",
            "2001:db8::1",
            "[2001:db8::1]",
            "localhost.example.com",
            "notlocalhost",
        ] {
            assert_eq!(
                tls_notice(MODES, selected, host),
                Some(TlsNotice {
                    selected: verifies,
                    verifying_mode: "verify-identity",
                }),
                "{selected} to {host:?}"
            );
        }
    }
}

#[test]
fn local_hosts_get_no_notice() {
    for host in [
        "",
        "   ",
        "localhost",
        "LocalHost",
        "localhost.",
        "db.localhost",
        "127.0.0.1",
        "127.10.20.30",
        "::1",
        "[::1]",
        "::ffff:127.0.0.1",
        ".",
        "/var/run/postgresql",
    ] {
        assert_eq!(tls_notice(MODES, "PREFERRED", host), None, "{host:?}");
    }
}

#[test]
fn a_verifying_or_unknown_mode_gets_no_notice() {
    for selected in ["VERIFY_IDENTITY", "", "SOMETHING_ELSE"] {
        assert_eq!(
            tls_notice(MODES, selected, "db.example.com"),
            None,
            "{selected:?}"
        );
    }
}

#[test]
fn no_notice_without_a_mode_to_recommend() {
    assert_eq!(tls_notice(&MODES[..3], "PREFERRED", "db.example.com"), None);
}
