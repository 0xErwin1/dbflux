//! The operator channel's pure helpers. Everything stateful — the handshake,
//! the frame transport, the copy normalization — is tested beside its module,
//! and the socket's behavior against the real daemon in
//! `tests/daemon_operator_socket.rs`.

#[cfg(feature = "postgres")]
mod agent_session;
#[cfg(feature = "postgres")]
mod approval_detail;
mod audit;
#[cfg(feature = "postgres")]
mod audit_trail_gaps;
#[cfg(all(
    feature = "postgres",
    feature = "aws",
    feature = "dynamodb",
    feature = "cloudwatch",
    feature = "s3",
    feature = "aws_secrets"
))]
mod auth_connect;
#[cfg(feature = "postgres")]
mod confirmation;
mod copy;
#[cfg(all(
    feature = "postgres",
    feature = "aws",
    feature = "dynamodb",
    feature = "cloudwatch",
    feature = "s3",
    feature = "aws_secrets"
))]
mod copy_auth;
mod copy_files;
mod copy_proxy_ca;
#[cfg(feature = "postgres")]
mod copy_secrets;
#[cfg(feature = "postgres")]
mod events;
#[cfg(feature = "postgres")]
mod harness;
mod limits;
#[cfg(feature = "postgres")]
mod object_content;
#[cfg(feature = "postgres")]
mod objects;
#[cfg(feature = "postgres")]
mod paging;
mod policy;
#[cfg(feature = "postgres")]
mod profile_admin;
mod profile_copy;
#[cfg(feature = "postgres")]
mod profile_edit;
#[cfg(all(
    feature = "postgres",
    feature = "aws",
    feature = "dynamodb",
    feature = "cloudwatch",
    feature = "s3",
    feature = "aws_secrets"
))]
mod profile_edit_auth;
#[cfg(feature = "postgres")]
mod profile_edit_redaction;
#[cfg(feature = "postgres")]
mod profile_edit_state;
#[cfg(feature = "postgres")]
mod profile_edit_strict;
#[cfg(feature = "postgres")]
mod profile_test;
#[cfg(feature = "postgres")]
mod profile_test_lifecycle;
#[cfg(feature = "postgres")]
mod proxy;
#[cfg(feature = "postgres")]
mod proxy_testing;
#[cfg(feature = "postgres")]
mod reads;
#[cfg(feature = "postgres")]
mod relaxed;
#[cfg(feature = "postgres")]
mod schema;
#[cfg(all(feature = "postgres", feature = "aws_secrets"))]
mod secret_store;
#[cfg(feature = "postgres")]
mod server_identity;
#[cfg(all(
    target_os = "linux",
    feature = "postgres",
    feature = "aws",
    feature = "dynamodb",
    feature = "cloudwatch",
    feature = "s3",
    feature = "aws_secrets"
))]
mod ssm;
#[cfg(all(
    feature = "postgres",
    feature = "aws",
    feature = "dynamodb",
    feature = "cloudwatch",
    feature = "s3",
    feature = "aws_secrets"
))]
mod sso_login;
#[cfg(feature = "postgres")]
mod store_status;
#[cfg(feature = "postgres")]
mod t9b3_probes;
#[cfg(feature = "postgres")]
mod t9c_probes;
mod tasks;
#[cfg(feature = "postgres")]
mod tunnel;
#[cfg(feature = "postgres")]
mod tunnel_policy;
#[cfg(all(feature = "postgres", feature = "aws_secrets"))]
mod vault;

#[test]
fn a_peer_supplied_name_cannot_forge_a_log_line() {
    let name = format!("bridge\nINFO forged {}", "x".repeat(200));
    let clean = super::dispatch::sanitize_for_log(&name);
    assert!(!clean.contains('\n'), "{clean}");
    assert_eq!(clean.chars().count(), 64);
}
mod transport;
mod unlock;
#[cfg(feature = "postgres")]
mod verifier_probes;

use dbflux_core::{
    ConnectionProfile, DbConfig, EnvironmentDecision, ExecutionClassification, ValueRef,
};

use super::listing::secret_source_of;
use super::policy::{classification_rank, environment_decision_text};
use super::session_nonce;
use crate::store::STORE_PROVIDER_ID;

#[test]
fn mutations_rank_above_reads_and_metadata() {
    use ExecutionClassification::*;

    assert_eq!(classification_rank(Metadata), 0);
    assert_eq!(classification_rank(Read), 1);
    assert!(classification_rank(Write) > classification_rank(Read));
    assert!(classification_rank(AdminDestructive) > classification_rank(Destructive));
}

#[test]
fn environment_decisions_have_their_wire_names() {
    use dbflux_core::EnvironmentRule;

    assert_eq!(
        environment_decision_text(&EnvironmentDecision::Allow),
        "allow"
    );
    assert_eq!(
        environment_decision_text(
            &EnvironmentRule::ReadOnly.decide(ExecutionClassification::Write)
        ),
        "refuse"
    );
    assert_eq!(
        environment_decision_text(
            &EnvironmentRule::WarnOnly.decide(ExecutionClassification::Write)
        ),
        "warn"
    );
}

#[test]
fn a_session_nonce_is_random_hex_and_unguessable_between_calls() {
    let first = session_nonce().expect("the operating system provides randomness");
    let second = session_nonce().expect("the operating system provides randomness");

    assert_eq!(first.len(), 32, "sixteen bytes as hex: {first}");
    assert!(
        first.chars().all(|character| character.is_ascii_hexdigit()),
        "{first}"
    );
    assert_ne!(first, second, "two sessions never share a nonce");
}

#[test]
fn the_secret_source_names_where_a_profile_resolves_from() {
    use dbflux_core::{DbConfig, ValueRef};

    let mut profile = ConnectionProfile::new(
        "sourceless",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "db".to_string(),
            port: 5432,
            user: "u".to_string(),
            database: "d".to_string(),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );

    assert_eq!(secret_source_of(&profile), "none");

    profile.value_refs.insert(
        "password".to_string(),
        ValueRef::Secret {
            provider: STORE_PROVIDER_ID.to_string(),
            locator: "p/password".to_string(),
            json_key: None,
        },
    );
    assert_eq!(secret_source_of(&profile), "store");

    profile.value_refs.insert(
        "password".to_string(),
        ValueRef::Secret {
            provider: "keyring".to_string(),
            locator: "elsewhere".to_string(),
            json_key: None,
        },
    );
    assert_eq!(secret_source_of(&profile), "provider");

    profile
        .value_refs
        .insert("host".to_string(), ValueRef::literal("h"));
    assert_eq!(secret_source_of(&profile), "provider");
}

#[test]
fn the_secret_source_label_is_deterministic_under_mixed_sources() {
    let store_ref = |profile_id: &str| ValueRef::Secret {
        provider: crate::store::STORE_PROVIDER_ID.to_string(),
        locator: format!("{profile_id}/password"),
        json_key: None,
    };
    let file_ref = || ValueRef::file("/etc/dbflux/hosts", None);

    // A store-backed password next to a file-sourced host: whichever way the
    // HashMap iterates, the summary says the same thing.
    let mut profile = ConnectionProfile::new(
        "mixed-one",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "db.example.com".to_string(),
            port: 5432,
            user: "app".to_string(),
            database: "app".to_string(),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    profile
        .value_refs
        .insert("password".to_string(), store_ref("a"));
    profile.value_refs.insert("host".to_string(), file_ref());
    let first = secret_source_of(&profile);

    let mut rebuilt = ConnectionProfile::new(
        "mixed-two",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "db.example.com".to_string(),
            port: 5432,
            user: "app".to_string(),
            database: "app".to_string(),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    rebuilt.value_refs.insert("host".to_string(), file_ref());
    rebuilt
        .value_refs
        .insert("password".to_string(), store_ref("b"));
    let second = secret_source_of(&rebuilt);

    assert_eq!(
        first, second,
        "HashMap iteration order must not decide the label"
    );
    assert_eq!(first, "mixed", "two sources are reported as mixed");
}

#[test]
fn the_secret_source_label_names_a_single_source() {
    let mut profile = ConnectionProfile::new(
        "store-only",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "db.example.com".to_string(),
            port: 5432,
            user: "app".to_string(),
            database: "app".to_string(),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    profile.value_refs.insert(
        "password".to_string(),
        ValueRef::Secret {
            provider: crate::store::STORE_PROVIDER_ID.to_string(),
            locator: "p/password".to_string(),
            json_key: None,
        },
    );
    assert_eq!(secret_source_of(&profile), "store");

    profile.value_refs.clear();
    profile.value_refs.insert(
        "host".to_string(),
        ValueRef::file("/etc/dbflux/hosts", None),
    );
    assert_eq!(secret_source_of(&profile), "credentials");

    profile.value_refs.clear();
    profile
        .value_refs
        .insert("host".to_string(), ValueRef::literal("db.internal"));
    assert_eq!(secret_source_of(&profile), "literal");

    profile.value_refs.clear();
    assert_eq!(secret_source_of(&profile), "none");
}
