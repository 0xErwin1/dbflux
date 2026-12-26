//! The auth profile that travels with a copy.

use std::collections::HashMap;

use dbflux_core::AuthProfile;
use dbflux_ipc::daemon_socket::OperatorCapability;

use super::*;

fn auth_profile(provider_id: &str) -> AuthProfile {
    let fields = [
        ("profile_name", "dev"),
        ("sso_session", "corp"),
        ("sso_session_ref", "9f0c76d6-cd6f-49d6-aa5c-6b243c4a68cc"),
        ("sso_account_id", "111122223333"),
        ("region", ""),
        ("endpoint_url", "https://local.example"),
    ];
    AuthProfile::new(
        "dev",
        provider_id,
        fields
            .into_iter()
            .map(|(field, value)| (field.to_string(), value.to_string()))
            .collect::<HashMap<_, _>>(),
    )
}

fn bound(auth: &AuthProfile) -> CopySource {
    let mut profile = postgres("db.example.com", Some("verify-full"));
    profile.auth_profile_id = Some(auth.id);
    source(profile)
}

#[test]
fn only_an_aws_sso_profile_can_be_carried_and_local_fields_stay() {
    assert!(carried_auth_profile(&auth_profile("aws-shared-credentials")).is_none());

    let auth = auth_profile("aws-sso");
    let carried = carried_auth_profile(&auth).expect("an SSO profile");

    assert_eq!(carried.id, auth.id);
    assert_eq!(carried.name, "dev");
    assert_eq!(
        carried.fields.keys().collect::<Vec<_>>(),
        ["endpoint_url", "sso_account_id", "sso_session"],
        "an unexpected field travels so the machine can refuse it by name"
    );
    assert!(!format!("{carried:?}").contains("111122223333"));
}

#[test]
fn a_carried_profile_lifts_the_refusal_and_needs_a_machine_that_takes_it() {
    let auth = auth_profile("aws-sso");
    let carried = carried_auth_profile(&auth).expect("an SSO profile");
    let source = bound(&auth);

    assert!(!source.preview().can_copy());
    assert!(source.preview_with_auth_profile(&carried).can_copy());

    let op = build_copy_op_with_auth_profile(&source, "orders", CopySecrets::default(), carried)
        .expect("the copy builds");

    assert_eq!(
        op.required_capability(),
        Some(OperatorCapability::CopyAuthProfile)
    );
}

#[test]
fn a_carried_profile_the_connection_does_not_use_lifts_nothing() {
    let source = bound(&auth_profile("aws-sso"));
    let other = carried_auth_profile(&auth_profile("aws-sso")).expect("an SSO profile");

    assert_eq!(
        build_copy_op_with_auth_profile(&source, "orders", CopySecrets::default(), other).err(),
        Some(CopyBuildError::Blocked)
    );
}

#[test]
fn the_machine_reports_the_auth_profile_it_bound() {
    let outcome = interpret_copy_reply(&OperatorReply::ProfileCopiedWithAuth {
        profile_id: "id-1".to_string(),
        warning: None,
        auth_profile_name: "dev-2".to_string(),
        auth_profile_added: true,
    });

    assert_eq!(
        outcome,
        CopyOutcome::Copied {
            profile_id: "id-1".to_string(),
            warning: None,
            auth_profile: Some(CopiedAuthProfile {
                name: "dev-2".to_string(),
                added: true,
            }),
        }
    );
}
