//! A copy of a connection with AWS SSM managed access.

use std::collections::HashMap;

use dbflux_core::{AccessKind, AuthProfile};
use dbflux_ipc::daemon_socket::{CarriedAuthProfile, OperatorCapability, OperatorOp};

use super::*;

fn auth() -> CarriedAuthProfile {
    let fields = [("profile_name", "dev"), ("sso_session", "corp")];
    let profile = AuthProfile::new(
        "dev",
        "aws-sso",
        fields
            .into_iter()
            .map(|(field, value)| (field.to_string(), value.to_string()))
            .collect::<HashMap<_, _>>(),
    );
    carried_auth_profile(&profile).expect("an SSO profile")
}

/// A connection whose auth profile is named by its managed access only.
fn through_ssm(provider: &str, auth: &CarriedAuthProfile) -> CopySource {
    let mut profile = postgres("db.internal", Some("verify-full"));
    let params = [
        ("instance_id", "i-0123456789abcdef0".to_string()),
        ("region", "us-east-1".to_string()),
        ("remote_port", "5432".to_string()),
        ("auth_profile_id", auth.id.to_string()),
    ];
    profile.access_kind = Some(AccessKind::Managed {
        provider: provider.to_string(),
        params: params
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect(),
    });
    source(profile)
}

#[test]
fn an_ssm_connection_travels_with_the_auth_profile_its_tunnel_uses() {
    let auth = auth();
    let source = through_ssm("aws-ssm", &auth);
    let preview = source.preview_with_auth_profile(&auth);

    assert!(preview.can_copy(), "{:?}", preview.refusals);
    assert!(preview.ssm);

    let op =
        build_copy_op_with_auth_profile(&source, "orders", CopySecrets::default(), auth.clone())
            .expect("the copy builds");

    assert_eq!(
        op.required_capability(),
        Some(OperatorCapability::CopyManagedAccess)
    );
    let OperatorOp::CopyProfile { profile, .. } = op else {
        panic!("a copy");
    };
    let id = auth.id.to_string();
    assert_eq!(profile["auth_profile_id"], id.as_str(), "{profile}");
    assert_eq!(
        profile["access_kind"],
        serde_json::json!({
            "method": "managed",
            "provider": "aws-ssm",
            "params": {
                "instance_id": "i-0123456789abcdef0",
                "region": "us-east-1",
                "remote_port": "5432",
                "auth_profile_id": id,
            },
        })
    );
}

#[test]
fn an_ssm_connection_whose_auth_profile_cannot_travel_is_refused_for_it() {
    let auth = auth();
    let preview = through_ssm("aws-ssm", &auth).preview();

    let kinds: Vec<_> = preview
        .refusals
        .iter()
        .map(|refusal| refusal.kind)
        .collect();
    assert_eq!(kinds, [ReferenceKind::AuthProfile]);
}

#[test]
fn another_managed_access_is_still_refused() {
    let auth = auth();
    let preview = through_ssm("other-tunnel", &auth).preview_with_auth_profile(&auth);

    let kinds: Vec<_> = preview
        .refusals
        .iter()
        .map(|refusal| refusal.kind)
        .collect();
    assert_eq!(kinds, [ReferenceKind::ManagedAccess]);
    assert!(!preview.ssm);
}
