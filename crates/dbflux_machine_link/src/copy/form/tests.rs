use std::collections::HashMap;

use dbflux_core::{ConnectionProfile, DbConfig, SshTunnelConfig, ValueRef};
use dbflux_ipc::daemon_socket::SecretValue;

use uuid::Uuid;

use super::*;
use crate::copy::HookCounts;

fn source(profile: ConnectionProfile) -> CopySource {
    CopySource {
        profile,
        driver_label: "PostgreSQL".to_string(),
        auth_profile_name: None,
        ssh_tunnel: None,
        proxy: None,
        hooks: HookCounts::default(),
        has_password: false,
        has_tunnel_secret: false,
        has_proxy_secret: false,
        recorded_bastion_key: None,
        file_problems: Vec::new(),
        server_local_files: Vec::new(),
    }
}

fn postgres() -> ConnectionProfile {
    ConnectionProfile::new("shop", DbConfig::default_postgres())
}

fn build(source: &CopySource, secrets: CopySecrets, kept: &KeptOnMachine) -> ProfileUpdate {
    build_form_settings(source, &source.profile.name, secrets, None, kept).expect("builds")
}

fn sent(update: &ProfileUpdate) -> Vec<(&str, &str)> {
    update
        .secrets
        .iter()
        .map(|entry| (entry.field.as_str(), entry.value.expose()))
        .collect()
}

#[test]
fn only_a_typed_secret_is_sent() {
    let mut source = source(postgres());
    assert!(sent(&build(&source, CopySecrets::default(), &Default::default())).is_empty());

    source.has_password = true;
    let secrets = CopySecrets {
        password: Some(SecretValue::new("typed")),
        ..Default::default()
    };
    let update = build(&source, secrets, &Default::default());
    assert_eq!(sent(&update), [("password", "typed")]);
    assert!(update.cleared.is_empty());
}

#[test]
fn the_secret_of_an_inline_tunnel_is_sent() {
    let mut profile = postgres();
    let tunnel = SshTunnelConfig {
        host: "bastion".to_string(),
        port: 22,
        user: "ops".to_string(),
        auth_method: dbflux_core::SshAuthMethod::Password,
        ssh_config_host: None,
    };
    profile.config.assign_ssh_tunnel(Some(tunnel), None);
    let secrets = CopySecrets {
        ssh_secret: Some(SecretValue::new("hop")),
        ..Default::default()
    };

    let update = build(&source(profile), secrets, &Default::default());

    assert_eq!(sent(&update), [("ssh_secret", "hop")]);
}

#[test]
fn what_the_machine_already_has_is_not_refused_and_stays_in_the_settings() {
    let auth = Uuid::new_v4();
    let mut profile = postgres();
    profile.auth_profile_id = Some(auth);
    profile.value_refs = HashMap::from([(
        "host".to_string(),
        ValueRef::Env {
            key: "DB_HOST".to_string(),
        },
    )]);
    let source = source(profile);

    let refused = build_form_settings(
        &source,
        "shop",
        Default::default(),
        None,
        &Default::default(),
    );
    // The auth profile is the machine's to judge.
    assert!(matches!(&refused, Err(FormBuildError::Refused(refusals)) if refusals.len() == 1));

    let kept = KeptOnMachine {
        value_refs: vec!["host".to_string()],
    };
    let update = build(&source, Default::default(), &kept);
    assert_eq!(update.profile["auth_profile_id"], auth.to_string());
    assert!(update.profile["value_refs"].get("host").is_some());
    assert!(update.auth_profile.is_none());
}

#[test]
fn a_test_may_have_no_name() {
    let update = build_form_settings(
        &source(postgres()),
        "  ",
        Default::default(),
        None,
        &Default::default(),
    )
    .expect("builds");
    assert_eq!(update.profile["name"], "");
}

#[test]
fn a_proxy_login_the_copy_dialog_blocks_is_left_to_the_machine() {
    let mut source = source(postgres());
    let proxy: dbflux_core::ProxyProfile = serde_json::from_value(serde_json::json!({
        "id": Uuid::new_v4(),
        "name": "egress",
        "kind": "Http",
        "host": "proxy.example",
        "port": 3128,
        "auth": {"Basic": {"username": "app"}},
        "enabled": true,
        "save_secret": false,
    }))
    .expect("a proxy");
    source.proxy = Some(proxy);

    let update = build(&source, Default::default(), &Default::default());

    assert!(update.proxy_profile.is_some());
}
