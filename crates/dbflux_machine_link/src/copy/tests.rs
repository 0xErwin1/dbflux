use std::collections::HashMap;

use dbflux_core::{
    AccessKind, ConnectionHook, ConnectionHooks, ConnectionProfile, DbConfig, ProxyAuth, ProxyKind,
    ProxyProfile, SshAuthMethod, SshTunnelConfig, SshTunnelProfile, ValueRef,
};
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply, SecretValue, error_code};
use uuid::Uuid;

use super::*;

const PIN: &str = "SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ";

fn postgres(host: &str, ssl_mode: Option<&str>) -> ConnectionProfile {
    ConnectionProfile::new(
        "shop-pg",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port: 5432,
            user: "app".to_string(),
            database: "shop".to_string(),
            ssl_mode: ssl_mode.map(str::to_string),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    )
}

fn source(profile: ConnectionProfile) -> CopySource {
    CopySource {
        profile,
        driver_label: "PostgreSQL 16".to_string(),
        server_version: None,
        driver_support: DriverSupport::Served,
        auth_profile_name: None,
        ssh_tunnel: None,
        proxy: None,
        hooks: HookCounts::default(),
        has_password: true,
        has_tunnel_secret: true,
        has_proxy_secret: true,
        recorded_bastion_key: None,
        file_problems: Vec::new(),
        server_local_files: Vec::new(),
    }
}

fn tunnel_profile(auth_method: SshAuthMethod, alias: Option<&str>) -> SshTunnelProfile {
    SshTunnelProfile {
        id: Uuid::new_v4(),
        name: "bastion-eu".to_string(),
        config: SshTunnelConfig {
            host: "198.51.100.7".to_string(),
            port: 22,
            user: "tunnel".to_string(),
            auth_method,
            ssh_config_host: alias.map(str::to_string),
        },
        save_secret: true,
    }
}

fn with_saved_tunnel(mut source: CopySource, tunnel: SshTunnelProfile) -> CopySource {
    if let DbConfig::Postgres {
        ssh_tunnel_profile_id,
        ..
    } = &mut source.profile.config
    {
        *ssh_tunnel_profile_id = Some(tunnel.id);
    }
    source.ssh_tunnel = Some(tunnel);
    source
}

fn proxy_profile(auth: ProxyAuth) -> ProxyProfile {
    ProxyProfile {
        id: Uuid::new_v4(),
        name: "corp-http".to_string(),
        kind: ProxyKind::Https,
        host: "proxy.corp".to_string(),
        port: 3128,
        auth,
        no_proxy: None,
        enabled: true,
        save_secret: true,
        ca_certificate_path: None,
    }
}

fn reasons(preview: &CopyPreview) -> Vec<(ReferenceKind, String)> {
    preview
        .refusals
        .iter()
        .map(|refusal| (refusal.kind, refusal.field.clone()))
        .collect()
}

#[test]
fn a_plain_verified_profile_travels_and_is_ready_to_copy() {
    let mut copy = source(postgres("db.example.com", Some("verify-full")));
    copy.profile.environment = Some(dbflux_core::ConnectionEnvironment::Production);

    let preview = copy.preview();

    assert_eq!(preview.profile.name, "shop-pg");
    assert_eq!(preview.profile.driver_label, "PostgreSQL 16");
    assert_eq!(preview.profile.environment.as_deref(), Some("production"));
    assert_eq!(
        preview.tls,
        Some(TlsLine {
            mode: "verify-full".to_string(),
            verified: true
        })
    );
    assert!(preview.password);
    assert!(preview.tunnel.is_none() && preview.proxy.is_none() && preview.bastion.is_none());
    assert!(preview.can_copy());
}

#[test]
fn the_preview_carries_the_servers_version_only_when_it_is_known() {
    let mut copy = source(postgres("db.example.com", Some("verify-full")));
    assert_eq!(copy.preview().profile.server_version, None);

    copy.server_version = Some("16.2".to_string());

    assert_eq!(
        copy.preview().profile.server_version.as_deref(),
        Some("16.2")
    );
}

#[test]
fn a_mode_that_does_not_verify_the_server_warns_and_names_the_mode() {
    let preview = source(postgres("db.example.com", Some("prefer"))).preview();

    assert_eq!(
        preview.tls,
        Some(TlsLine {
            mode: "prefer".to_string(),
            verified: false
        })
    );
    assert!(
        preview.can_copy(),
        "the machine refuses it when it connects"
    );
}

#[test]
fn a_driver_without_an_ssl_mode_has_no_tls_line() {
    let copy = source(ConnectionProfile::new(
        "scratch",
        DbConfig::SQLite {
            path: "/tmp/scratch.db".into(),
            connection_id: None,
        },
    ));

    assert!(copy.preview().tls.is_none());
}

#[test]
fn a_profile_without_a_password_says_so() {
    let mut copy = source(postgres("db.example.com", Some("verify-full")));
    copy.has_password = false;

    assert!(!copy.preview().password);
}

#[test]
fn hooks_and_lua_stay_on_this_computer() {
    let mut copy = source(postgres("db.example.com", Some("verify-full")));
    copy.hooks = HookCounts { hooks: 2, lua: 1 };

    let preview = copy.preview();

    assert_eq!((preview.hooks, preview.lua), (2, 1));
    assert!(preview.can_copy(), "hooks are never refused");
}

#[test]
fn counting_hooks_separates_lua_from_commands_and_resolves_bindings() {
    let command: ConnectionHook =
        serde_json::from_value(serde_json::json!({"kind": "command", "command": "echo"}))
            .expect("hook");
    let lua: ConnectionHook = serde_json::from_value(
        serde_json::json!({"kind": "lua", "source": {"type": "inline", "content": "x"}}),
    )
    .expect("hook");
    let mut profile = postgres("db.example.com", Some("verify-full"));
    profile.hooks = Some(ConnectionHooks {
        pre_connect: vec![command, lua],
        ..ConnectionHooks::default()
    });
    profile.hook_bindings = Some(dbflux_core::ConnectionHookBindings {
        post_connect: vec!["warm-cache".to_string(), "audit-lua".to_string()],
        ..Default::default()
    });

    let counts = count_hooks(&profile, |binding| binding == "audit-lua");

    assert_eq!(counts, HookCounts { hooks: 4, lua: 2 });
}

#[test]
fn counting_hooks_on_a_profile_without_any_is_zero() {
    let profile = postgres("db.example.com", Some("verify-full"));

    assert_eq!(count_hooks(&profile, |_| false), HookCounts::default());
}

#[test]
fn every_reference_kind_is_refused_naming_its_field_and_source() {
    let mut profile = postgres("db.example.com", Some("verify-full"));
    profile.value_refs = HashMap::from([
        (
            "password".to_string(),
            ValueRef::Env {
                key: "SHOP_PG_PASSWORD".to_string(),
            },
        ),
        (
            "user".to_string(),
            ValueRef::Dotenv {
                path: "~/dev/shop/.env".to_string(),
                key: "DB_PASSWORD".to_string(),
            },
        ),
        (
            "database".to_string(),
            ValueRef::File {
                path: "~/.config/shop/pass".to_string(),
                json_key: None,
            },
        ),
        (
            "host".to_string(),
            ValueRef::Parameter {
                provider: "aws-ssm".to_string(),
                name: "/shop/db-host".to_string(),
                json_key: None,
            },
        ),
    ]);
    profile.auth_profile_id = Some(Uuid::new_v4());
    profile.access_kind = Some(AccessKind::Managed {
        provider: "x".to_string(),
        params: HashMap::new(),
    });
    let mut copy = source(profile);
    copy.auth_profile_name = Some("corp-sso".to_string());

    let preview = copy.preview();

    let found = reasons(&preview);
    for expected in [
        (ReferenceKind::EnvironmentVariable, "password"),
        (ReferenceKind::DotenvFile, "user"),
        (ReferenceKind::File, "database"),
        (ReferenceKind::ParameterProvider, "host"),
        (ReferenceKind::AuthProfile, "auth"),
        (ReferenceKind::ManagedAccess, "connection"),
    ] {
        assert!(
            found.contains(&(expected.0, expected.1.to_string())),
            "{expected:?} missing from {found:?}"
        );
    }
    assert!(!preview.can_copy());
}

#[test]
fn a_refusal_carries_what_the_preview_quotes() {
    let mut profile = postgres("db.example.com", Some("verify-full"));
    profile.value_refs = HashMap::from([
        (
            "password".to_string(),
            ValueRef::Env {
                key: "SHOP_PG_PASSWORD".to_string(),
            },
        ),
        (
            "user".to_string(),
            ValueRef::Secret {
                provider: "aws-prod".to_string(),
                locator: "shop/db".to_string(),
                json_key: None,
            },
        ),
    ]);
    profile.auth_profile_id = Some(Uuid::new_v4());
    let mut copy = source(profile);
    copy.auth_profile_name = Some("corp-sso".to_string());

    let preview = copy.preview();

    let env = preview
        .refusals
        .iter()
        .find(|refusal| refusal.kind == ReferenceKind::EnvironmentVariable)
        .expect("env");
    assert_eq!(env.subject, "SHOP_PG_PASSWORD");
    let provider = preview
        .refusals
        .iter()
        .find(|refusal| refusal.kind == ReferenceKind::SecretProvider)
        .expect("provider");
    assert_eq!(provider.subject, "aws-prod");
    assert_eq!(provider.detail.as_deref(), Some("shop/db"));
    let auth = preview
        .refusals
        .iter()
        .find(|refusal| refusal.kind == ReferenceKind::AuthProfile)
        .expect("auth");
    assert_eq!(auth.subject, "corp-sso");
}

#[test]
fn a_literal_value_is_not_a_reference() {
    let mut profile = postgres("db.example.com", Some("verify-full"));
    profile.value_refs = HashMap::from([(
        "password".to_string(),
        ValueRef::Literal {
            value: "entered here".to_string(),
        },
    )]);

    assert!(source(profile).preview().can_copy());
}

#[test]
fn a_loopback_host_without_a_tunnel_is_this_computer_not_the_machine() {
    for host in ["127.0.0.1", "localhost", "::1"] {
        let preview = source(postgres(host, Some("verify-full"))).preview();

        assert_eq!(
            reasons(&preview),
            vec![(ReferenceKind::LoopbackHost, "host".to_string())],
            "{host}"
        );
        assert_eq!(preview.refusals[0].subject, host);
    }
}

#[test]
fn a_standalone_redis_loopback_host_without_a_tunnel_is_this_computer_not_the_machine() {
    for host in ["127.0.0.1", "localhost", "::1"] {
        let mut profile = ConnectionProfile::new("cache", DbConfig::default_redis());
        if let DbConfig::Redis { host: slot, .. } = &mut profile.config {
            *slot = host.to_string();
        }

        let preview = source(profile).preview();

        assert_eq!(
            reasons(&preview),
            vec![(ReferenceKind::LoopbackHost, "host".to_string())],
            "{host}"
        );
        assert_eq!(preview.refusals[0].subject, host);
    }
}

#[test]
fn a_cluster_or_sentinel_redis_profile_names_no_single_host_so_the_loopback_rule_skips_it() {
    for topology in ["cluster", "sentinel"] {
        let mut profile = ConnectionProfile::new("cache", DbConfig::default_redis());
        if let DbConfig::Redis {
            host,
            topology: slot,
            sentinel_master_name,
            ..
        } = &mut profile.config
        {
            *host = "127.0.0.1".to_string();
            *slot = Some(topology.to_string());
            *sentinel_master_name = Some("mymaster".to_string());
        }

        let preview = source(profile).preview();

        assert!(
            !reasons(&preview)
                .iter()
                .any(|(kind, _)| *kind == ReferenceKind::LoopbackHost),
            "{topology}: the rule reads a single host, and this profile names several"
        );
    }
}

#[test]
fn a_loopback_host_behind_a_tunnel_is_the_bastions_own_loopback() {
    let copy = with_saved_tunnel(
        source(postgres("127.0.0.1", Some("verify-full"))),
        tunnel_profile(SshAuthMethod::Password, None),
    );

    assert!(copy.preview().can_copy());
}

#[test]
fn a_saved_tunnel_travels_inline_with_its_recorded_host_key() {
    let mut copy = with_saved_tunnel(
        source(postgres("db.internal", Some("verify-full"))),
        tunnel_profile(SshAuthMethod::Password, None),
    );
    copy.recorded_bastion_key = Some(PIN.to_string());

    let preview = copy.preview();

    assert_eq!(
        preview.tunnel,
        Some(TunnelLine {
            name: "bastion-eu".to_string(),
            endpoint: "198.51.100.7:22".to_string(),
            has_secret: true,
        })
    );
    assert_eq!(
        preview.bastion,
        Some(BastionLine::Pinned {
            fingerprint: PIN.to_string()
        })
    );
    assert!(preview.can_copy());
}

#[test]
fn a_tunnel_with_no_recorded_host_key_says_so() {
    let copy = with_saved_tunnel(
        source(postgres("db.internal", Some("verify-full"))),
        tunnel_profile(SshAuthMethod::Password, None),
    );

    assert_eq!(copy.preview().bastion, Some(BastionLine::NotRecorded));
}

#[test]
fn a_tunnel_with_no_stored_secret_sends_none_and_says_so() {
    let mut copy = with_saved_tunnel(
        source(postgres("db.internal", Some("verify-full"))),
        tunnel_profile(SshAuthMethod::PrivateKey { key_path: None }, None),
    );
    copy.has_tunnel_secret = false;

    let tunnel = copy.preview().tunnel.expect("tunnel");

    assert!(!tunnel.has_secret);
    let parts = copy_parts(build_copy_op(&copy, "shop-eu", secrets()).expect("build"));
    assert_eq!(parts["secrets"], serde_json::json!(["password"]));
}

#[test]
fn a_tunnel_that_is_an_ssh_config_alias_is_refused_naming_the_alias() {
    let copy = with_saved_tunnel(
        source(postgres("db.internal", Some("verify-full"))),
        tunnel_profile(SshAuthMethod::Password, Some("bastion")),
    );

    let preview = copy.preview();

    assert_eq!(
        reasons(&preview),
        vec![(ReferenceKind::SshConfigAlias, "ssh tunnel".to_string())]
    );
    assert_eq!(preview.refusals[0].subject, "bastion");
}

#[test]
fn a_login_over_http_or_socks5_blocks_the_copy_and_names_the_proxy() {
    for kind in [ProxyKind::Http, ProxyKind::Socks5] {
        let mut copy = source(postgres("db.internal", Some("verify-full")));
        let mut proxy = proxy_profile(ProxyAuth::Basic {
            username: "jon".to_string(),
        });
        proxy.kind = kind;
        copy.profile.proxy_profile_id = Some(proxy.id);
        copy.proxy = Some(proxy);

        let preview = copy.preview();

        assert_eq!(
            reasons(&preview),
            vec![(ReferenceKind::ClearProxyLogin, "proxy".to_string())]
        );
        assert_eq!(preview.refusals[0].subject, "corp-http");
        assert_eq!(preview.refusals[0].detail.as_deref(), Some(kind.label()));
        assert!(!preview.can_copy());
        assert!(matches!(
            build_copy_op(&copy, "shop-eu", secrets()),
            Err(CopyBuildError::Blocked)
        ));
    }
}

#[test]
fn a_proxy_without_a_login_over_http_does_not_block_the_copy() {
    let mut copy = source(postgres("db.internal", Some("verify-full")));
    let mut proxy = proxy_profile(ProxyAuth::None);
    proxy.kind = ProxyKind::Http;
    copy.profile.proxy_profile_id = Some(proxy.id);
    copy.proxy = Some(proxy);

    assert!(copy.preview().can_copy());
}

#[test]
fn a_saved_proxy_travels_inline_and_names_whether_credentials_go() {
    let mut copy = source(postgres("db.internal", Some("verify-full")));
    let proxy = proxy_profile(ProxyAuth::Basic {
        username: "jon".to_string(),
    });
    copy.profile.proxy_profile_id = Some(proxy.id);
    copy.proxy = Some(proxy);

    let preview = copy.preview();

    assert_eq!(
        preview.proxy,
        Some(ProxyLine {
            name: "corp-http".to_string(),
            has_credentials: true
        })
    );
}

#[test]
fn a_proxy_without_authentication_sends_no_credentials() {
    let mut copy = source(postgres("db.internal", Some("verify-full")));
    let proxy = proxy_profile(ProxyAuth::None);
    copy.profile.proxy_profile_id = Some(proxy.id);
    copy.proxy = Some(proxy);

    assert_eq!(
        copy.preview().proxy.map(|proxy| proxy.has_credentials),
        Some(false)
    );
}

fn secrets() -> CopySecrets {
    CopySecrets {
        password: Some(SecretValue::new("pw".to_string())),
        ssh_secret: Some(SecretValue::new("tunnel-pw".to_string())),
        proxy_secret: Some(SecretValue::new("proxy-pw".to_string())),
        files: Vec::new(),
    }
}

fn copy_parts(op: OperatorOp) -> serde_json::Value {
    let OperatorOp::CopyProfile {
        profile,
        secrets,
        bastion_host_key,
        ssh_tunnel_profile,
        proxy_profile,
    } = op
    else {
        panic!("not a copy_profile op");
    };
    serde_json::json!({
        "profile": profile,
        "secrets": secrets.iter().map(|secret| secret.field.clone()).collect::<Vec<_>>(),
        "bastion_host_key": bastion_host_key,
        "has_tunnel": ssh_tunnel_profile.is_some(),
        "has_proxy": proxy_profile.is_some(),
    })
}

#[test]
fn the_request_carries_the_new_name_and_drops_hooks() {
    let mut profile = postgres("db.example.com", Some("verify-full"));
    profile.hooks = Some(ConnectionHooks {
        pre_connect: vec![
            serde_json::from_value(serde_json::json!({"kind": "command", "command": "echo"}))
                .expect("hook"),
        ],
        ..ConnectionHooks::default()
    });
    profile.hook_bindings = Some(dbflux_core::ConnectionHookBindings {
        post_connect: vec!["warm".to_string()],
        ..Default::default()
    });
    let original_name = profile.name.clone();
    let copy = source(profile);

    let op = build_copy_op(&copy, "shop-eu", secrets()).expect("build");

    let parts = copy_parts(op);
    assert_eq!(parts["profile"]["name"], "shop-eu");
    assert!(parts["profile"].get("hooks").is_none());
    assert!(parts["profile"].get("hook_bindings").is_none());
    assert_eq!(
        copy.profile.name, original_name,
        "the local profile keeps its name"
    );
}

#[test]
fn the_request_sends_only_the_secrets_the_profile_uses() {
    let copy = source(postgres("db.example.com", Some("verify-full")));

    let parts = copy_parts(build_copy_op(&copy, "shop-eu", secrets()).expect("build"));

    assert_eq!(parts["secrets"], serde_json::json!(["password"]));
    assert_eq!(parts["has_tunnel"], false);
    assert_eq!(parts["has_proxy"], false);
}

#[test]
fn the_request_carries_the_tunnel_the_proxy_and_the_pin() {
    let mut copy = with_saved_tunnel(
        source(postgres("db.internal", Some("verify-full"))),
        tunnel_profile(SshAuthMethod::Password, None),
    );
    let proxy = proxy_profile(ProxyAuth::Basic {
        username: "jon".to_string(),
    });
    copy.profile.proxy_profile_id = Some(proxy.id);
    copy.proxy = Some(proxy);
    copy.recorded_bastion_key = Some(PIN.to_string());

    let parts = copy_parts(build_copy_op(&copy, "shop-eu", secrets()).expect("build"));

    assert_eq!(
        parts["secrets"],
        serde_json::json!(["password", "ssh_secret", "proxy_secret"])
    );
    assert_eq!(parts["has_tunnel"], true);
    assert_eq!(parts["has_proxy"], true);
    assert_eq!(parts["bastion_host_key"], PIN);
}

#[test]
fn the_request_does_not_carry_the_proxys_ca_path() {
    let mut copy = source(postgres("db.example.com", Some("verify-full")));
    let mut proxy = proxy_profile(ProxyAuth::None);
    proxy.ca_certificate_path = Some("/home/jon/certs/corp-ca.crt".to_string());
    copy.profile.proxy_profile_id = Some(proxy.id);
    copy.proxy = Some(proxy);

    let op = build_copy_op(&copy, "shop-eu", secrets()).expect("build");
    let OperatorOp::CopyProfile { proxy_profile, .. } = op else {
        panic!("not a copy_profile op");
    };

    let sent = proxy_profile.expect("the proxy travels");
    assert_eq!(sent["host"], "proxy.corp");
    assert_eq!(sent.get("ca_certificate_path"), None);
}

#[test]
fn a_secret_the_profile_does_not_use_is_not_sent() {
    let mut copy = source(postgres("db.example.com", Some("verify-full")));
    copy.has_password = false;

    let parts = copy_parts(build_copy_op(&copy, "shop-eu", secrets()).expect("build"));

    assert_eq!(parts["secrets"], serde_json::json!([]));
}

#[test]
fn a_blocked_preview_builds_nothing() {
    let copy = source(postgres("127.0.0.1", Some("verify-full")));

    let result = build_copy_op(&copy, "shop-eu", secrets());

    assert!(matches!(result, Err(CopyBuildError::Blocked)));
}

#[test]
fn a_name_that_is_empty_builds_nothing() {
    let copy = source(postgres("db.example.com", Some("verify-full")));

    assert!(matches!(
        build_copy_op(&copy, "   ", secrets()),
        Err(CopyBuildError::EmptyName)
    ));
}

#[test]
fn the_name_is_trimmed() {
    let copy = source(postgres("db.example.com", Some("verify-full")));

    let parts = copy_parts(build_copy_op(&copy, "  shop-eu ", secrets()).expect("build"));

    assert_eq!(parts["profile"]["name"], "shop-eu");
}

fn error(code: &str) -> OperatorReply {
    OperatorReply::Error {
        code: code.to_string(),
        message: "from the machine".to_string(),
        confirmation: None,
        file_kind: None,
    }
}

#[test]
fn a_copied_reply_reports_the_new_id_and_a_durability_warning() {
    let plain = interpret_copy_reply(&OperatorReply::ProfileCopied {
        profile_id: "id-1".to_string(),
        warning: None,
    });
    let warned = interpret_copy_reply(&OperatorReply::ProfileCopied {
        profile_id: "id-1".to_string(),
        warning: Some("could not sync".to_string()),
    });

    assert_eq!(
        plain,
        CopyOutcome::Copied {
            profile_id: "id-1".to_string(),
            warning: None
        }
    );
    assert_eq!(
        warned,
        CopyOutcome::Copied {
            profile_id: "id-1".to_string(),
            warning: Some("could not sync".to_string())
        }
    );
}

#[test]
fn the_refusals_the_artboards_draw_are_told_apart() {
    assert_eq!(
        interpret_copy_reply(&error(error_code::SECRETS_LOCKED)),
        CopyOutcome::SecretsLocked
    );
    assert_eq!(
        interpret_copy_reply(&error(error_code::STORE_NOT_INITIALIZED)),
        CopyOutcome::StoreNotInitialized
    );
    assert_eq!(
        interpret_copy_reply(&error(error_code::DRIVER_UNAVAILABLE)),
        CopyOutcome::DriverUnavailable {
            message: "from the machine".to_string()
        }
    );
    assert_eq!(
        interpret_copy_reply(&error(error_code::AUDIT_UNAVAILABLE)),
        CopyOutcome::AuditUnavailable {
            message: "from the machine".to_string()
        }
    );
}

#[test]
fn any_other_refusal_keeps_its_code_and_message() {
    assert_eq!(
        interpret_copy_reply(&error(error_code::FORBIDDEN_REFERENCE)),
        CopyOutcome::Refused {
            code: "forbidden_reference".to_string(),
            message: "from the machine".to_string(),
            file_kind: None,
        }
    );
}

#[test]
fn a_reply_that_is_not_about_a_copy_is_a_refusal_not_a_success() {
    assert!(matches!(
        interpret_copy_reply(&OperatorReply::StoreUnlocked),
        CopyOutcome::Refused { .. }
    ));
}

#[test]
fn a_driver_the_machine_cannot_serve_blocks_the_copy_and_names_what_it_serves() {
    let mut unserved = source(postgres("db.example.test", Some("verify-full")));
    unserved.driver_label = "SQLite".to_string();
    unserved.driver_support = DriverSupport::Unserved {
        served: vec!["PostgreSQL".to_string(), "MySQL".to_string()],
    };

    let preview = unserved.preview();

    assert_eq!(
        preview.driver_gap,
        Some(DriverGap {
            driver_label: "SQLite".to_string(),
            served: vec!["PostgreSQL".to_string(), "MySQL".to_string()],
        })
    );
    assert!(preview.refusals.is_empty(), "a driver gap is not a value");
    assert!(!preview.can_copy());
    assert_eq!(
        build_copy_op(&unserved, "shop-eu", CopySecrets::default()).unwrap_err(),
        CopyBuildError::Blocked
    );
}

#[test]
fn a_served_driver_has_no_gap_and_copies() {
    let served = source(postgres("db.example.test", Some("verify-full")));

    let preview = served.preview();

    assert_eq!(preview.driver_gap, None);
    assert!(preview.can_copy());
    assert!(!preview.refused_at_connect());
}

#[test]
fn an_unverified_tls_mode_is_refused_at_connect_but_still_copies() {
    let prefer = source(postgres("db.example.test", Some("prefer")));

    let preview = prefer.preview();

    assert!(preview.refused_at_connect());
    assert!(preview.can_copy());
}

#[test]
fn a_saved_password_is_listed_and_travels_as_the_password_secret() {
    let copying = source(postgres("db.example.test", Some("verify-full")));
    let secrets = CopySecrets {
        password: Some(SecretValue::new("hunter2".to_string())),
        ..CopySecrets::default()
    };

    assert!(copying.preview().password);
    let OperatorOp::CopyProfile { secrets, .. } =
        build_copy_op(&copying, "shop-eu", secrets).expect("the copy builds")
    else {
        panic!("a copy request");
    };
    assert_eq!(secrets.len(), 1);
    assert_eq!(secrets[0].field, "password");
}

// --- files a profile names by path (C5) ---------------------------------------

mod files {
    use std::io::Write as _;

    use dbflux_core::{CarriedFileKind, MAX_CARRIED_FILE_BYTES};

    use super::*;
    use crate::copy::files::{FileProblem, read_carried_file, read_carried_files};

    const CERTIFICATE: &str =
        "-----BEGIN CERTIFICATE-----\nMIIBplanted\n-----END CERTIFICATE-----\n";

    fn named(path: &str, kind: CarriedFileKind) -> CopySource {
        let mut copy = source(postgres("db.example.com", Some("verify-full")));
        assert!(
            copy.profile
                .config
                .set_carried_file_path(kind, Some(path.to_string()))
        );
        copy
    }

    fn file_in(directory: &tempfile::TempDir, name: &str, content: &[u8]) -> String {
        let path = directory.path().join(name);
        let mut file = std::fs::File::create(&path).expect("create");
        file.write_all(content).expect("write");
        path.to_str().expect("utf-8").to_string()
    }

    #[test]
    fn the_preview_lists_every_file_the_connection_names_with_its_path() {
        let mut copy = source(postgres("db.example.com", Some("verify-full")));
        for (kind, path) in [
            (CarriedFileKind::TlsRootCa, "/home/dev/ca-root"),
            (CarriedFileKind::TlsClientCert, "/home/dev/client-cert"),
            (CarriedFileKind::TlsClientKey, "/home/dev/client-secret"),
        ] {
            copy.profile
                .config
                .set_carried_file_path(kind, Some(path.to_string()));
        }
        let mut inline = tunnel_profile(
            SshAuthMethod::PrivateKey {
                key_path: Some("/home/dev/identity".into()),
            },
            None,
        )
        .config;
        inline.host = "198.51.100.7".to_string();
        copy.profile.config.assign_ssh_tunnel(Some(inline), None);

        let preview = copy.preview();

        let listed: Vec<(CarriedFileKind, &str)> = preview
            .files
            .iter()
            .map(|line| (line.kind, line.path.as_str()))
            .collect();
        assert_eq!(
            listed,
            [
                (CarriedFileKind::SshPrivateKey, "/home/dev/identity"),
                (CarriedFileKind::TlsClientKey, "/home/dev/client-secret"),
                (CarriedFileKind::TlsClientCert, "/home/dev/client-cert"),
                (CarriedFileKind::TlsRootCa, "/home/dev/ca-root"),
            ]
        );
        assert!(preview.can_copy());
    }

    #[test]
    fn a_saved_tunnels_key_is_listed_too() {
        let tunnel = tunnel_profile(
            SshAuthMethod::PrivateKey {
                key_path: Some("/home/dev/identity".into()),
            },
            None,
        );
        let copy = with_saved_tunnel(
            source(postgres("db.example.com", Some("verify-full"))),
            tunnel,
        );

        let preview = copy.preview();

        assert_eq!(preview.files.len(), 1);
        assert_eq!(preview.files[0].kind, CarriedFileKind::SshPrivateKey);
    }

    #[test]
    fn a_connection_that_names_no_file_lists_none() {
        let preview = source(postgres("db.example.com", Some("verify-full"))).preview();
        assert!(preview.files.is_empty());
    }

    #[test]
    fn a_file_is_read_as_the_text_that_travels() {
        let directory = tempfile::tempdir().expect("scratch");
        let path = file_in(&directory, "root", CERTIFICATE.as_bytes());

        let content = read_carried_file(&path).expect("readable");

        assert_eq!(content.expose(), CERTIFICATE);
    }

    #[test]
    fn a_file_over_the_limit_is_refused_without_being_read_whole() {
        let directory = tempfile::tempdir().expect("scratch");
        let path = file_in(
            &directory,
            "huge",
            "-----BEGIN CERTIFICATE-----\n"
                .repeat(MAX_CARRIED_FILE_BYTES)
                .as_bytes(),
        );

        let problem = read_carried_file(&path).expect_err("too large");

        assert!(
            matches!(problem, FileProblem::TooLarge { .. }),
            "{problem:?}"
        );
    }

    #[test]
    fn a_file_that_is_not_pem_text_is_refused() {
        let directory = tempfile::tempdir().expect("scratch");
        let plain = file_in(&directory, "plain", b"not a certificate");
        let binary = file_in(&directory, "binary", &[0xff, 0xfe, 0x00, 0x30]);

        assert!(matches!(
            read_carried_file(&plain),
            Err(FileProblem::NotPem)
        ));
        assert!(matches!(
            read_carried_file(&binary),
            Err(FileProblem::NotPem)
        ));
    }

    #[test]
    fn a_missing_file_and_a_directory_are_unreadable_with_a_reason() {
        let directory = tempfile::tempdir().expect("scratch");
        let missing = directory.path().join("absent");

        let absent = read_carried_file(missing.to_str().expect("utf-8")).expect_err("missing");
        let folder =
            read_carried_file(directory.path().to_str().expect("utf-8")).expect_err("a directory");

        assert!(
            matches!(absent, FileProblem::Unreadable { .. }),
            "{absent:?}"
        );
        assert!(
            matches!(folder, FileProblem::Unreadable { .. }),
            "{folder:?}"
        );
    }

    #[test]
    fn reading_every_file_of_a_connection_collects_content_and_problems_apart() {
        let directory = tempfile::tempdir().expect("scratch");
        let good = file_in(&directory, "root", CERTIFICATE.as_bytes());
        let mut copy = named(&good, CarriedFileKind::TlsRootCa);
        copy.profile.config.set_carried_file_path(
            CarriedFileKind::TlsClientKey,
            Some(
                directory
                    .path()
                    .join("absent")
                    .to_str()
                    .expect("utf-8")
                    .to_string(),
            ),
        );

        let (read, problems) = read_carried_files(&copy);

        assert_eq!(read.len(), 1);
        assert_eq!(read[0].0, CarriedFileKind::TlsRootCa);
        assert_eq!(read[0].1.expose(), CERTIFICATE);
        assert_eq!(problems.len(), 1);
        assert_eq!(problems[0].kind, CarriedFileKind::TlsClientKey);
        assert!(matches!(
            problems[0].problem,
            FileProblem::Unreadable { .. }
        ));
    }

    #[test]
    fn an_unreadable_file_blocks_the_copy_naming_the_field_and_the_path() {
        let mut copy = named("/home/dev/ca-root", CarriedFileKind::TlsRootCa);
        copy.file_problems
            .push(crate::copy::files::FileProblemEntry {
                kind: CarriedFileKind::TlsRootCa,
                path: "/home/dev/ca-root".to_string(),
                problem: FileProblem::Unreadable {
                    reason: "permission denied".to_string(),
                },
            });

        let preview = copy.preview();

        assert!(!preview.can_copy());
        let refusal = preview
            .refusals
            .iter()
            .find(|refusal| refusal.kind == ReferenceKind::UnreadableFile)
            .expect("the unreadable file is a refusal");
        assert_eq!(refusal.subject, "/home/dev/ca-root");
        assert_eq!(refusal.field, "ssl_root_cert_path");
        assert_eq!(refusal.detail.as_deref(), Some("permission denied"));
        assert_eq!(
            build_copy_op(&copy, "shop-eu", CopySecrets::default()).unwrap_err(),
            CopyBuildError::Blocked
        );
    }

    #[test]
    fn a_too_large_and_a_not_pem_file_each_have_their_own_refusal() {
        let mut copy = named("/home/dev/ca-root", CarriedFileKind::TlsRootCa);
        for problem in [FileProblem::TooLarge { bytes: 70_000 }, FileProblem::NotPem] {
            copy.file_problems.clear();
            copy.file_problems
                .push(crate::copy::files::FileProblemEntry {
                    kind: CarriedFileKind::TlsRootCa,
                    path: "/home/dev/ca-root".to_string(),
                    problem,
                });
            let kinds: Vec<_> = copy
                .preview()
                .refusals
                .iter()
                .map(|refusal| refusal.kind)
                .collect();
            assert!(
                kinds.contains(&ReferenceKind::FileTooLarge)
                    || kinds.contains(&ReferenceKind::FileNotPem),
                "{kinds:?}"
            );
        }
    }

    #[test]
    fn each_file_travels_as_a_secret_named_after_its_kind_and_the_desktop_path_stays_home() {
        let copy = named("/home/dev/ca-root", CarriedFileKind::TlsRootCa);
        let secrets = CopySecrets {
            files: vec![(CarriedFileKind::TlsRootCa, SecretValue::new(CERTIFICATE))],
            ..CopySecrets::default()
        };

        let OperatorOp::CopyProfile {
            profile, secrets, ..
        } = build_copy_op(&copy, "shop-eu", secrets).expect("builds")
        else {
            panic!("a copy request");
        };

        let fields: Vec<&str> = secrets.iter().map(|secret| secret.field.as_str()).collect();
        assert_eq!(fields, ["tls_root_ca"]);
        assert_eq!(secrets[0].value.expose(), CERTIFICATE);
        assert!(
            !profile.to_string().contains("/home/dev"),
            "a path of this computer is not sent: {profile}"
        );
    }

    #[test]
    fn a_saved_tunnels_key_travels_and_its_path_is_not_sent() {
        let tunnel = tunnel_profile(
            SshAuthMethod::PrivateKey {
                key_path: Some("/home/dev/identity".into()),
            },
            None,
        );
        let copy = with_saved_tunnel(
            source(postgres("db.example.com", Some("verify-full"))),
            tunnel,
        );
        let secrets = CopySecrets {
            files: vec![(
                CarriedFileKind::SshPrivateKey,
                SecretValue::new(CERTIFICATE),
            )],
            ..CopySecrets::default()
        };

        let OperatorOp::CopyProfile {
            secrets,
            ssh_tunnel_profile,
            ..
        } = build_copy_op(&copy, "shop-eu", secrets).expect("builds")
        else {
            panic!("a copy request");
        };

        assert!(
            secrets
                .iter()
                .any(|secret| secret.field == "ssh_private_key")
        );
        let tunnel = ssh_tunnel_profile
            .expect("the saved tunnel travels")
            .to_string();
        assert!(!tunnel.contains("/home/dev"), "{tunnel}");
    }

    fn on_machine(copy: &mut CopySource, kind: CarriedFileKind, path: &str) {
        copy.server_local_files.push(CarriedFileRef {
            kind,
            path: path.to_string(),
        });
    }

    fn built(copy: &CopySource, secrets: CopySecrets) -> (String, Option<String>, Vec<String>) {
        let OperatorOp::CopyProfile {
            profile,
            secrets,
            ssh_tunnel_profile,
            ..
        } = build_copy_op(copy, "shop-eu", secrets).expect("builds")
        else {
            panic!("a copy request");
        };
        (
            profile.to_string(),
            ssh_tunnel_profile.map(|tunnel| tunnel.to_string()),
            secrets.into_iter().map(|secret| secret.field).collect(),
        )
    }

    #[test]
    fn a_file_on_the_machine_sends_the_machine_path_and_no_content() {
        let mut copy = named("/home/dev/ca-root", CarriedFileKind::TlsRootCa);
        on_machine(
            &mut copy,
            CarriedFileKind::TlsRootCa,
            "/etc/dbflux/pg-tls/ca.crt",
        );

        let preview = copy.preview();
        assert_eq!(preview.files.len(), 1, "the row stays listed");
        assert_eq!(preview.files[0].path, "/home/dev/ca-root");
        assert_eq!(
            preview.files[0].server_path.as_deref(),
            Some("/etc/dbflux/pg-tls/ca.crt")
        );
        assert!(preview.can_copy());
        assert!(copy.carried_files().is_empty(), "nothing is read here");

        let read_before_the_switch = CopySecrets {
            files: vec![(CarriedFileKind::TlsRootCa, SecretValue::new(CERTIFICATE))],
            ..CopySecrets::default()
        };
        let (profile, _, fields) = built(&copy, read_before_the_switch);

        assert!(fields.is_empty(), "{fields:?}");
        assert!(profile.contains("/etc/dbflux/pg-tls/ca.crt"), "{profile}");
        assert!(!profile.contains("/home/dev"), "{profile}");
        assert_eq!(
            copy.profile
                .config
                .carried_file_path(CarriedFileKind::TlsRootCa)
                .as_deref(),
            Some("/home/dev/ca-root"),
            "the saved connection is untouched"
        );
    }

    #[test]
    fn a_saved_tunnels_key_on_the_machine_is_written_into_the_sent_tunnel_only() {
        let tunnel = tunnel_profile(
            SshAuthMethod::PrivateKey {
                key_path: Some("/home/dev/identity".into()),
            },
            None,
        );
        let mut copy = with_saved_tunnel(
            source(postgres("db.example.com", Some("verify-full"))),
            tunnel,
        );
        on_machine(
            &mut copy,
            CarriedFileKind::SshPrivateKey,
            "/etc/dbflux/identity",
        );

        let (profile, tunnel, fields) = built(&copy, CopySecrets::default());

        let tunnel = tunnel.expect("the saved tunnel travels");
        assert!(tunnel.contains("/etc/dbflux/identity"), "{tunnel}");
        assert!(!tunnel.contains("/home/dev"), "{tunnel}");
        assert!(!profile.contains("/home/dev"), "{profile}");
        assert!(fields.is_empty(), "{fields:?}");
        assert_eq!(
            copy.ssh_tunnel
                .as_ref()
                .and_then(|saved| saved.config.private_key_path()),
            Some(std::path::Path::new("/home/dev/identity")),
            "the saved tunnel is untouched"
        );
    }

    #[test]
    fn a_file_on_the_machine_lifts_the_refusal_of_the_one_this_computer_cannot_read() {
        let mut copy = named("/home/dev/ca-root", CarriedFileKind::TlsRootCa);
        copy.file_problems
            .push(crate::copy::files::FileProblemEntry {
                kind: CarriedFileKind::TlsRootCa,
                path: "/home/dev/ca-root".to_string(),
                problem: FileProblem::Unreadable {
                    reason: "permission denied".to_string(),
                },
            });
        on_machine(&mut copy, CarriedFileKind::TlsRootCa, "/etc/dbflux/ca.crt");

        assert!(copy.preview().refusals.is_empty());
        let (profile, _, _) = built(&copy, CopySecrets::default());
        assert!(profile.contains("/etc/dbflux/ca.crt"), "{profile}");
    }

    #[test]
    fn an_empty_or_relative_machine_path_blocks_the_copy() {
        for path in ["", "  ", "~/identity", "certs/ca.crt", "C:\\certs\\ca.crt"] {
            let mut copy = named("/home/dev/ca-root", CarriedFileKind::TlsRootCa);
            on_machine(&mut copy, CarriedFileKind::TlsRootCa, path);

            assert!(!copy.preview().can_copy(), "{path:?}");
            assert_eq!(
                build_copy_op(&copy, "shop-eu", CopySecrets::default()).unwrap_err(),
                CopyBuildError::Blocked,
                "{path:?}"
            );
        }
        assert!(is_machine_path("/etc/dbflux/ca.crt"));
    }

    #[test]
    fn a_refusal_keeps_the_file_the_machine_named() {
        let reply = |file_kind| OperatorReply::Error {
            code: error_code::INVALID_PROFILE.to_string(),
            message: "no".to_string(),
            confirmation: None,
            file_kind,
        };

        for file_kind in [None, Some(CarriedFileKind::TlsClientKey)] {
            assert_eq!(
                interpret_copy_reply(&reply(file_kind)),
                CopyOutcome::Refused {
                    code: error_code::INVALID_PROFILE.to_string(),
                    message: "no".to_string(),
                    file_kind,
                }
            );
        }
    }

    #[test]
    fn the_copy_secrets_never_print_a_file() {
        let secrets = CopySecrets {
            files: vec![(
                CarriedFileKind::TlsClientKey,
                SecretValue::new("PLANTED-KEY-BODY"),
            )],
            ..CopySecrets::default()
        };
        assert!(!format!("{secrets:?}").contains("PLANTED-KEY-BODY"));
    }
}
