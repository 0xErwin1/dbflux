use dbflux_ipc::daemon_socket::{
    ConfirmationChallenge, OperatorOp, OperatorReply, OperatorResponse, PendingApprovalSummary,
    ProfileImpact, ProfileUpdate, SecretKind, StatementConfirmation,
};

use super::*;

const CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----\nMIID\n-----END CERTIFICATE-----";
const TLS_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----";
const OPENSSH_KEY: &str =
    "-----BEGIN OPENSSH PRIVATE KEY-----\nb3Bl\n-----END OPENSSH PRIVATE KEY-----";

fn challenge(token: &str) -> ConfirmationChallenge {
    ConfirmationChallenge {
        token: token.to_string(),
        phrase: "shop-eu".to_string(),
        reasons: vec!["production_removal".to_string()],
        expires_in_ms: 120_000,
    }
}

fn error(code: &str, confirmation: Option<ConfirmationChallenge>) -> OperatorReply {
    OperatorReply::Error {
        code: code.to_string(),
        message: format!("{code} said by the machine"),
        confirmation,
        file_kind: None,
    }
}

fn pending(tool: &str) -> PendingApprovalSummary {
    PendingApprovalSummary {
        pending_id: format!("pending-{tool}"),
        actor_id: "dbflux-agent-claude".to_string(),
        connection_id: "c".to_string(),
        tool_id: tool.to_string(),
        classification: "Write".to_string(),
        status: "Pending".to_string(),
        created_at_epoch_ms: 1,
    }
}

#[test]
fn the_requests_carry_what_the_dialogs_collected() {
    assert!(matches!(
        impact_op("p"),
        OperatorOp::ProfileImpact { profile_id } if profile_id == "p"
    ));
    let confirmation = StatementConfirmation {
        token: "t".to_string(),
        phrase: "shop-eu".to_string(),
    };
    assert!(matches!(
        remove_op("p", Some(confirmation.clone())),
        OperatorOp::RemoveProfile { confirmation: Some(found), .. } if found == confirmation
    ));
    assert!(matches!(
        remove_op("p", None),
        OperatorOp::RemoveProfile {
            confirmation: None,
            ..
        }
    ));
    let OperatorOp::ReplaceSecret {
        kind,
        value,
        second_value,
        ..
    } = replace_op("p", SecretKind::TlsClientCertificate, "cert", Some("key"))
    else {
        panic!("a replacement");
    };
    assert_eq!(kind, SecretKind::TlsClientCertificate);
    assert_eq!(value.expose(), "cert");
    assert_eq!(second_value.expect("a key").expose(), "key");
}

#[test]
fn a_replace_request_never_prints_its_values() {
    let op = replace_op(
        "p",
        SecretKind::DatabasePassword,
        "a-value-6b2e",
        Some("b-value-6b2e"),
    );

    let rendered = format!("{op:?}");

    assert!(!rendered.contains("6b2e"), "{rendered}");
}

#[test]
fn the_impact_is_what_the_machine_said_or_a_refusal() {
    let impact = ProfileImpact {
        profile_id: "p".to_string(),
        name: "shop-eu".to_string(),
        driver: "postgres".to_string(),
        environment: Some("production".to_string()),
        requires_typed_confirmation: true,
        confirmation: Some(challenge("t")),
        pending_approvals: vec![pending("update_records")],
        bound_agents: Vec::new(),
        secrets: Vec::new(),
        tunnel_host: None,
        open_sessions: 0,
    };

    let read = read_impact(&OperatorReply::ProfileImpact {
        impact: Box::new(impact.clone()),
    });

    assert_eq!(read, Ok(impact));
    assert_eq!(
        read_impact(&error("unknown_profile", None)),
        Err(AdminRefusal::UnknownProfile)
    );
}

#[test]
fn a_removal_is_read_as_removed_or_as_the_refusal_the_machine_named() {
    assert_eq!(
        read_removal(&OperatorReply::ProfileRemoved {
            profile_id: "p".to_string(),
            agents_bound: 2,
            warning: Some("may not survive a crash".to_string()),
        }),
        RemovalResult::Removed {
            agents_bound: 2,
            warning: Some("may not survive a crash".to_string())
        }
    );

    let pending_refusal = OperatorReply::RemovalRefused {
        code: "approvals_pending".to_string(),
        message: "two calls".to_string(),
        pending: vec![pending("update_records"), pending("alter_table")],
    };
    let RemovalResult::Refused(AdminRefusal::ApprovalsPending { pending }) =
        read_removal(&pending_refusal)
    else {
        panic!("pending approvals refuse");
    };
    assert_eq!(pending.len(), 2);

    for (code, expected) in [
        ("secrets_locked", AdminRefusal::StoreLocked),
        ("store_not_initialized", AdminRefusal::StoreNotInitialized),
        ("unknown_profile", AdminRefusal::UnknownProfile),
        ("not_supported", AdminRefusal::NotSupported),
    ] {
        assert_eq!(
            read_removal(&error(code, None)),
            RemovalResult::Refused(expected),
            "{code}"
        );
    }
    assert_eq!(
        read_removal(&error("audit_unavailable", None)),
        RemovalResult::Refused(AdminRefusal::AuditUnavailable {
            message: "audit_unavailable said by the machine".to_string()
        })
    );
    assert!(matches!(
        read_removal(&error("something_new", None)),
        RemovalResult::Refused(AdminRefusal::Other { code, .. }) if code == "something_new"
    ));
}

#[test]
fn the_typed_confirmation_refusals_carry_the_machines_challenge() {
    assert_eq!(
        read_removal(&error("confirmation_required", Some(challenge("one")))),
        RemovalResult::Refused(AdminRefusal::ConfirmationRequired {
            challenge: Some(challenge("one"))
        })
    );
    assert_eq!(
        read_removal(&error("confirmation_refused", Some(challenge("two")))),
        RemovalResult::Refused(AdminRefusal::ConfirmationRefused {
            challenge: Some(challenge("two"))
        })
    );
    assert_eq!(
        read_removal(&error("confirmation_required", None)),
        RemovalResult::Refused(AdminRefusal::ConfirmationRequired { challenge: None })
    );
}

#[test]
fn a_replacement_is_read_as_replaced_or_as_the_refusal_the_machine_named() {
    assert_eq!(
        read_replacement(&OperatorReply::SecretReplaced {
            profile_id: "p".to_string(),
            kind: SecretKind::TunnelPassword,
            sessions_closed: 1,
            warning: None,
        }),
        ReplacementResult::Replaced {
            kind: SecretKind::TunnelPassword,
            sessions_closed: 1,
            warning: None
        }
    );
    for (code, expected) in [
        ("secrets_locked", AdminRefusal::StoreLocked),
        ("secret_not_carried", AdminRefusal::NotCarried),
    ] {
        assert_eq!(
            read_replacement(&error(code, None)),
            ReplacementResult::Refused(expected)
        );
    }
    assert!(matches!(
        read_replacement(&error("invalid_request", None)),
        ReplacementResult::Refused(AdminRefusal::InvalidValue { .. })
    ));
}

#[test]
fn an_unrelated_reply_is_never_read_as_success() {
    assert!(matches!(
        read_removal(&OperatorReply::StoreUnlocked),
        RemovalResult::Refused(AdminRefusal::Other { .. })
    ));
    assert!(matches!(
        read_replacement(&OperatorReply::StoreUnlocked),
        ReplacementResult::Refused(AdminRefusal::Other { .. })
    ));
}

#[test]
fn only_the_exact_name_answers_the_challenge() {
    assert!(typed_name_matches("shop-eu", "shop-eu"));
    assert!(!typed_name_matches("shop-eu", "shop-eu "));
    assert!(!typed_name_matches("shop-eu", "Shop-EU"));
    assert!(!typed_name_matches("shop-eu", ""));
    assert!(!typed_name_matches("", ""));
}

#[test]
fn a_value_of_the_wrong_shape_is_refused_here_and_named() {
    use ShapeProblem::*;

    assert_eq!(
        check_replacement_shape(SecretKind::DatabasePassword, "", None),
        Err(Empty)
    );
    assert_eq!(
        check_replacement_shape(SecretKind::DatabasePassword, "with spaces ok", None),
        Ok(())
    );
    assert_eq!(
        check_replacement_shape(SecretKind::TlsClientCertificate, "nope", Some(TLS_KEY)),
        Err(NotACertificate)
    );
    assert_eq!(
        check_replacement_shape(SecretKind::TlsClientCertificate, CERTIFICATE, None),
        Err(MissingKey)
    );
    assert_eq!(
        check_replacement_shape(
            SecretKind::TlsClientCertificate,
            CERTIFICATE,
            Some(OPENSSH_KEY)
        ),
        Err(NotATlsKey),
        "an OpenSSH key is not a PEM key a TLS client can use"
    );
    assert_eq!(
        check_replacement_shape(SecretKind::TlsClientCertificate, CERTIFICATE, Some(TLS_KEY)),
        Ok(())
    );
    assert_eq!(
        check_replacement_shape(SecretKind::TunnelPrivateKey, "ssh-rsa AAAA", None),
        Err(NotAPrivateKey)
    );
    assert_eq!(
        check_replacement_shape(SecretKind::TunnelPrivateKey, OPENSSH_KEY, Some("")),
        Err(EmptyPassphrase)
    );
    assert_eq!(
        check_replacement_shape(SecretKind::TunnelPrivateKey, OPENSSH_KEY, Some("pass")),
        Ok(())
    );
    assert_eq!(
        check_replacement_shape(SecretKind::TunnelPrivateKey, OPENSSH_KEY, None),
        Ok(())
    );
}

#[test]
fn reading_and_updating_a_connection_are_asked_and_read() {
    use dbflux_ipc::daemon_socket::{ProfileSettings, StoredCredential};

    assert!(matches!(
        read_profile_op("p"),
        OperatorOp::ReadProfile { profile_id } if profile_id == "p"
    ));
    let update = ProfileUpdate {
        cleared: vec!["password".to_string()],
        ..ProfileUpdate::default()
    };
    assert!(matches!(
        update_op(update),
        OperatorOp::UpdateProfile { update } if update.cleared == ["password"]
    ));

    let settings = ProfileSettings {
        profile: serde_json::json!({"name": "shop"}),
        proxy_profile: None,
        stored: vec![StoredCredential {
            name: "password".to_string(),
            stored: Some(true),
        }],
        auth_profile_name: None,
    };
    assert_eq!(
        read_profile_settings(&OperatorReply::ProfileSettings {
            settings: Box::new(settings.clone())
        }),
        Ok(settings)
    );
    assert_eq!(
        read_profile_settings(&error("unknown_profile", None)),
        Err(AdminRefusal::UnknownProfile)
    );

    assert_eq!(
        read_update(&OperatorReply::ProfileUpdated {
            profile_id: "p".to_string(),
            sessions_closed: 2,
            warning: None,
            auth_profile_name: Some("dev".to_string()),
            auth_profile_added: Some(true),
        }),
        UpdateResult::Updated {
            sessions_closed: 2,
            warning: None,
            auth_profile: Some(crate::copy::CopiedAuthProfile {
                name: "dev".to_string(),
                added: true,
            }),
        }
    );
    assert_eq!(
        read_update(&OperatorReply::Error {
            code: "invalid_profile".to_string(),
            message: "why".to_string(),
            confirmation: None,
            file_kind: Some(dbflux_core::CarriedFileKind::TlsRootCa),
        }),
        UpdateResult::Refused {
            refusal: AdminRefusal::Other {
                code: "invalid_profile".to_string(),
                message: "why".to_string(),
            },
            file_kind: Some(dbflux_core::CarriedFileKind::TlsRootCa),
        }
    );
}

#[test]
fn the_connection_form_requests_name_what_they_ask_for() {
    let update = ProfileUpdate {
        profile: serde_json::json!({"id": "p"}),
        ..ProfileUpdate::default()
    };
    assert!(matches!(
        test_op("t-1", true, update),
        OperatorOp::TestProfile { test_id, stored: true, settings }
            if test_id == "t-1" && settings.profile["id"] == "p"
    ));
    assert!(matches!(
        cancel_test_op("t-1"),
        OperatorOp::CancelProfileTest { test_id } if test_id == "t-1"
    ));
    assert!(matches!(list_drivers_op(), OperatorOp::ListDrivers));
}

#[test]
fn a_test_is_read_as_a_success_a_needed_login_or_a_refusal() {
    assert_eq!(
        read_test(&OperatorReply::ProfileTested {
            test_id: "t".to_string(),
            rtt_ms: Some(7),
        }),
        TestResult::Succeeded { rtt_ms: Some(7) }
    );
    assert_eq!(
        read_test(&OperatorReply::LoginRequired {
            code: "login_required".to_string(),
            message: "sign in".to_string(),
            auth_profile: "dev".to_string(),
        }),
        TestResult::LoginRequired {
            auth_profile: "dev".to_string(),
            message: "sign in".to_string(),
        }
    );
    assert_eq!(
        read_test(&OperatorResponse::error(1, "connect_failed", "the database said no").reply),
        TestResult::Failed {
            refusal: AdminRefusal::Other {
                code: "connect_failed".to_string(),
                message: "the database said no".to_string(),
            },
            file_kind: None,
        }
    );
}

#[test]
fn the_drivers_of_a_machine_are_read_from_its_answer() {
    assert!(matches!(
        read_drivers(&OperatorReply::Drivers {
            drivers: Vec::new()
        }),
        Ok(drivers) if drivers.is_empty()
    ));
    assert!(matches!(
        read_drivers(&OperatorResponse::error(1, "not_supported", "no").reply),
        Err(AdminRefusal::NotSupported)
    ));
}
