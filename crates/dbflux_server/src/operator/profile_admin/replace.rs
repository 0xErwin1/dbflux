//! `replace_secret`: overwriting one stored credential of a connection.
//!
//! The order is the one the dialog promises: the shape of the value is
//! checked without quoting it, the connection must carry that kind, the store
//! must be unlocked, the audit row is written, and only then is the store
//! written. Open sessions of the connection are closed afterwards, so the next
//! connection resolves the new value; executions waiting for approval resolve
//! it when they run.

use dbflux_core::ConnectionProfile;
use dbflux_ipc::daemon_socket::{OperatorEvent, SecretKind, SecretValue, error_code};
use secrecy::SecretString;

use super::audit;
use super::slots::{
    DATABASE_PASSWORD_ENTRY, TLS_CLIENT_CERT_ENTRY, TLS_CLIENT_KEY_ENTRY, TUNNEL_PRIVATE_KEY_ENTRY,
    carried_kinds,
};
use crate::operator::tasks::run_to_completion;
use crate::operator::{
    ChannelError, OperatorServer, PROXY_SECRET_ENTRY, SSH_SECRET_ENTRY, audit as operator_audit,
};
use crate::store::StoreError;

/// What a replacement did.
#[derive(Debug)]
pub(in crate::operator) struct ReplacedSecret {
    pub(in crate::operator) kind: SecretKind,
    pub(in crate::operator) sessions_closed: u32,
    pub(in crate::operator) warning: Option<String>,
}

/// The entries one replacement writes, and the ones it takes away. The values
/// are `SecretString`s, which zeroize when dropped.
struct Plan {
    set: Vec<(&'static str, SecretString)>,
    remove: Vec<&'static str>,
}

fn is_pem_block(text: &str, accepted_labels: &[&str]) -> bool {
    let trimmed = text.trim();
    accepted_labels.iter().any(|label| {
        trimmed.starts_with(&format!("-----BEGIN {label}-----"))
            && trimmed.ends_with(&format!("-----END {label}-----"))
    })
}

const TLS_KEY_LABELS: [&str; 3] = ["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"];
const SSH_KEY_LABELS: [&str; 4] = [
    "OPENSSH PRIVATE KEY",
    "PRIVATE KEY",
    "RSA PRIVATE KEY",
    "EC PRIVATE KEY",
];

/// Checks the shape of a replacement without quoting any of it: the reason
/// names the field and the rule, never the content.
fn check_shape(
    kind: SecretKind,
    value: &SecretValue,
    second_value: Option<&SecretValue>,
) -> Result<(), String> {
    let too_large = |name: &str, text: &str| {
        (text.len() > crate::store::MAX_SECRET_BYTES).then(|| {
            format!(
                "the {name} is longer than the {} bytes the store accepts",
                crate::store::MAX_SECRET_BYTES
            )
        })
    };
    if value.expose().is_empty() {
        return Err("the new value is empty".to_string());
    }
    if let Some(reason) = too_large("new value", value.expose()) {
        return Err(reason);
    }
    if let Some(second) = second_value
        && let Some(reason) = too_large("second value", second.expose())
    {
        return Err(reason);
    }
    match kind {
        SecretKind::DatabasePassword | SecretKind::TunnelPassword | SecretKind::ProxyPassword => {
            if second_value.is_some() {
                return Err(format!(
                    "the {} takes one value; a second value was sent",
                    kind.wire_name()
                ));
            }
            Ok(())
        }
        SecretKind::TunnelPrivateKey => {
            if !is_pem_block(value.expose(), &SSH_KEY_LABELS) {
                return Err(
                    "the new key is not PEM text: it must start with a '-----BEGIN ... PRIVATE \
                     KEY-----' line and end with its '-----END' line"
                        .to_string(),
                );
            }
            if second_value.is_some_and(|passphrase| passphrase.expose().is_empty()) {
                return Err(
                    "the key's passphrase is empty; omit it for a key without one".to_string(),
                );
            }
            Ok(())
        }
        SecretKind::TlsClientCertificate => {
            if !is_pem_block(value.expose(), &["CERTIFICATE"]) {
                return Err("the new certificate is not PEM text: it must start with \
                     '-----BEGIN CERTIFICATE-----' and end with '-----END CERTIFICATE-----'"
                    .to_string());
            }
            let Some(key) = second_value else {
                return Err(
                    "a client certificate is replaced together with its key; the key is missing"
                        .to_string(),
                );
            };
            if !is_pem_block(key.expose(), &TLS_KEY_LABELS) {
                return Err(
                    "the new key is not a PEM key a TLS client can use: it must start with \
                     '-----BEGIN PRIVATE KEY-----' (or the RSA or EC form) and end with its \
                     '-----END' line"
                        .to_string(),
                );
            }
            Ok(())
        }
    }
}

/// The store writes a replacement of `kind` makes.
fn plan_of(kind: SecretKind, value: &SecretValue, second_value: Option<&SecretValue>) -> Plan {
    let secret = |value: &SecretValue| SecretString::from(value.expose());
    match kind {
        SecretKind::DatabasePassword => Plan {
            set: vec![(DATABASE_PASSWORD_ENTRY, secret(value))],
            remove: Vec::new(),
        },
        SecretKind::TunnelPassword => Plan {
            set: vec![(SSH_SECRET_ENTRY, secret(value))],
            remove: Vec::new(),
        },
        SecretKind::ProxyPassword => Plan {
            set: vec![(PROXY_SECRET_ENTRY, secret(value))],
            remove: Vec::new(),
        },
        SecretKind::TunnelPrivateKey => {
            let mut set = vec![(TUNNEL_PRIVATE_KEY_ENTRY, secret(value))];
            let mut remove = Vec::new();
            // A key without a passphrase must not keep the old key's one.
            match second_value {
                Some(passphrase) => set.push((SSH_SECRET_ENTRY, secret(passphrase))),
                None => remove.push(SSH_SECRET_ENTRY),
            }
            Plan { set, remove }
        }
        SecretKind::TlsClientCertificate => Plan {
            set: vec![
                (TLS_CLIENT_CERT_ENTRY, secret(value)),
                (
                    TLS_CLIENT_KEY_ENTRY,
                    second_value
                        .map(secret)
                        .unwrap_or_else(|| SecretString::from("")),
                ),
            ],
            remove: Vec::new(),
        },
    }
}

impl OperatorServer {
    pub(in crate::operator) async fn replace_secret(
        &self,
        uid: u32,
        profile_id: &str,
        kind: SecretKind,
        value: SecretValue,
        second_value: Option<SecretValue>,
    ) -> Result<ReplacedSecret, ChannelError> {
        let profile = self.admin_profile(profile_id).await?;

        if let Err(reason) = check_shape(kind, &value, second_value.as_ref()) {
            return Err(self
                .refuse_replacement(uid, profile_id, kind, error_code::INVALID_REQUEST, reason)
                .await);
        }
        let proxy_authenticates = self.proxy_authenticates(&profile).await;
        if !carried_kinds(&profile, proxy_authenticates).contains(&kind) {
            return Err(self.refuse_not_carried(uid, &profile, kind).await);
        }
        if let Err(refusal) = self.require_writable_store("replacing a stored credential") {
            return Err(self
                .refuse_replacement(uid, profile_id, kind, refusal.code, refusal.message)
                .await);
        }

        let plan = plan_of(kind, &value, second_value.as_ref());
        drop(value);
        drop(second_value);
        let finishing = self.clone_shallow();
        run_to_completion(
            async move { finishing.finish_replacement(uid, profile, kind, plan).await },
        )
        .await
        .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
    }

    /// Under the registry's write lock: checks the connection again, writes
    /// the required audit row, then the store. Then closes the connection's
    /// sessions and announces the change.
    async fn finish_replacement(
        &self,
        uid: u32,
        profile: ConnectionProfile,
        kind: SecretKind,
        plan: Plan,
    ) -> Result<ReplacedSecret, ChannelError> {
        let manager = self.state.profile_manager.write().await;
        let Some(profile) = manager.find_by_id(profile.id).cloned() else {
            return Err(ChannelError::new(
                error_code::UNKNOWN_PROFILE,
                format!("no profile with id {}", profile.id),
            ));
        };
        let proxy_authenticates = self.proxy_authenticates(&profile).await;
        if !carried_kinds(&profile, proxy_authenticates).contains(&kind) {
            return Err(self.refuse_not_carried(uid, &profile, kind).await);
        }
        if let Err(failure) = operator_audit::write_required(
            &self.state,
            audit::replacement_event(uid, &profile, kind),
            "the replacement of a stored credential",
        )
        .await
        {
            return Err(ChannelError::new(error_code::AUDIT_UNAVAILABLE, failure));
        }

        let store = self.store.clone();
        let profile_id = profile.id.to_string();
        let written = tokio::task::spawn_blocking(move || {
            let batch: Vec<(&str, &SecretString)> = plan
                .set
                .iter()
                .map(|(name, value)| (*name, value))
                .collect();
            store.set_batch_removing(&profile_id, &batch, &plan.remove)
        })
        .await
        .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
        let warning = match written {
            Ok(()) => None,
            Err(error @ StoreError::NotDurable { .. }) => {
                log::warn!(
                    "a replaced credential of {} is in place but not durable: {error}",
                    profile.id
                );
                Some(format!(
                    "the replacement was applied and is kept, but it may not survive a crash: \
                     {error}"
                ))
            }
            Err(error) => {
                let code = if crate::store::secrets_locked_message(&error).is_some() {
                    error_code::SECRETS_LOCKED
                } else {
                    error_code::INTERNAL
                };
                operator_audit::write(
                    &self.state,
                    audit::replacement_refused_event(uid, &profile.id.to_string(), kind, code),
                    "unable to record the failed replacement",
                )
                .await;
                return Err(ChannelError::new(
                    code,
                    format!("the stored credential was not replaced: {error}"),
                ));
            }
        };

        drop(manager);

        let sessions_closed = self.close_profile_sessions(&profile.id.to_string()).await;
        self.events.announce(&OperatorEvent::SecretReplaced {
            profile_id: profile.id.to_string(),
            kind,
        });
        Ok(ReplacedSecret {
            kind,
            sessions_closed,
            warning,
        })
    }

    async fn refuse_not_carried(
        &self,
        uid: u32,
        profile: &ConnectionProfile,
        kind: SecretKind,
    ) -> ChannelError {
        self.refuse_replacement(
            uid,
            &profile.id.to_string(),
            kind,
            error_code::SECRET_NOT_CARRIED,
            format!(
                "the connection '{}' does not carry a {}; nothing was stored",
                profile.name,
                kind.wire_name()
            ),
        )
        .await
    }

    async fn refuse_replacement(
        &self,
        uid: u32,
        profile_id: &str,
        kind: SecretKind,
        code: &'static str,
        message: String,
    ) -> ChannelError {
        operator_audit::write(
            &self.state,
            audit::replacement_refused_event(uid, profile_id, kind, code),
            "unable to record the refused replacement",
        )
        .await;
        ChannelError::new(code, message)
    }
}
