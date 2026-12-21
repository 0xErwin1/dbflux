//! The shapes of the profile administration operations: what a linked
//! machine tells the desktop about a connection before it is removed or one
//! of its stored credentials is replaced, and the kinds a replacement names.
//!
//! None of these carries a credential value. The request that replaces one
//! carries it as a [`SecretValue`](super::SecretValue), and nothing here is
//! ever sent back with one.

use serde::{Deserialize, Serialize};

use super::{ConfirmationChallenge, PendingApprovalSummary};

/// One stored credential a connection can carry, as `replace_secret` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecretKind {
    /// The database password, used for every session on the connection.
    DatabasePassword,
    /// The password of the connection's inline SSH tunnel.
    TunnelPassword,
    /// The private key of the connection's inline SSH tunnel, as key text.
    /// The request's `second_value` is the key's passphrase when it has one.
    TunnelPrivateKey,
    /// The password of the proxy the connection goes through.
    ProxyPassword,
    /// The TLS client certificate (the request's `value`) and its key (the
    /// request's `second_value`), replaced together so a certificate never
    /// pairs with the wrong key.
    TlsClientCertificate,
}

impl SecretKind {
    /// Every kind, in the order the desktop lists them.
    pub const ALL: [SecretKind; 5] = [
        Self::DatabasePassword,
        Self::TunnelPassword,
        Self::TunnelPrivateKey,
        Self::ProxyPassword,
        Self::TlsClientCertificate,
    ];

    /// The name the kind has on the wire, for audit rows and messages.
    pub fn wire_name(self) -> &'static str {
        match self {
            Self::DatabasePassword => "database_password",
            Self::TunnelPassword => "tunnel_password",
            Self::TunnelPrivateKey => "tunnel_private_key",
            Self::ProxyPassword => "proxy_password",
            Self::TlsClientCertificate => "tls_client_certificate",
        }
    }
}

/// One slot a connection carries, without its value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileSecretSlot {
    pub kind: SecretKind,
    /// Whether the store holds a value for it now. `None` while the store is
    /// locked: the entries cannot be read to say.
    pub stored: Option<bool>,
    /// What the slot belongs to, in words the operator knows: the database
    /// user and host, the tunnel's user and host. Never a value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// An agent bound to a connection by a policy assignment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundAgent {
    pub actor_id: String,
    /// The name the client is registered under, when it is a trusted client.
    pub label: Option<String>,
    pub role_ids: Vec<String>,
    pub policy_ids: Vec<String>,
    /// Whether a policy of the assignment sends some of the agent's calls to
    /// approval.
    pub asks_approval: bool,
}

/// What removing a connection or replacing one of its credentials would
/// touch, read without changing anything.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileImpact {
    pub profile_id: String,
    pub name: String,
    pub driver: String,
    pub environment: Option<String>,
    /// Whether removing the connection needs its name typed: it is a
    /// production connection.
    pub requires_typed_confirmation: bool,
    /// The challenge that answers it, issued for a client that declared
    /// `typed_confirmation`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation: Option<ConfirmationChallenge>,
    /// The executions waiting for a person on this connection.
    pub pending_approvals: Vec<PendingApprovalSummary>,
    /// The agents a policy assignment binds to this connection.
    pub bound_agents: Vec<BoundAgent>,
    /// The credentials this connection carries.
    pub secrets: Vec<ProfileSecretSlot>,
    /// The host of the inline SSH tunnel only this connection uses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tunnel_host: Option<String>,
    /// How many operator sessions are open on this connection.
    pub open_sessions: u32,
}
