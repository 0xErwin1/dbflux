//! Administering the connections of the machine from the desktop: what a
//! removal or a replacement would touch, removing a connection with what is
//! stored for it, and overwriting one stored credential.
//!
//! The desktop sends one request and the daemon decides. Every state-changing
//! operation here follows the same order, which is what the operator reads in
//! the dialogs:
//!
//! 1. the refusals that need nothing written: the shape of the value, the
//!    credential kind the connection does not carry, the typed confirmation of
//!    a production connection, pending approvals, a locked store;
//! 2. the audit row, written first and required: a row that cannot be written
//!    means nothing was applied;
//! 3. the change itself, which the connection's own end cannot interrupt;
//! 4. the sessions of the connection are closed and the push events go out.
//!
//! No credential value reaches a log, an audit row, an error or a reply. A
//! value arrives as a [`SecretValue`](dbflux_ipc::daemon_socket::SecretValue),
//! is checked for its shape without being quoted, moves into the store's
//! zeroizing strings, and is dropped there.
//!
//! Policy assignments are reported and never edited: an assignment to a
//! removed connection stays and matches nothing, so the agents bound to it
//! are refused on their next call because the connection no longer exists.
//!
//! The agent socket keeps its own per-client connections; closing those needs
//! a seam in the MCP server crate, so a connection an agent already opened
//! keeps the credential it connected with until that session ends.

mod agents;
mod audit;
mod challenge;
mod drivers;
mod impact;
mod read;
mod remove;
mod replace;
mod slots;
mod stored;
mod test_connection;
mod update;
mod withheld;

pub use agents::AgentSessions;
pub(super) use challenge::RemovalChallenges;

use dbflux_core::{AccessKind, ConnectionEnvironment, ConnectionProfile, ProxyProfile};
use uuid::Uuid;

use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply, error_code};

use super::sessions::close_session_connection;
use super::{ChannelError, ClientFeatures, ConnectionIdentity, OperatorServer, lock_or_recover};

/// Whether removing `profile` needs its name typed.
pub(super) fn is_production(profile: &ConnectionProfile) -> bool {
    profile.environment == Some(ConnectionEnvironment::Production)
}

impl OperatorServer {
    /// Serves one of the profile administration operations, for a connection
    /// that declared the capability it needs.
    pub(super) async fn handle_profile_admin_op(
        &self,
        identity: ConnectionIdentity,
        features: ClientFeatures,
        op: OperatorOp,
    ) -> Result<OperatorReply, ChannelError> {
        let (declared, capability) = match op {
            OperatorOp::ListDrivers | OperatorOp::CancelProfileTest { .. } => {
                (features.connection_form, "connection_form")
            }
            OperatorOp::ReadProfile { .. } | OperatorOp::UpdateProfile { .. } => {
                (features.profile_edit, "profile_edit")
            }
            _ => (features.profile_admin, "profile_admin"),
        };
        if !declared {
            return Err(ChannelError::new(
                error_code::NOT_SUPPORTED,
                format!(
                    "this connection did not declare the {capability} capability in its hello, \
                     so the daemon does not administer connections on it"
                ),
            ));
        }
        match op {
            OperatorOp::ProfileImpact { profile_id } => {
                let impact = self.profile_impact(identity, features, &profile_id).await?;
                Ok(OperatorReply::ProfileImpact {
                    impact: Box::new(impact),
                })
            }
            OperatorOp::RemoveProfile {
                profile_id,
                confirmation,
            } => match self
                .remove_profile(identity, features, &profile_id, confirmation)
                .await?
            {
                remove::Removal::Removed {
                    agents_bound,
                    warning,
                } => Ok(OperatorReply::ProfileRemoved {
                    profile_id,
                    agents_bound,
                    warning,
                }),
                remove::Removal::ApprovalsPending(pending) => Ok(OperatorReply::RemovalRefused {
                    code: error_code::APPROVALS_PENDING.to_string(),
                    message: format!(
                        "{} execution(s) are waiting for a person on this connection; decide \
                         them and remove it again. Nothing was removed.",
                        pending.len()
                    ),
                    pending,
                }),
            },
            OperatorOp::ReplaceSecret {
                profile_id,
                kind,
                value,
                second_value,
            } => {
                let replaced = self
                    .replace_secret(identity.uid, &profile_id, kind, value, second_value)
                    .await?;
                Ok(OperatorReply::SecretReplaced {
                    profile_id,
                    kind: replaced.kind,
                    sessions_closed: replaced.sessions_closed,
                    warning: replaced.warning,
                })
            }
            OperatorOp::ListDrivers => Ok(OperatorReply::Drivers {
                drivers: self.served_drivers(),
            }),
            OperatorOp::CancelProfileTest { test_id } => {
                self.cancel_test(identity.connection_id, &test_id)?;
                Ok(OperatorReply::ProfileTestCancelled { test_id })
            }
            OperatorOp::ReadProfile { profile_id } => Ok(OperatorReply::ProfileSettings {
                settings: Box::new(self.read_profile(&profile_id).await?),
            }),
            OperatorOp::UpdateProfile { update } => {
                let updated = self.update_profile(identity.uid, features, *update).await?;
                let (auth_profile_name, auth_profile_added) = updated
                    .auth
                    .map_or((None, None), |(name, added)| (Some(name), Some(added)));
                Ok(OperatorReply::ProfileUpdated {
                    profile_id: updated.profile_id,
                    sessions_closed: updated.sessions_closed,
                    warning: updated.warning,
                    auth_profile_name,
                    auth_profile_added,
                })
            }
            _ => Err(ChannelError::new(
                error_code::INTERNAL,
                "this operation is not a profile administration operation",
            )),
        }
    }

    /// Closes every open operator session of `profile_id`, and the agents'
    /// sessions on it, and returns how many there were. A statement still running keeps its connection until
    /// it ends; the session itself is gone at once.
    pub(super) async fn close_profile_sessions(&self, profile_id: &str) -> u32 {
        let sessions: Vec<_> = {
            let mut registry = lock_or_recover(&self.sessions);
            let ids: Vec<String> = registry
                .iter()
                .filter(|(_, session)| session.profile_id == profile_id)
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|id| registry.remove(&id).map(|session| (id, session)))
                .collect()
        };
        let mut count = u32::try_from(sessions.len()).unwrap_or(u32::MAX);
        for (session_id, session) in sessions {
            self.end_transfers(&session_id).await;
            close_session_connection(session).await;
        }
        if let Some(agents) = &self.agent_sessions {
            count = count.saturating_add(agents.close_sessions_of(profile_id).await);
        }
        count
    }

    /// The profile `profile_id` names, or the refusal that says there is none.
    async fn admin_profile(&self, profile_id: &str) -> Result<ConnectionProfile, ChannelError> {
        let uuid = Uuid::parse_str(profile_id).map_err(|_| {
            ChannelError::new(
                error_code::UNKNOWN_PROFILE,
                format!("'{profile_id}' is not a profile id"),
            )
        })?;
        self.state
            .profile_manager
            .read()
            .await
            .find_by_id(uuid)
            .cloned()
            .ok_or_else(|| {
                ChannelError::new(
                    error_code::UNKNOWN_PROFILE,
                    format!("no profile with id {profile_id}"),
                )
            })
    }
}

/// The id of the saved proxy `profile` goes through.
fn proxy_of(profile: &ConnectionProfile) -> Option<Uuid> {
    match profile.access_kind {
        Some(AccessKind::Proxy { proxy_profile_id }) => Some(proxy_profile_id),
        _ => profile.proxy_profile_id,
    }
}

impl OperatorServer {
    /// The row of the saved proxy `profile` goes through, when it has one.
    async fn saved_proxy(
        &self,
        profile: &ConnectionProfile,
    ) -> Result<Option<ProxyProfile>, ChannelError> {
        let (Some(proxy_id), Some(path)) =
            (proxy_of(profile), self.state.profile_store_path.clone())
        else {
            return Ok(None);
        };
        let internal = |reason: String| {
            ChannelError::new(
                error_code::INTERNAL,
                format!("the saved proxy could not be read: {reason}"),
            )
        };
        tokio::task::spawn_blocking(move || {
            dbflux_app::config_loader::load_proxy_profile_at(&path, proxy_id)
        })
        .await
        .map_err(|error| internal(error.to_string()))?
        .map_err(|error| internal(error.to_string()))
    }
}
