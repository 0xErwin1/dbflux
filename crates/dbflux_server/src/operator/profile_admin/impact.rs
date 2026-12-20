//! `profile_impact`: what removing a connection or replacing one of its
//! credentials would touch, read without changing or writing anything. The
//! desktop shows it in the dialog before the operator confirms.

use dbflux_ipc::daemon_socket::ProfileImpact;

use super::is_production;
use crate::operator::{
    ChannelError, ClientFeatures, ConnectionIdentity, OperatorServer, lock_or_recover,
};

impl OperatorServer {
    pub(in crate::operator) async fn profile_impact(
        &self,
        identity: ConnectionIdentity,
        features: ClientFeatures,
        profile_id: &str,
    ) -> Result<ProfileImpact, ChannelError> {
        let profile = self.admin_profile(profile_id).await?;
        let pending_approvals = self.pending_for(profile_id).await?;
        let bound_agents = self.bound_agents(profile_id).await;
        let secrets = self.secret_slots(&profile).await;
        let requires_typed_confirmation = is_production(&profile);
        let confirmation = if requires_typed_confirmation {
            self.issue_removal_challenge(identity, features, &profile)
        } else {
            None
        };
        let open_sessions = lock_or_recover(&self.sessions)
            .values()
            .filter(|session| session.profile_id == profile_id)
            .count();

        Ok(ProfileImpact {
            profile_id: profile_id.to_string(),
            name: profile.name.clone(),
            driver: profile.driver_id(),
            environment: profile
                .environment
                .map(|environment| environment.as_str().to_string()),
            requires_typed_confirmation,
            confirmation,
            pending_approvals,
            bound_agents,
            secrets,
            tunnel_host: profile
                .config
                .ssh_tunnel()
                .map(|tunnel| tunnel.host.clone()),
            open_sessions: u32::try_from(open_sessions).unwrap_or(u32::MAX),
        })
    }
}
