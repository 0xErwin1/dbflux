use crate::{AuthProfile, ConnectionProfile, DbError, FormValues};

/// Per-connection state supplied by a driver. Never serialized with a saved profile.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ConnectionRuntime {
    /// Non-secret driver parameters resolved from the selected authentication profile.
    pub auth_parameters: FormValues,
    /// Local forwarding port when the driver must retain the original endpoint.
    pub tunnel_port: Option<u16>,
}

/// A driver that supplies its own password can bind its signing identity and
/// choose the remote endpoint after the pipeline has resolved all value references.
pub trait GeneratedPassword: Send + Sync {
    /// Bind the database identity before opening access. Return a profile when
    /// the pipeline must authenticate it separately from the access identity.
    fn bind_auth_profile(
        &self,
        profile: &mut ConnectionProfile,
        access_auth: Option<&AuthProfile>,
        profiles: &[AuthProfile],
    ) -> Result<Option<AuthProfile>, DbError>;

    /// Original host and port for the access manager, before any local forwarding.
    fn remote_endpoint(&self, profile: &ConnectionProfile) -> Result<(String, u16), DbError>;
}
