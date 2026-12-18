use crate::{AuthProfile, ConnectionProfile, DbError, FormValues};

/// Per-connection state supplied by a driver. Never serialized with a saved profile.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ConnectionRuntime {
    /// Non-secret driver parameters resolved from the selected authentication profile.
    pub auth_parameters: FormValues,
    /// Local forwarding port when the driver must retain the original endpoint.
    pub tunnel_port: Option<u16>,
    /// Set when the connection's queries run on another machine, so the UI can
    /// say where they run without knowing which driver or transport carries them.
    pub origin: Option<ConnectionOrigin>,
}

/// Where a connection's statements run when it is not this computer.
///
/// The origin enforces its own safety rules (environment, read-only and
/// confirmations) and the desktop shows them, so a profile with an origin is
/// not gated a second time locally.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionOrigin {
    pub machine_id: String,
    pub machine_name: String,
    /// The profile's id on that machine.
    pub profile_id: String,
}

impl ConnectionOrigin {
    /// The id the desktop gives the profile, derived from the machine and the
    /// remote id together so two machines that share a remote id, or a remote
    /// id equal to a local profile's, never collide.
    pub fn local_profile_id(&self) -> uuid::Uuid {
        const NAMESPACE: uuid::Uuid =
            uuid::Uuid::from_u128(0x6d61_6368_696e_652d_7072_6f66_696c_6531);
        let mut name = Vec::with_capacity(self.machine_id.len() + self.profile_id.len() + 1);
        name.extend_from_slice(self.machine_id.as_bytes());
        name.push(0);
        name.extend_from_slice(self.profile_id.as_bytes());
        uuid::Uuid::new_v5(&NAMESPACE, &name)
    }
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

#[cfg(test)]
mod origin_tests {
    use super::*;

    fn origin(machine: &str, profile: &str) -> ConnectionOrigin {
        ConnectionOrigin {
            machine_id: machine.to_string(),
            machine_name: "vps".to_string(),
            profile_id: profile.to_string(),
        }
    }

    #[test]
    fn the_local_id_is_stable_for_the_same_machine_and_profile() {
        assert_eq!(
            origin("m1", "p1").local_profile_id(),
            origin("m1", "p1").local_profile_id()
        );
    }

    #[test]
    fn two_machines_sharing_a_remote_id_get_different_local_ids() {
        assert_ne!(
            origin("m1", "p1").local_profile_id(),
            origin("m2", "p1").local_profile_id()
        );
    }

    #[test]
    fn the_split_between_machine_and_profile_is_part_of_the_key() {
        assert_ne!(
            origin("ab", "c").local_profile_id(),
            origin("a", "bc").local_profile_id()
        );
    }
}
