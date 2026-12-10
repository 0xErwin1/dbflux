use std::collections::BTreeMap;

use super::DaemonSocketError;

/// The one client id a kernel-attested uid stands for (C2').
///
/// There is deliberately no method that takes a client-supplied id: the only
/// identity input in daemon mode is the uid the kernel reports for a peer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UidIdentityMap {
    client_id_by_uid: BTreeMap<u32, String>,
}

impl UidIdentityMap {
    /// Builds the map, refusing a configuration where one uid would get two
    /// client ids or one client id two uids (C2').
    pub fn new<S: Into<String>>(
        entries: impl IntoIterator<Item = (u32, S)>,
    ) -> Result<Self, DaemonSocketError> {
        let mut map = Self::default();
        for (uid, client_id) in entries {
            map.register(uid, client_id)?;
        }
        Ok(map)
    }

    /// Registers one uid for one client id, keeping the same one-to-one rule as
    /// [`Self::new`] when a client is added later.
    pub fn register(
        &mut self,
        uid: u32,
        client_id: impl Into<String>,
    ) -> Result<(), DaemonSocketError> {
        let client_id = client_id.into();
        if let Some(problem) = client_id_problem(&client_id) {
            return Err(DaemonSocketError::InvalidClientId { client_id, problem });
        }
        if self.client_id_by_uid.contains_key(&uid) {
            return Err(DaemonSocketError::DuplicateUid { uid });
        }
        if self
            .client_id_by_uid
            .values()
            .any(|known| known == &client_id)
        {
            return Err(DaemonSocketError::DuplicateClientId { client_id });
        }
        self.client_id_by_uid.insert(uid, client_id);
        Ok(())
    }

    /// The client id a kernel-attested uid stands for.
    pub fn client_id_for(&self, uid: u32) -> Result<&str, DaemonSocketError> {
        self.client_id_by_uid
            .get(&uid)
            .map(String::as_str)
            .ok_or(DaemonSocketError::UnknownUid { uid })
    }

    /// The uids that own a client id, which is what a [`crate::daemon_socket::PeerPolicy`]
    /// allows.
    pub(crate) fn uids(&self) -> impl Iterator<Item = u32> + '_ {
        self.client_id_by_uid.keys().copied()
    }

    pub fn len(&self) -> usize {
        self.client_id_by_uid.len()
    }

    pub fn is_empty(&self) -> bool {
        self.client_id_by_uid.is_empty()
    }
}

/// A client id is a name the daemon logs and audits, so it must be printed as
/// it was registered: no empty id, no whitespace that makes one identity read as
/// two, no control bytes.
fn client_id_problem(client_id: &str) -> Option<&'static str> {
    if client_id.is_empty() {
        Some("the client id is empty")
    } else if client_id.chars().any(char::is_whitespace) {
        Some("the client id must not contain whitespace")
    } else if client_id.chars().any(char::is_control) {
        Some("the client id must not contain control characters")
    } else {
        None
    }
}
