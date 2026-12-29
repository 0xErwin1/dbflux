//! The shapes of reading and editing a connection that lives on a linked
//! machine.
//!
//! A read says which credentials and files are stored, never what they hold.
//! An update sends the new settings, only the values that were replaced, and
//! the names of the stored ones the operator cleared.

use serde::{Deserialize, Serialize};

use super::{CarriedAuthProfile, OperatorSecret};

/// One credential or file of a connection, without its value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredCredential {
    /// The name it travels under in `copy_profile` and `update_profile`
    /// (`password`, `ssh_secret`, `proxy_secret`, `ssh_private_key`, ...).
    pub name: String,
    /// `None` while the store is locked.
    pub stored: Option<bool>,
}

/// A connection of the machine, as `read_profile` answers it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProfileSettings {
    /// The `ConnectionProfile` as JSON, without hooks, without references into
    /// the machine's store and without any literal secret.
    pub profile: serde_json::Value,
    /// The saved proxy (`ProxyProfile` as JSON) the connection goes through.
    pub proxy_profile: Option<serde_json::Value>,
    pub stored: Vec<StoredCredential>,
    /// The name, on the machine, of the auth profile the connection uses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_profile_name: Option<String>,
}

/// The new settings of a connection, under the id it already has.
///
/// The fields beside `cleared` mean what they mean in `copy_profile`; what
/// they do not replace or clear is kept while the new settings still use it.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct ProfileUpdate {
    pub profile: serde_json::Value,
    #[serde(default)]
    pub secrets: Vec<OperatorSecret>,
    /// The stored credentials and files the operator cleared, by name.
    #[serde(default)]
    pub cleared: Vec<String>,
    #[serde(default)]
    pub bastion_host_key: Option<String>,
    #[serde(default)]
    pub ssh_tunnel_profile: Option<serde_json::Value>,
    #[serde(default)]
    pub proxy_profile: Option<serde_json::Value>,
    #[serde(default)]
    pub auth_profile: Option<Box<CarriedAuthProfile>>,
}

/// The settings are left out: a connection URI typed by hand can carry a
/// password.
impl std::fmt::Debug for ProfileUpdate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProfileUpdate")
            .field("secrets", &self.secrets)
            .field("cleared", &self.cleared)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_socket::{
        ALL_CAPABILITIES, OperatorCapability, OperatorEvent, OperatorEventFrame, OperatorOp,
        SecretValue,
    };

    #[test]
    fn reading_and_updating_need_their_capability_and_round_trip() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::ProfileEdit));
        let operations = [
            (
                OperatorOp::ReadProfile {
                    profile_id: "p".to_string(),
                },
                "read_profile",
            ),
            (
                OperatorOp::UpdateProfile {
                    update: Box::default(),
                },
                "update_profile",
            ),
        ];
        for (operation, name) in operations {
            assert_eq!(
                operation.required_capability(),
                Some(OperatorCapability::ProfileEdit)
            );
            let line = serde_json::to_value(&operation).expect("serialize");
            assert_eq!(line["op"], name);
            let parsed: OperatorOp = serde_json::from_value(line).expect("parse");
            assert_eq!(
                parsed.required_capability(),
                operation.required_capability()
            );
        }

        let event = serde_json::to_value(OperatorEventFrame::new(
            1,
            0,
            OperatorEvent::ProfileUpdated {
                profile_id: "p".to_string(),
            },
        ))
        .expect("serialize");
        assert_eq!(event["event"], "profile_updated");
    }

    #[test]
    fn an_update_never_shows_its_values_when_it_is_debug_printed() {
        let update = ProfileUpdate {
            profile: serde_json::json!({"uri": "postgres://app:typed-password@host/db"}),
            secrets: vec![OperatorSecret {
                field: "password".to_string(),
                value: SecretValue::new("another-password"),
            }],
            ..ProfileUpdate::default()
        };

        let rendered = format!("{update:?}");

        assert!(!rendered.contains("typed-password"), "{rendered}");
        assert!(!rendered.contains("another-password"), "{rendered}");
    }
}
