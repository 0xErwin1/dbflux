//! What the connection form needs from a linked machine besides reading and
//! writing a connection: the drivers it serves. Testing settings reuses
//! [`super::ProfileUpdate`].

use serde::{Deserialize, Serialize};

/// One driver the machine serves in its egress mode. The form definition is
/// not sent: the desktop uses its own for a driver it has.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServedDriver {
    pub id: String,
    pub metadata: dbflux_core::DriverMetadata,
}

#[cfg(test)]
mod tests {
    use crate::daemon_socket::{
        ALL_CAPABILITIES, OperatorCapability, OperatorOp, OperatorReply, ProfileUpdate, SecretValue,
    };

    #[test]
    fn testing_and_listing_drivers_need_the_connection_form_capability_and_round_trip() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::ConnectionForm));
        let operations = [
            (
                OperatorOp::TestProfile {
                    test_id: "t".to_string(),
                    stored: true,
                    settings: Box::default(),
                },
                "test_profile",
            ),
            (
                OperatorOp::CancelProfileTest {
                    test_id: "t".to_string(),
                },
                "cancel_profile_test",
            ),
            (OperatorOp::ListDrivers, "list_drivers"),
        ];
        for (operation, name) in operations {
            assert_eq!(
                operation.required_capability(),
                Some(OperatorCapability::ConnectionForm)
            );
            let line = serde_json::to_value(&operation).expect("serialize");
            assert_eq!(line["op"], name);
            let parsed: OperatorOp = serde_json::from_value(line).expect("parse");
            assert_eq!(
                parsed.required_capability(),
                operation.required_capability()
            );
        }

        let replies = [
            (
                OperatorReply::ProfileTested {
                    test_id: "t".to_string(),
                    rtt_ms: Some(3),
                },
                "profile_tested",
            ),
            (
                OperatorReply::ProfileTestCancelled {
                    test_id: "t".to_string(),
                },
                "profile_test_cancelled",
            ),
            (
                OperatorReply::Drivers {
                    drivers: Vec::new(),
                },
                "drivers",
            ),
        ];
        for (reply, name) in replies {
            let line = serde_json::to_value(&reply).expect("serialize");
            assert_eq!(line["type"], name);
        }
    }

    #[test]
    fn a_test_never_shows_its_values_when_it_is_debug_printed() {
        let operation = OperatorOp::TestProfile {
            test_id: "t".to_string(),
            stored: false,
            settings: Box::new(ProfileUpdate {
                profile: serde_json::json!({"uri": "postgres://app:typed-password@host/db"}),
                secrets: vec![crate::daemon_socket::OperatorSecret {
                    field: "password".to_string(),
                    value: SecretValue::new("another-password"),
                }],
                ..ProfileUpdate::default()
            }),
        };

        let rendered = format!("{operation:?}");

        assert!(!rendered.contains("typed-password"), "{rendered}");
        assert!(!rendered.contains("another-password"), "{rendered}");
    }
}
