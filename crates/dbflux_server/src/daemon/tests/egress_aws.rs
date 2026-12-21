//! The AWS SDK drivers under the daemon's strict egress (C1', C6): each is
//! hardened with its own gate, and each takes a proxy or an SSH hop as a
//! provided stream.

#![cfg(any(
    feature = "dynamodb",
    feature = "cloudwatch",
    feature = "s3",
    feature = "aws_secrets"
))]

use std::collections::HashMap;
use std::sync::Arc;

use dbflux_core::{ConnectionProfile, DbConfig, DbDriver, FormValues};

use crate::daemon::egress::{check_available, check_hop_egress, harden_profile};

/// A profile of each AWS driver this build serves, with the driver's own
/// constant for the gate. Each driver is behind its own feature, so the list
/// is built one push at a time.
#[allow(clippy::vec_init_then_push)]
fn aws_profiles() -> Vec<(&'static str, ConnectionProfile, &'static str)> {
    let mut profiles = Vec::new();
    #[cfg(feature = "dynamodb")]
    profiles.push((
        "dynamodb",
        ConnectionProfile::new(
            "table",
            DbConfig::DynamoDB {
                region: "us-east-1".to_string(),
                profile: None,
                endpoint: None,
                table: None,
            },
        ),
        dbflux_driver_dynamodb::STRICT_EGRESS_TLS_SETTING,
    ));
    #[cfg(feature = "cloudwatch")]
    profiles.push((
        "cloudwatch",
        ConnectionProfile::new(
            "logs",
            DbConfig::CloudWatchLogs {
                region: "us-east-1".to_string(),
                profile: None,
                endpoint: None,
            },
        ),
        dbflux_driver_cloudwatch::STRICT_EGRESS_TLS_SETTING,
    ));
    #[cfg(feature = "s3")]
    profiles.push((
        "s3",
        ConnectionProfile::new(
            "bucket",
            DbConfig::S3 {
                region: "us-east-1".to_string(),
                profile: None,
                access_key_id: None,
                endpoint: None,
                path_style: false,
            },
        ),
        dbflux_driver_s3::STRICT_EGRESS_TLS_SETTING,
    ));
    #[cfg(feature = "aws_secrets")]
    profiles.push((
        "aws_secrets",
        ConnectionProfile::new(
            "secrets",
            DbConfig::AwsSecrets {
                region: "us-east-1".to_string(),
                profile: None,
                access_key_id: None,
                endpoint: None,
            },
        ),
        dbflux_driver_aws_secrets::STRICT_EGRESS_TLS_SETTING,
    ));
    profiles
}

fn registry() -> HashMap<String, Arc<dyn DbDriver>> {
    let mut drivers: HashMap<String, Arc<dyn DbDriver>> = HashMap::new();
    #[cfg(feature = "dynamodb")]
    drivers.insert(
        "dynamodb".to_string(),
        Arc::new(dbflux_driver_dynamodb::DynamoDriver::new()),
    );
    #[cfg(feature = "cloudwatch")]
    drivers.insert(
        "cloudwatch".to_string(),
        Arc::new(dbflux_driver_cloudwatch::CloudWatchDriver::new()),
    );
    #[cfg(feature = "s3")]
    drivers.insert(
        "s3".to_string(),
        Arc::new(dbflux_driver_s3::S3Driver::new()),
    );
    #[cfg(feature = "aws_secrets")]
    drivers.insert(
        "aws_secrets".to_string(),
        Arc::new(dbflux_driver_aws_secrets::AwsSecretsDriver::new()),
    );
    drivers
}

fn through_proxy(mut profile: ConnectionProfile) -> ConnectionProfile {
    let proxy_id = uuid::Uuid::new_v4();
    profile.proxy_profile_id = Some(proxy_id);
    profile.access_kind = Some(dbflux_core::AccessKind::Proxy {
        proxy_profile_id: proxy_id,
    });
    profile
}

#[test]
fn every_aws_driver_uses_the_one_gate_key_the_daemon_sets() {
    for (driver, _, key) in aws_profiles() {
        assert_eq!(key, "egress_tls", "{driver}");
    }
}

#[test]
fn an_aws_profile_is_served_and_hardened_with_its_drivers_own_setting() {
    for (driver, mut profile, key) in aws_profiles() {
        check_available(&profile)
            .unwrap_or_else(|refusal| panic!("{driver} is served in daemon mode: {refusal}"));
        harden_profile(&mut profile).unwrap_or_else(|refusal| panic!("{driver}: {refusal}"));

        let settings = profile.connection_settings.as_ref().expect("settings");
        assert_eq!(
            settings.get(key).map(String::as_str),
            Some("true"),
            "{driver}"
        );
    }
}

#[test]
fn an_aws_profile_that_switched_the_gate_off_is_hardened_anyway() {
    for (driver, mut profile, key) in aws_profiles() {
        profile.connection_settings =
            Some(FormValues::from([(key.to_string(), "false".to_string())]));

        harden_profile(&mut profile).expect("served");

        assert_eq!(
            profile
                .connection_settings
                .as_ref()
                .and_then(|settings| settings.get(key))
                .map(String::as_str),
            Some("true"),
            "{driver}: the daemon's gate is not the profile's to turn off"
        );
    }
}

#[test]
fn an_aws_driver_takes_a_proxy_as_a_provided_stream() {
    let drivers = registry();
    for (driver, profile, _) in aws_profiles() {
        assert_eq!(
            check_hop_egress(&drivers, &through_proxy(profile)),
            Ok(()),
            "{driver} runs over a provided stream"
        );
    }
}

#[test]
fn an_aws_driver_takes_a_saved_ssh_hop_as_a_provided_stream() {
    let drivers = registry();
    for (driver, mut profile, _) in aws_profiles() {
        profile.access_kind = Some(dbflux_core::AccessKind::Ssh {
            ssh_tunnel_profile_id: uuid::Uuid::new_v4(),
        });
        assert_eq!(
            check_hop_egress(&drivers, &profile),
            Ok(()),
            "{driver} runs over a provided stream"
        );
    }
}

#[test]
fn the_refusal_for_a_driver_without_a_gate_lists_the_aws_drivers() {
    let mongodb = ConnectionProfile::new(
        "documents",
        DbConfig::External {
            kind: dbflux_core::DbKind::MongoDB,
            values: FormValues::new(),
        },
    );
    let message = check_available(&mongodb).expect_err("no gate").to_string();
    for (driver, _, _) in aws_profiles() {
        assert!(message.contains(driver), "{driver}: {message}");
    }
}
