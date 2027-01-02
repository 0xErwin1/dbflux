use serde::{Deserialize, Serialize};

/// Wire-level protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtocolVersion {
    pub major: u16,
    pub minor: u16,
}

impl ProtocolVersion {
    pub const fn new(major: u16, minor: u16) -> Self {
        Self { major, minor }
    }

    pub const fn is_compatible_with(self, other: Self) -> bool {
        self.major == other.major
    }
}

/// App-control minor version that introduced the MCP tool usage messages.
pub const APP_CONTROL_TELEMETRY_MINOR: u16 = 1;
/// App-control minor version that introduced the MCP execution messages.
pub const APP_CONTROL_MCP_EXECUTION_MINOR: u16 = 2;
/// Current app-control version. A GUI that does not know a message answers it
/// with the unavailable form of that message's reply, and the MCP process then
/// behaves as it does without a GUI.
pub const APP_CONTROL_VERSION: ProtocolVersion = ProtocolVersion::new(1, 2);
pub const DRIVER_RPC_V1_0: ProtocolVersion = ProtocolVersion::new(1, 0);
pub const DRIVER_RPC_V1_1: ProtocolVersion = ProtocolVersion::new(1, 1);
pub const DRIVER_RPC_V1_2: ProtocolVersion = ProtocolVersion::new(1, 2);
pub const DRIVER_RPC_V1_3: ProtocolVersion = ProtocolVersion::new(1, 3);
pub const DRIVER_RPC_V1_4: ProtocolVersion = ProtocolVersion::new(1, 4);
pub const DRIVER_RPC_V1_5: ProtocolVersion = ProtocolVersion::new(1, 5);
pub const DRIVER_RPC_V1_6: ProtocolVersion = ProtocolVersion::new(1, 6);
pub const DRIVER_RPC_V1_7: ProtocolVersion = ProtocolVersion::new(1, 7);
pub const DRIVER_RPC_V1_8: ProtocolVersion = ProtocolVersion::new(1, 8);
pub const DRIVER_RPC_V1_9: ProtocolVersion = ProtocolVersion::new(1, 9);
pub const DRIVER_RPC_V1_10: ProtocolVersion = ProtocolVersion::new(1, 10);
pub const DRIVER_RPC_V1_11: ProtocolVersion = ProtocolVersion::new(1, 11);
pub const DRIVER_RPC_V1_12: ProtocolVersion = ProtocolVersion::new(1, 12);
pub const DRIVER_RPC_V1_13: ProtocolVersion = ProtocolVersion::new(1, 13);
pub const DRIVER_RPC_V1_14: ProtocolVersion = ProtocolVersion::new(1, 14);
/// Current highest driver protocol version.
pub const DRIVER_RPC_VERSION: ProtocolVersion = DRIVER_RPC_V1_14;
pub const AUTH_PROVIDER_RPC_V1_0: ProtocolVersion = ProtocolVersion::new(1, 0);
pub const AUTH_PROVIDER_RPC_V1_1: ProtocolVersion = ProtocolVersion::new(1, 1);
pub const AUTH_PROVIDER_RPC_V1_2: ProtocolVersion = ProtocolVersion::new(1, 2);
pub const AUTH_PROVIDER_RPC_V1_3: ProtocolVersion = ProtocolVersion::new(1, 3);
/// Current highest auth-provider protocol version.
pub const AUTH_PROVIDER_RPC_VERSION: ProtocolVersion = AUTH_PROVIDER_RPC_V1_3;
pub const SECRET_PROVIDER_RPC_V1_0: ProtocolVersion = ProtocolVersion::new(1, 0);
/// Current highest secret-provider protocol version.
pub const SECRET_PROVIDER_RPC_VERSION: ProtocolVersion = SECRET_PROVIDER_RPC_V1_0;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RpcApiFamily {
    DriverRpc,
    AuthProviderRpc,
    SecretProviderRpc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcApiContract {
    pub family: RpcApiFamily,
    pub version: ProtocolVersion,
}

impl RpcApiContract {
    pub const fn new(family: RpcApiFamily, version: ProtocolVersion) -> Self {
        Self { family, version }
    }

    pub fn is_compatible_with(self, other: Self) -> bool {
        self.family == other.family && self.version.is_compatible_with(other.version)
    }
}

pub const DRIVER_RPC_API_CONTRACT: RpcApiContract =
    RpcApiContract::new(RpcApiFamily::DriverRpc, DRIVER_RPC_VERSION);

pub const AUTH_PROVIDER_RPC_API_CONTRACT: RpcApiContract =
    RpcApiContract::new(RpcApiFamily::AuthProviderRpc, AUTH_PROVIDER_RPC_VERSION);

pub const SECRET_PROVIDER_RPC_API_CONTRACT: RpcApiContract =
    RpcApiContract::new(RpcApiFamily::SecretProviderRpc, SECRET_PROVIDER_RPC_VERSION);

pub const DRIVER_RPC_SUPPORTED_VERSIONS: [ProtocolVersion; 15] = [
    DRIVER_RPC_V1_0,
    DRIVER_RPC_V1_1,
    DRIVER_RPC_V1_2,
    DRIVER_RPC_V1_3,
    DRIVER_RPC_V1_4,
    DRIVER_RPC_V1_5,
    DRIVER_RPC_V1_6,
    DRIVER_RPC_V1_7,
    DRIVER_RPC_V1_8,
    DRIVER_RPC_V1_9,
    DRIVER_RPC_V1_10,
    DRIVER_RPC_V1_11,
    DRIVER_RPC_V1_12,
    DRIVER_RPC_V1_13,
    DRIVER_RPC_V1_14,
];

pub const AUTH_PROVIDER_RPC_SUPPORTED_VERSIONS: [ProtocolVersion; 4] = [
    AUTH_PROVIDER_RPC_V1_3,
    AUTH_PROVIDER_RPC_V1_2,
    AUTH_PROVIDER_RPC_V1_1,
    AUTH_PROVIDER_RPC_V1_0,
];

pub const SECRET_PROVIDER_RPC_SUPPORTED_VERSIONS: [ProtocolVersion; 1] = [SECRET_PROVIDER_RPC_V1_0];

pub const fn driver_rpc_supported_versions() -> &'static [ProtocolVersion] {
    &DRIVER_RPC_SUPPORTED_VERSIONS
}

pub const fn auth_provider_rpc_supported_versions() -> &'static [ProtocolVersion] {
    &AUTH_PROVIDER_RPC_SUPPORTED_VERSIONS
}

pub const fn secret_provider_rpc_supported_versions() -> &'static [ProtocolVersion] {
    &SECRET_PROVIDER_RPC_SUPPORTED_VERSIONS
}

pub fn negotiate_highest_mutual_version(
    family: RpcApiFamily,
    local_versions: &[ProtocolVersion],
    remote_versions: &[ProtocolVersion],
) -> Option<ProtocolVersion> {
    let _family = family;

    local_versions
        .iter()
        .copied()
        .filter(|local| remote_versions.contains(local))
        .max_by_key(|version| (version.major, version.minor))
}

#[cfg(test)]
mod tests {
    use super::{
        APP_CONTROL_MCP_EXECUTION_MINOR, APP_CONTROL_TELEMETRY_MINOR, APP_CONTROL_VERSION,
        AUTH_PROVIDER_RPC_V1_3, DRIVER_RPC_SUPPORTED_VERSIONS, DRIVER_RPC_V1_1, DRIVER_RPC_V1_2,
        DRIVER_RPC_V1_3, DRIVER_RPC_V1_4, DRIVER_RPC_V1_5, DRIVER_RPC_V1_6, DRIVER_RPC_V1_7,
        DRIVER_RPC_V1_8, DRIVER_RPC_V1_9, DRIVER_RPC_V1_10, DRIVER_RPC_V1_11, DRIVER_RPC_V1_12,
        DRIVER_RPC_V1_13, DRIVER_RPC_V1_14, DRIVER_RPC_VERSION, ProtocolVersion, RpcApiContract,
        RpcApiFamily, negotiate_highest_mutual_version,
    };

    #[test]
    fn app_control_version_carries_the_mcp_execution_messages() {
        assert_eq!(APP_CONTROL_VERSION, ProtocolVersion::new(1, 2));
        assert_eq!(APP_CONTROL_VERSION.minor, APP_CONTROL_MCP_EXECUTION_MINOR);
        // The telemetry messages keep their own, older minimum.
        assert_eq!(APP_CONTROL_TELEMETRY_MINOR, 1);
    }

    #[test]
    fn rpc_api_contract_requires_matching_family_and_major() {
        let driver_v1 = RpcApiContract::new(RpcApiFamily::DriverRpc, ProtocolVersion::new(1, 1));
        let same_family_same_major =
            RpcApiContract::new(RpcApiFamily::DriverRpc, ProtocolVersion::new(1, 0));
        let different_family =
            RpcApiContract::new(RpcApiFamily::AuthProviderRpc, ProtocolVersion::new(1, 1));
        let different_major =
            RpcApiContract::new(RpcApiFamily::DriverRpc, ProtocolVersion::new(2, 0));

        assert!(driver_v1.is_compatible_with(same_family_same_major));
        assert!(!driver_v1.is_compatible_with(different_family));
        assert!(!driver_v1.is_compatible_with(different_major));
    }

    #[test]
    fn negotiate_highest_mutual_minor_is_deterministic() {
        let selected = negotiate_highest_mutual_version(
            RpcApiFamily::DriverRpc,
            &[ProtocolVersion::new(1, 1), ProtocolVersion::new(1, 0)],
            &[
                ProtocolVersion::new(1, 0),
                ProtocolVersion::new(1, 1),
                ProtocolVersion::new(1, 3),
            ],
        );

        // Local supports up to 1.1; highest mutual is 1.1.
        assert_eq!(selected, Some(DRIVER_RPC_V1_1));
    }

    #[test]
    fn negotiate_highest_mutual_minor_returns_none_without_overlap() {
        let selected = negotiate_highest_mutual_version(
            RpcApiFamily::DriverRpc,
            &[ProtocolVersion::new(1, 1)],
            &[ProtocolVersion::new(2, 0)],
        );

        assert_eq!(selected, None);
    }

    #[test]
    fn test_driver_rpc_version_constants() {
        assert_eq!(DRIVER_RPC_VERSION, ProtocolVersion::new(1, 14));
        assert_eq!(DRIVER_RPC_V1_14, ProtocolVersion::new(1, 14));
        assert_eq!(DRIVER_RPC_V1_13, ProtocolVersion::new(1, 13));
        assert_eq!(DRIVER_RPC_V1_12, ProtocolVersion::new(1, 12));
        assert_eq!(DRIVER_RPC_V1_11, ProtocolVersion::new(1, 11));
        assert_eq!(DRIVER_RPC_V1_1, ProtocolVersion::new(1, 1));
        assert_eq!(DRIVER_RPC_V1_2, ProtocolVersion::new(1, 2));
        assert_eq!(DRIVER_RPC_V1_3, ProtocolVersion::new(1, 3));
        assert_eq!(DRIVER_RPC_V1_4, ProtocolVersion::new(1, 4));
        assert_eq!(DRIVER_RPC_V1_5, ProtocolVersion::new(1, 5));
        assert_eq!(DRIVER_RPC_V1_6, ProtocolVersion::new(1, 6));
        assert_eq!(DRIVER_RPC_V1_7, ProtocolVersion::new(1, 7));
        assert_eq!(DRIVER_RPC_V1_8, ProtocolVersion::new(1, 8));
        assert_eq!(DRIVER_RPC_V1_9, ProtocolVersion::new(1, 9));
        assert_eq!(DRIVER_RPC_V1_10, ProtocolVersion::new(1, 10));
    }

    #[test]
    fn a_v1_9_peer_negotiates_v1_9_with_a_newer_host() {
        let selected = negotiate_highest_mutual_version(
            RpcApiFamily::DriverRpc,
            &DRIVER_RPC_SUPPORTED_VERSIONS,
            &DRIVER_RPC_SUPPORTED_VERSIONS[..DRIVER_RPC_SUPPORTED_VERSIONS.len() - 5],
        );

        assert_eq!(selected, Some(DRIVER_RPC_V1_9));
        assert_eq!(
            DRIVER_RPC_SUPPORTED_VERSIONS.last(),
            Some(&DRIVER_RPC_VERSION)
        );
    }

    #[test]
    fn test_auth_provider_rpc_v1_3_constant() {
        assert_eq!(AUTH_PROVIDER_RPC_V1_3, ProtocolVersion::new(1, 3));
    }
}
