use dbflux_core::access::AccessKind;
use dbflux_core::{ConnectionProfile, ProxyProfile, SshTunnelConfig, SshTunnelProfile};

use super::{AccessEndpoint, AccessEndpointKind};

/// The SSH or proxy server the profile is tunnelled through, if any.
///
/// Reads the same references the connect path does: the unified `access_kind`,
/// the legacy proxy reference and the SSH tunnel inline or by profile id.
pub fn access_endpoint(
    profile: &ConnectionProfile,
    ssh_tunnels: &[SshTunnelProfile],
    proxies: &[ProxyProfile],
) -> Option<AccessEndpoint> {
    let ssh_tunnel_id = match &profile.access_kind {
        Some(AccessKind::Ssh {
            ssh_tunnel_profile_id,
        }) => Some(*ssh_tunnel_profile_id),
        _ => profile.config.ssh_tunnel_profile_id(),
    };
    let proxy_id = match &profile.access_kind {
        Some(AccessKind::Proxy { proxy_profile_id }) => Some(*proxy_profile_id),
        _ => profile.proxy_profile_id,
    };

    if let Some(id) = ssh_tunnel_id
        && let Some(tunnel) = ssh_tunnels.iter().find(|tunnel| tunnel.id == id)
    {
        return Some(ssh_endpoint(&tunnel.config));
    }

    if let Some(config) = profile.config.ssh_tunnel() {
        return Some(ssh_endpoint(config));
    }

    let proxy_id = proxy_id?;
    proxies
        .iter()
        .find(|proxy| proxy.id == proxy_id)
        .map(|proxy| AccessEndpoint {
            host: proxy.host.clone(),
            port: proxy.port,
            kind: AccessEndpointKind::Proxy {
                enabled: proxy.enabled,
                no_proxy: proxy.no_proxy.clone(),
            },
        })
}

fn ssh_endpoint(config: &SshTunnelConfig) -> AccessEndpoint {
    AccessEndpoint {
        host: config.host.clone(),
        port: config.port,
        kind: AccessEndpointKind::Ssh {
            config_alias: config.ssh_config_host.clone(),
        },
    }
}
