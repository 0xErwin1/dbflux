use super::rds_iam_profile::{RdsIamEndpoint, rds_iam_endpoint};
use super::{
    NoticeBuffer, PgSslMode, PgTlsFiles, PostgresConnection, SelectedSchemaSession,
    build_tls_connector, format_pg_error, server_notice,
};
use dbflux_core::{
    AccessKind, Connection, ConnectionProfile, DbError, OffRuntimeDrop, secrecy::ExposeSecret,
};
use postgres::config::SslMode;
use postgres_native_tls::MakeTlsConnector;
use std::{
    net::Ipv4Addr,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

fn socket_config(endpoint: &RdsIamEndpoint, local_port: Option<u16>) -> postgres::Config {
    let mut config = postgres::Config::new();
    config
        .host(&endpoint.host)
        .port(local_port.unwrap_or(endpoint.port))
        .user(&endpoint.user)
        .dbname(&endpoint.database)
        .application_name(dbflux_core::client_identity())
        .connect_timeout(Duration::from_secs(30))
        .ssl_mode(SslMode::Require);
    if local_port.is_some() {
        // libpq hostaddr selects the socket address; host supplies TLS SNI and certificate identity.
        config.hostaddr(Ipv4Addr::LOCALHOST.into());
    }
    config
}

pub(super) fn connect(profile: &ConnectionProfile) -> Result<Box<dyn Connection>, DbError> {
    let endpoint = rds_iam_endpoint(profile)?;
    let local_port = profile.runtime.tunnel_port;
    if matches!(profile.access_kind, Some(AccessKind::Managed { .. })) && local_port.is_none() {
        return Err(DbError::InvalidProfile(
            "Open the configured SSM tunnel before connecting to RDS.".into(),
        ));
    }
    let tls = MakeTlsConnector::new(build_tls_connector(
        PgSslMode::VerifyFull.tls_verification(),
        &PgTlsFiles::new(endpoint.root_cert.as_deref(), None, None),
    )?);
    let token = dbflux_aws::rds_iam::generate_token(&dbflux_aws::rds_iam::TokenRequest {
        host: &endpoint.host,
        port: endpoint.port,
        user: &endpoint.user,
        profile_name: endpoint.profile_name.as_deref(),
        region: endpoint.region.as_deref(),
    })?;
    let notices = NoticeBuffer::default();
    let sink = notices.clone();
    let mut client = socket_config(&endpoint, local_port)
        .password(token.expose_secret())
        .notice_callback(move |notice| sink.push(server_notice(&notice)))
        .connect(tls.clone())
        .map_err(|e| format_pg_error(&e, &endpoint.host, endpoint.port))?;
    let cancel_token = client.cancel_token();
    let selected_schema = SelectedSchemaSession::capture(&mut client);
    Ok(Box::new(PostgresConnection {
        client: Arc::new(Mutex::new(OffRuntimeDrop::new(client))),
        notices,
        ssh_tunnel: None,
        route: None,
        cancel_token,
        cancel_tls: Some(tls),
        active_query: Arc::new(RwLock::new(None)),
        cancel_state: Arc::default(),
        selected_schema,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use postgres::config::Host;

    #[test]
    fn rds_iam_tls_uses_remote_hostname_with_loopback_transport() {
        let endpoint = RdsIamEndpoint {
            host: "private.example".into(),
            port: 5433,
            user: "reader".into(),
            database: "app".into(),
            root_cert: None,
            profile_name: None,
            region: None,
        };
        let direct = socket_config(&endpoint, None);
        assert!(direct.get_hostaddrs().is_empty());
        assert_eq!(direct.get_ports(), &[5433]);
        let tunnel = socket_config(&endpoint, Some(49152));
        assert_eq!(tunnel.get_ports(), &[49152]);
        assert_eq!(
            tunnel.get_hostaddrs(),
            &[std::net::IpAddr::from(Ipv4Addr::LOCALHOST)]
        );
        assert_eq!(tunnel.get_hosts(), &[Host::Tcp(endpoint.host)]);
        assert_eq!(tunnel.get_ssl_mode(), SslMode::Require);
    }
}
