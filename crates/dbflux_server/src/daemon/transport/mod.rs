//! How the daemon reaches a profile's database through a proxy, an SSH tunnel
//! or an SSM tunnel (C1', C6). Only the SSM plugin needs a local listener; see
//! `ssm`.
//!
//! Every connect path, operator and agent alike, asks [`DaemonTransports`]
//! before it connects. For a profile that names a hop the answer is a dialer
//! and the profile with the hop taken out of it, and the driver connects over
//! the streams the dialer hands it: no port exists on this host that another
//! uid could use to reach the database past policy, confirmation, approvals
//! and audit.
//!
//! - **Proxy.** The proxy row is read from the daemon's own database and its
//!   password from the encrypted store (a locked store refuses with the
//!   unlock guidance). `no_proxy` is honoured: a target it matches connects
//!   direct, with the proxy taken out of the profile. An HTTPS proxy is dialled
//!   with verified TLS (public roots, plus the configuration's `proxy_ca_file`
//!   and the CA a copy brought for that proxy, stored or named on the server);
//!   a login is refused unless the proxy is HTTPS, and NTLM authentication is
//!   refused with its reason.
//! - **SSH tunnel.** The bastion's key is pinned when the profile carries a
//!   pin, and otherwise must already be recorded: a key is never trusted on
//!   first use (C1). The stream is a `direct-tcpip` channel bridged onto a
//!   socket pair.
//! - **SSM tunnel.** The CLI is signed in with the connection's auth profile,
//!   and the daemon dials the plugin's port itself.
//! - A profile that names more than one is refused as ambiguous, and a driver that
//!   cannot run over a provided stream is refused as unverifiable, before
//!   anything is dialled.
//!
//! The hop is audited with who asked, the profile, the target and the hop's
//! address, and a hop that cannot be recorded is refused. Credentials never
//! reach the row.

mod per_request;
mod relaxed;
#[cfg(test)]
mod sshd_support;
#[cfg(feature = "aws")]
pub(crate) mod ssm;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) use relaxed::RelaxedTransports;

use dbflux_core::daemon_egress::{HopTarget, hop_target, mongodb_host_refusal};
use dbflux_core::observability::types::{EventCategory, EventOutcome, EventRecord, EventSeverity};
use dbflux_core::observability::{AuditContext, EventOrigin, EventSink};
use dbflux_core::{
    AccessKind, CancelToken, CarriedFileKind, ConnectionProfile, DaemonEgressMode, DbDriver,
    EgressFailure, EgressPlan, EgressTransport, ProxyAuth, ProxyKind, ProxyProfile, StreamDialer,
    host_matches_no_proxy,
};
use dbflux_mcp_server::state::ServerState;
use dbflux_proxy::dial::ProxyDialer;
use dbflux_ssh::SshCredentials;
use dbflux_ssh::dial::SshStreamDialer;
use secrecy::SecretString;
use uuid::Uuid;

use self::per_request::PerRequestHop;
use super::carried::local_path::{DaemonDirectories, read_server_proxy_ca};
use super::carried::{CarriedContent, CarriedRoot, LeasedDialer};
use super::egress::{HOST_KEY_PIN_SETTING, check_hop_egress_in};
use crate::operator::{PROXY_SECRET_ENTRY, SSH_SECRET_ENTRY};
use crate::store::{SecretStoreHandle, StoreError, secrets_locked_message};

/// How long the audit row of a hop may take to write before the connection is
/// refused for want of its record.
const HOP_AUDIT_DEADLINE: std::time::Duration = std::time::Duration::from_secs(4);

/// The daemon's egress transport.
pub(crate) struct DaemonTransports {
    store: SecretStoreHandle,
    profile_store_path: Option<PathBuf>,
    drivers: Arc<HashMap<String, Arc<dyn DbDriver>>>,
    runtime: Arc<tokio::sync::RwLock<dbflux_mcp::McpRuntime>>,
    /// Where the bastion's recorded keys live, when not the daemon's own
    /// store (a test passes its own).
    known_hosts: Option<PathBuf>,
    /// Extra CA certificates (PEM) an HTTPS proxy may be verified against.
    proxy_ca_pem: Option<Vec<u8>>,
    /// Where the files a copy carried are written for a driver that reads
    /// only paths.
    carried_root: CarriedRoot,
    directories: DaemonDirectories,
    /// The auth profiles an SSM tunnel signs in with.
    #[cfg(feature = "aws")]
    auth_profiles: Arc<tokio::sync::RwLock<dbflux_core::AuthProfileManager>>,
    #[cfg(feature = "aws")]
    ssm_tunnels: Arc<ssm::SsmTunnels>,
    #[cfg(feature = "aws")]
    ssm_ready_limit: std::time::Duration,
    /// Replaces the runtime's audit service as the hop's sink, so a test can
    /// make the write fail.
    #[cfg(test)]
    audit_sink: Option<Arc<dyn EventSink>>,
}

impl DaemonTransports {
    pub(crate) fn new(
        state: &ServerState,
        store: SecretStoreHandle,
        carried_directory: PathBuf,
    ) -> Self {
        Self {
            store,
            profile_store_path: state.profile_store_path.clone(),
            drivers: Arc::clone(&state.driver_registry),
            runtime: Arc::clone(&state.runtime),
            known_hosts: None,
            proxy_ca_pem: None,
            carried_root: CarriedRoot::at(carried_directory),
            directories: DaemonDirectories::default(),
            #[cfg(feature = "aws")]
            auth_profiles: Arc::clone(&state.auth_profile_manager),
            #[cfg(feature = "aws")]
            ssm_tunnels: Arc::default(),
            #[cfg(feature = "aws")]
            ssm_ready_limit: ssm::READY_LIMIT,
            #[cfg(test)]
            audit_sink: None,
        }
    }

    /// Refuses server-local files inside these directories.
    #[must_use]
    pub(crate) fn with_daemon_directories(mut self, directories: DaemonDirectories) -> Self {
        self.directories = directories;
        self
    }

    /// The handle the daemon's shutdown ends every SSM tunnel with.
    #[cfg(feature = "aws")]
    pub(crate) fn ssm_tunnels(&self) -> Arc<ssm::SsmTunnels> {
        Arc::clone(&self.ssm_tunnels)
    }

    /// Reads the socket table from `table`, for the test of a table that
    /// cannot be read.
    #[cfg(all(test, feature = "aws"))]
    #[must_use]
    pub(crate) fn with_ssm_socket_table(mut self, table: &'static str) -> Self {
        self.ssm_tunnels = Arc::new(ssm::SsmTunnels::with_socket_table(table));
        self
    }

    /// Gives up on a starting tunnel sooner than the daemon does.
    #[cfg(all(test, feature = "aws"))]
    #[must_use]
    pub(crate) fn with_ssm_ready_limit(mut self, limit: std::time::Duration) -> Self {
        self.ssm_ready_limit = limit;
        self
    }

    /// Trusts `pem` for HTTPS proxies besides the public roots.
    #[must_use]
    pub(crate) fn with_proxy_ca_pem(mut self, pem: Option<Vec<u8>>) -> Self {
        self.proxy_ca_pem = pem;
        self
    }

    /// The directory the carried files live under, so the daemon can empty it
    /// when it starts.
    pub(crate) fn carried_root(&self) -> &CarriedRoot {
        &self.carried_root
    }

    fn hop_target<'profile>(
        &self,
        profile: &'profile ConnectionProfile,
        mode: DaemonEgressMode,
    ) -> Option<HopTarget<'profile>> {
        let takes_this_profile = self
            .drivers
            .get(&profile.driver_id())
            .is_some_and(|driver| driver.takes_provided_stream(profile));
        hop_target(&profile.config, mode, takes_this_profile)
    }

    fn plan_proxy(
        &self,
        mode: DaemonEgressMode,
        profile: &ConnectionProfile,
        requester: &str,
        carried_ca: Option<&SecretString>,
    ) -> Result<EgressPlan, EgressFailure> {
        let proxy_id = proxy_id_of(profile).ok_or_else(|| {
            EgressFailure::Unverifiable(
                "the profile names a proxy it does not identify".to_string(),
            )
        })?;
        let proxy = self.load_proxy(proxy_id)?;
        let Some(target) = self.hop_target(profile, mode) else {
            return Err(EgressFailure::Unverifiable(
                "the profile dials several hosts, and a proxy stream leads to one target; name \
                 the one host the proxy connects to"
                    .to_string(),
            ));
        };
        let mut direct = profile.clone();
        direct.proxy_profile_id = None;
        if matches!(direct.access_kind, Some(AccessKind::Proxy { .. })) {
            direct.access_kind = None;
        }
        if !proxy.enabled {
            return Err(EgressFailure::Unverifiable(format!(
                "the proxy '{}' is disabled: the daemon will not connect the profile directly in \
                 its place",
                proxy.name
            )));
        }
        if let HopTarget::Host(target) = target
            && proxy
                .no_proxy
                .as_deref()
                .is_some_and(|patterns| host_matches_no_proxy(target, patterns))
        {
            self.audit(
                requester,
                profile,
                target,
                None,
                "matched the proxy's no_proxy list",
            )?;
            return Ok(EgressPlan {
                profile: direct,
                dialer: None,
            });
        }

        // A login that would cross the hop in clear is refused before the
        // store is read, so a locked store answers with this reason too.
        if let Some(reason) = proxy.clear_login_refusal() {
            return Err(EgressFailure::Unverifiable(reason));
        }
        let password = match &proxy.auth {
            ProxyAuth::None => None,
            ProxyAuth::Basic { .. } => {
                Some(self.read_secret(profile, PROXY_SECRET_ENTRY, "the proxy's password")?)
            }
        };
        let dialer = self.proxy_dialer(&proxy, password.as_ref(), carried_ca)?;
        let dialer: Arc<dyn StreamDialer> = Arc::new(dialer);
        let dialer = match target {
            HopTarget::Host(target) => {
                self.audit(requester, profile, target, Some(&dialer), "")?;
                dialer
            }
            // No host is known yet: the hop audits each one before it dials it.
            HopTarget::PerRequest => Arc::new(PerRequestHop {
                proxy: dialer,
                no_proxy: proxy.no_proxy.clone(),
                requester: requester.to_string(),
                profile: profile.clone(),
                sink: self.audit_sink(),
                recorded: Default::default(),
            }),
        };
        Ok(EgressPlan {
            profile: direct,
            dialer: Some(dialer),
        })
    }

    /// The dialer of the hop. An HTTPS proxy is verified against the public
    /// roots, the operator's `proxy_ca_file` and the CA the copy brought.
    fn proxy_dialer(
        &self,
        proxy: &ProxyProfile,
        password: Option<&SecretString>,
        carried_ca: Option<&SecretString>,
    ) -> Result<ProxyDialer, EgressFailure> {
        // The dialer would read the row's path unchecked.
        let mut hop = proxy.clone();
        hop.ca_certificate_path = None;
        let mut dialer = ProxyDialer::from_profile(&hop, password)
            .map_err(|error| EgressFailure::Unverifiable(error.to_string()))?;
        if proxy.kind != ProxyKind::Https {
            return Ok(dialer);
        }
        if let Some(pem) = &self.proxy_ca_pem {
            dialer = dialer
                .with_extra_root_certificates_pem(pem)
                .map_err(|error| EgressFailure::Unverifiable(error.to_string()))?;
        }

        let name = CarriedFileKind::ProxyCa.secret_name();
        let refused =
            |reason: String| EgressFailure::Unverifiable(format!("the profile's {name} {reason}"));
        let server_file;
        let pem = match (carried_ca, proxy.ca_certificate_file()) {
            (Some(content), _) => secrecy::ExposeSecret::expose_secret(content).as_bytes(),
            (None, Some(path)) => {
                server_file = read_server_proxy_ca(&self.directories, path).map_err(refused)?;
                &server_file
            }
            (None, None) => return Ok(dialer),
        };
        // The parser's error quotes the file, so it is not passed on.
        dialer
            .with_extra_root_certificates_pem(pem)
            .map_err(|_| refused(format!("cannot be used: it {NO_USABLE_CERTIFICATE}")))
    }

    fn plan_ssh(
        &self,
        mode: DaemonEgressMode,
        profile: &ConnectionProfile,
        requester: &str,
        private_key: Option<&SecretString>,
    ) -> Result<EgressPlan, EgressFailure> {
        let Some(tunnel) = profile.config.ssh_tunnel().cloned() else {
            return Err(EgressFailure::Unverifiable(
                "the profile references a saved SSH tunnel profile, which the daemon does not \
                 have; copy the profile with its tunnel so it is kept inline"
                    .to_string(),
            ));
        };
        let Some(HopTarget::Host(target)) = self.hop_target(profile, mode) else {
            return Err(EgressFailure::Unverifiable(
                "the profile dials several hosts, and an SSH channel leads to one target; name \
                 the one host the bastion connects to"
                    .to_string(),
            ));
        };
        let target = target.to_string();
        let pin = pinned_fingerprint(profile)?;
        let secret = self.ssh_secret(profile, &tunnel)?;

        let credentials = SshCredentials {
            secret: secret.as_ref().map(secrecy::ExposeSecret::expose_secret),
            private_key: private_key.map(secrecy::ExposeSecret::expose_secret),
        };
        let dialer = match &self.known_hosts {
            Some(path) => SshStreamDialer::connect_with_known_hosts_and_credentials(
                &tunnel,
                credentials,
                pin.as_deref(),
                path,
            ),
            None => SshStreamDialer::connect_with_credentials(&tunnel, credentials, pin.as_deref()),
        }
        .map_err(|error| EgressFailure::Failed(error.to_string()))?;
        let dialer: Arc<dyn StreamDialer> = Arc::new(dialer);

        let mut direct = profile.clone();
        direct.config.assign_ssh_tunnel(None, None);
        if matches!(direct.access_kind, Some(AccessKind::Ssh { .. })) {
            direct.access_kind = None;
        }
        self.audit(requester, profile, &target, Some(&dialer), "")?;
        Ok(EgressPlan {
            profile: direct,
            dialer: Some(dialer),
        })
    }

    #[cfg(not(feature = "aws"))]
    fn plan_managed(
        &self,
        _mode: DaemonEgressMode,
        _profile: &ConnectionProfile,
        _requester: &str,
        _cancel: &CancelToken,
    ) -> Result<EgressPlan, EgressFailure> {
        Err(EgressFailure::Unverifiable(
            "this build of the daemon does not open SSM tunnels".to_string(),
        ))
    }

    #[cfg(feature = "aws")]
    fn plan_managed(
        &self,
        mode: DaemonEgressMode,
        profile: &ConnectionProfile,
        requester: &str,
        cancel: &CancelToken,
    ) -> Result<EgressPlan, EgressFailure> {
        let Some(AccessKind::Managed { provider, params }) = &profile.access_kind else {
            return Err(EgressFailure::Unverifiable(
                "the profile names no managed access".to_string(),
            ));
        };
        if provider != dbflux_core::SSM_PROVIDER {
            return Err(EgressFailure::Unverifiable(format!(
                "the daemon does not serve the managed access '{provider}'"
            )));
        }
        let access = dbflux_core::SsmAccessParams::from_params(params)
            .map_err(|error| EgressFailure::Failed(error.to_string()))?;
        let (Some(HopTarget::Host(host)), Some((_, driver_port))) =
            (self.hop_target(profile, mode), profile.config.host_port())
        else {
            return Err(EgressFailure::Unverifiable(
                "an SSM tunnel leads to one host and port; use host and port fields".to_string(),
            ));
        };
        let auth_profile_id = profile.selected_auth_profile_id();
        let (auth_profile_id, aws_profile) = self
            .auth_profiles
            .blocking_read()
            .items
            .iter()
            .filter(|auth| auth.enabled && Some(auth.id) == auth_profile_id)
            .find_map(|auth| Some((auth.id, auth.fields.get("profile_name")?.clone())))
            .ok_or_else(|| {
                EgressFailure::Unverifiable(
                    "an SSM tunnel needs an auth profile of this machine that names an AWS \
                     profile"
                        .to_string(),
                )
            })?;
        let request = ssm::SsmRequest {
            instance_id: access.instance_id,
            region: access.region,
            host: host.to_string(),
            driver_port,
            remote_port: access.remote_port,
            aws_profile,
        };
        let target = request.host.clone();
        let dialer = self
            .ssm_tunnels
            .open(request, self.ssm_ready_limit, cancel)
            .map_err(|error| EgressFailure::Failed(error.to_string()))?;
        let dialer: Arc<dyn StreamDialer> = Arc::new(dialer);

        let mut direct = profile.clone();
        direct.access_kind = None;
        direct.auth_profile_id = Some(auth_profile_id);
        self.audit(requester, profile, &target, Some(&dialer), "")?;
        Ok(EgressPlan {
            profile: direct,
            dialer: Some(dialer),
        })
    }

    /// An inline tunnel that authenticates with a password keeps it in the
    /// store, bound to the profile; for a key, the store's entry is the
    /// passphrase and is optional.
    fn ssh_secret(
        &self,
        profile: &ConnectionProfile,
        tunnel: &dbflux_core::SshTunnelConfig,
    ) -> Result<Option<SecretString>, EgressFailure> {
        let needs_password = matches!(tunnel.auth_method, dbflux_core::SshAuthMethod::Password);
        match self.store.get(&profile.id.to_string(), SSH_SECRET_ENTRY) {
            Ok(secret) => Ok(Some(secret)),
            Err(StoreError::NotFound { .. }) => Ok(None),
            Err(error) => match secrets_locked_message(&error) {
                Some(refusal) if needs_password => Err(EgressFailure::SecretsLocked(refusal)),
                // A key's passphrase is optional: a locked store leaves the key
                // to the agent or an unencrypted file, and a key that needs the
                // passphrase fails on its own with the SSH error.
                Some(_) => Ok(None),
                None => Err(EgressFailure::Failed(format!(
                    "cannot read the tunnel's stored credential: {error}"
                ))),
            },
        }
    }

    fn read_secret(
        &self,
        profile: &ConnectionProfile,
        entry: &str,
        what: &str,
    ) -> Result<SecretString, EgressFailure> {
        self.store.get(&profile.id.to_string(), entry).map_err(
            |error| match secrets_locked_message(&error) {
                Some(refusal) => EgressFailure::SecretsLocked(refusal),
                None => EgressFailure::Failed(format!("cannot read {what}: {error}")),
            },
        )
    }

    fn load_proxy(&self, id: Uuid) -> Result<ProxyProfile, EgressFailure> {
        // The unsaved proxy of a connection test has no row.
        if let Some(proxy) = self.store.staged_proxy(id) {
            return Ok(proxy);
        }
        let Some(path) = self.profile_store_path.as_deref() else {
            return Err(EgressFailure::Unverifiable(
                "this daemon has no profile database to read the proxy from".to_string(),
            ));
        };
        read_proxy(path, id)
    }

    /// One row for the hop, written within a bound. The row gates the
    /// connection: a hop the audit trail cannot record is refused (fail
    /// closed), and the dialer the caller holds is dropped with the refusal,
    /// which closes the hop.
    fn audit(
        &self,
        requester: &str,
        profile: &ConnectionProfile,
        target: &str,
        dialer: Option<&Arc<dyn StreamDialer>>,
        note: &str,
    ) -> Result<(), EgressFailure> {
        let via = dialer
            .map(|dialer| dialer.route().via)
            .unwrap_or_else(|| "no proxy".to_string());
        write_hop_row(
            self.audit_sink().as_ref(),
            requester,
            profile,
            target,
            &via,
            note,
        )
        .map_err(EgressFailure::Failed)
    }

    fn audit_sink(&self) -> Arc<dyn EventSink> {
        #[cfg(test)]
        if let Some(sink) = &self.audit_sink {
            return Arc::clone(sink);
        }
        let runtime = self.runtime.blocking_read();
        Arc::new(
            runtime
                .audit_service()
                .with_write_deadline(HOP_AUDIT_DEADLINE),
        )
    }
}

impl DaemonTransports {
    fn plan_in(
        &self,
        mode: DaemonEgressMode,
        profile: &ConnectionProfile,
        requester: &str,
        cancel: &CancelToken,
    ) -> Result<EgressPlan, EgressFailure> {
        if let Some(reason) = mongodb_host_refusal(&profile.config) {
            return Err(EgressFailure::Unverifiable(reason));
        }
        if let Err(refusal) = check_hop_egress_in(&self.drivers, profile, mode) {
            return Err(EgressFailure::Unverifiable(refusal.to_string()));
        }
        let content = CarriedContent::load(&self.store, profile)?;
        let (profile, files) = content.prepare(profile, &self.carried_root, &self.directories)?;
        let profile = &profile;
        let mut plan = match (profile.names_a_proxy(), profile.names_an_ssh_tunnel()) {
            (true, _) => self.plan_proxy(mode, profile, requester, content.proxy_ca.as_ref())?,
            (false, true) => {
                self.plan_ssh(mode, profile, requester, content.ssh_private_key.as_ref())?
            }
            (false, false) if profile.names_managed_access() => {
                self.plan_managed(mode, profile, requester, cancel)?
            }
            (false, false) => EgressPlan {
                profile: profile.clone(),
                dialer: None,
            },
        };
        // The dialer is what the connection holds for as long as it lives, so
        // it is what keeps the materialized files until the connection ends.
        if let Some(files) = files {
            plan.dialer = Some(Arc::new(LeasedDialer::new(plan.dialer.take(), files)));
        }
        Ok(plan)
    }
}

impl EgressTransport for DaemonTransports {
    fn plan(
        &self,
        profile: &ConnectionProfile,
        requester: &str,
    ) -> Result<EgressPlan, EgressFailure> {
        self.plan_cancellable(profile, requester, &CancelToken::new())
    }

    fn plan_cancellable(
        &self,
        profile: &ConnectionProfile,
        requester: &str,
        cancel: &CancelToken,
    ) -> Result<EgressPlan, EgressFailure> {
        self.plan_in(DaemonEgressMode::Strict, profile, requester, cancel)
    }
}

/// Writes the row of one hop, or says why the connection is refused for want
/// of it.
fn write_hop_row(
    sink: &dyn EventSink,
    requester: &str,
    profile: &ConnectionProfile,
    target: &str,
    via: &str,
    note: &str,
) -> Result<(), String> {
    let event = hop_event(requester, profile, target, via, note);
    sink.record(event).map(drop).map_err(|error| {
        log::warn!(
            "unable to record the egress hop of '{}': {error}",
            profile.name
        );
        format!(
            "the hop of '{}' could not be recorded in the audit trail, so the connection is \
             refused: {error}",
            profile.name
        )
    })
}

fn proxy_id_of(profile: &ConnectionProfile) -> Option<Uuid> {
    match profile.access_kind {
        Some(AccessKind::Proxy { proxy_profile_id }) => Some(proxy_profile_id),
        _ => profile.proxy_profile_id,
    }
}

/// The pinned bastion key the profile carries, validated by the SSH layer.
fn pinned_fingerprint(profile: &ConnectionProfile) -> Result<Option<String>, EgressFailure> {
    let Some(value) = profile
        .connection_settings
        .as_ref()
        .and_then(|settings| settings.get(HOST_KEY_PIN_SETTING))
    else {
        return Ok(None);
    };
    dbflux_ssh::parse_host_key_pin(HOST_KEY_PIN_SETTING, value)
        .map(Some)
        .map_err(|error| EgressFailure::Failed(error.to_string()))
}

/// What a refusal says of content no certificate can be taken from.
pub(crate) const NO_USABLE_CERTIFICATE: &str = "holds no certificate the daemon can read and trust";

/// Whether `pem` holds at least one usable CA certificate.
pub(crate) fn check_proxy_ca_pem(pem: &[u8]) -> Result<(), String> {
    let mut profile = ProxyProfile::new("proxy_ca_file", ProxyKind::Https);
    profile.host = "proxy.invalid".to_string();
    let dialer = ProxyDialer::from_profile(&profile, None).map_err(|error| error.to_string())?;
    dialer
        .with_extra_root_certificates_pem(pem)
        .map(|_| ())
        .map_err(|error| error.to_string())
}

/// The proxy row `id` from the daemon's own database, by id: the lookup
/// reads that one row and not the whole configuration.
fn read_proxy(path: &Path, id: Uuid) -> Result<ProxyProfile, EgressFailure> {
    dbflux_app::config_loader::load_proxy_profile_at(path, id)
        .map_err(|error| EgressFailure::Failed(format!("cannot read the proxy profile: {error}")))?
        .ok_or_else(|| {
            EgressFailure::Unverifiable(format!(
                "the proxy profile {id} the profile names is not on this daemon"
            ))
        })
}

/// The audit row of one hop: who asked, which profile, which target and which
/// hop. No credential, no proxy login, no key.
fn hop_event(
    requester: &str,
    profile: &ConnectionProfile,
    target: &str,
    via: &str,
    note: &str,
) -> EventRecord {
    let profile_id = profile.id.to_string();
    let note = if note.is_empty() {
        String::new()
    } else {
        format!(" ({note})")
    };
    let mut event = EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Info,
        EventCategory::Connection,
        EventOutcome::Success,
    )
    .with_action("egress_hop")
    .with_origin(EventOrigin::local())
    .with_actor_id(requester.to_string())
    .with_object_ref("connection_profile", &profile_id)
    .with_summary(format!(
        "{requester} connects profile '{}' ({profile_id}) to {target} through {via}{note}",
        profile.name
    ))
    .with_details_json(
        serde_json::json!({
            "profile_id": profile_id,
            "target": target,
            "via": via,
        })
        .to_string(),
    );
    AuditContext::new()
        .with_origin(EventOrigin::local())
        .with_connection(
            profile_id,
            profile.config.database().unwrap_or_default(),
            profile.driver_id(),
        )
        .apply_to(&mut event);
    event
}
