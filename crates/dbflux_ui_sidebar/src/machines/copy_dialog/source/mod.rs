//! What the copy dialog reads from this computer about the connection it
//! copies: the profile and what it references, the driver's name, how many
//! hooks stay behind, and the secrets and the recorded bastion key.
//!
//! The reads that touch the keyring or the disk run off the foreground:
//! [`Gathered`] holds what the foreground could read at once, and
//! [`Gathered::resolve`] finishes the work on a background thread.

use std::sync::{Arc, RwLock};

use dbflux_app::AppState;
use dbflux_core::secrecy::{ExposeSecret as _, SecretString};
use dbflux_core::{
    AccessKind, Connection, ConnectionProfile, DriverCapabilities, ExecutionClassification,
    HookKind, QueryRequest, SecretStore, ValueRef,
};
use dbflux_ipc::daemon_socket::SecretValue;
use dbflux_machine_link::{
    CopySecrets, CopySource, DriverSupport, HookCounts, count_hooks, read_carried_files,
};
use uuid::Uuid;

/// The password field's name, as a value reference and as a store entry.
const PASSWORD_FIELD: &str = "password";

type Keyring = Arc<RwLock<Box<dyn SecretStore>>>;

/// What the foreground gathered; the rest is read off it.
pub(super) struct Gathered {
    source: CopySource,
    keyring: Keyring,
    password_ref: Option<String>,
    remembered_password: Option<SecretString>,
    tunnel_ref: Option<String>,
    proxy_ref: Option<String>,
    tunnel_host: Option<(String, u16)>,
    /// The connection to ask for the server's version, when it is open.
    connection: Option<Arc<dyn Connection>>,
}

fn saved_tunnel_id(profile: &ConnectionProfile) -> Option<Uuid> {
    match profile.access_kind {
        Some(AccessKind::Ssh {
            ssh_tunnel_profile_id,
        }) => Some(ssh_tunnel_profile_id),
        _ => profile.config.ssh_tunnel_profile_id(),
    }
}

fn saved_proxy_id(profile: &ConnectionProfile) -> Option<Uuid> {
    match profile.access_kind {
        Some(AccessKind::Proxy { proxy_profile_id }) => Some(proxy_profile_id),
        _ => profile.proxy_profile_id,
    }
}

/// Whether a machine can serve the profile's driver. A machine serves a
/// database only over a transport it can verify end to end, which a driver
/// declares with [`DriverCapabilities::PROVIDED_STREAM`]; one without it
/// (an embedded engine, a driver with no verified-TLS mode) is refused when
/// the machine connects. A driver this build does not register is left to the
/// machine to judge.
fn driver_support(state: &AppState, profile: &ConnectionProfile) -> DriverSupport {
    support_of(
        state
            .driver_for_profile(profile)
            .map(|driver| driver.metadata().capabilities),
        state.drivers().values().map(|driver| {
            let metadata = driver.metadata();
            (metadata.capabilities, metadata.display_name.clone())
        }),
    )
}

/// [`driver_support`] over plain data: the capabilities of the profile's own
/// driver (`None` when this build has none) and every registered driver's
/// capabilities and name.
fn support_of(
    own: Option<DriverCapabilities>,
    registered: impl Iterator<Item = (DriverCapabilities, String)>,
) -> DriverSupport {
    let serves = |capabilities: DriverCapabilities| {
        capabilities.contains(DriverCapabilities::PROVIDED_STREAM)
    };
    if own.is_none_or(serves) {
        return DriverSupport::Served;
    }
    let mut served: Vec<String> = registered
        .filter(|(capabilities, _)| serves(*capabilities))
        .map(|(_, name)| name)
        .collect();
    served.sort();
    served.dedup();
    DriverSupport::Unserved { served }
}

/// The connection to copy and everything it references, or `None` when it is
/// not a profile of this computer.
pub(super) fn gather(state: &AppState, profile_id: Uuid) -> Option<Gathered> {
    let profile = state
        .profiles()
        .iter()
        .find(|profile| profile.id == profile_id)?
        .clone();

    let tunnel = saved_tunnel_id(&profile).and_then(|id| state.ssh_tunnel_profile(id).cloned());
    let proxy = saved_proxy_id(&profile)
        .and_then(|id| state.proxies().iter().find(|proxy| proxy.id == id).cloned());
    let auth_profile_name = profile.auth_profile_id.and_then(|id| {
        state
            .list_auth_profiles()
            .into_iter()
            .find(|auth| auth.id == id)
            .map(|auth| auth.name)
    });
    let driver_label = state
        .driver_for_profile(&profile)
        .map(|driver| driver.metadata().display_name.clone())
        .unwrap_or_else(|| profile.driver_id());
    let driver_support = driver_support(state, &profile);
    let hooks: HookCounts = count_hooks(&profile, |binding| {
        state
            .hook_definitions()
            .get(binding)
            .is_some_and(|hook| matches!(hook.hook.kind, HookKind::Lua { .. }))
    });

    let literal_password = matches!(
        profile.value_refs.get(PASSWORD_FIELD),
        Some(ValueRef::Literal { .. })
    );
    let password_ref = (profile.save_password && !literal_password).then(|| profile.secret_ref());
    let remembered_password = state.remembered_connection_password(profile.id);
    let tunnel_host = tunnel
        .as_ref()
        .map(|saved| (saved.config.host.clone(), saved.config.port))
        .or_else(|| {
            profile
                .config
                .ssh_tunnel()
                .map(|inline| (inline.host.clone(), inline.port))
        });

    Some(Gathered {
        keyring: state.secret_store(),
        password_ref,
        remembered_password,
        tunnel_ref: tunnel.as_ref().map(dbflux_core::HasSecretRef::secret_ref),
        proxy_ref: proxy.as_ref().map(dbflux_core::HasSecretRef::secret_ref),
        tunnel_host,
        connection: state.get_connection(profile_id),
        source: CopySource {
            profile,
            driver_label,
            server_version: None,
            driver_support,
            auth_profile_name,
            ssh_tunnel: tunnel,
            proxy,
            hooks,
            has_password: false,
            has_tunnel_secret: false,
            has_proxy_secret: false,
            recorded_bastion_key: None,
            file_problems: Vec::new(),
            server_local_files: Vec::new(),
        },
    })
}

impl Gathered {
    pub(super) fn profile_name(&self) -> &str {
        &self.source.profile.name
    }

    /// Reads the keyring and the recorded host keys. Blocks. The third value is
    /// what a linked machine said about the version read: that it ran without
    /// an audit row. The dialog shows no result of it, so it tells the operator.
    pub(super) fn resolve(self) -> (CopySource, CopySecrets, Vec<dbflux_core::AuditGap>) {
        let mut source = self.source;
        let read = |secret_ref: &Option<String>| -> Option<SecretString> {
            let secret_ref = secret_ref.as_ref()?;
            let store = self
                .keyring
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !store.is_available() {
                return None;
            }
            store.get(secret_ref).unwrap_or_else(|error| {
                log::warn!("a secret could not be read for the copy: {error}");
                None
            })
        };

        let password = match source.profile.value_refs.get(PASSWORD_FIELD) {
            Some(ValueRef::Literal { value }) => Some(SecretString::from(value.clone())),
            _ => read(&self.password_ref).or(self.remembered_password),
        };
        let tunnel_secret = read(&self.tunnel_ref);
        let proxy_secret = read(&self.proxy_ref);

        let (server_version, gap) = self
            .connection
            .as_deref()
            .map_or((None, None), read_server_version);
        source.server_version = server_version;
        source.has_password = password.is_some();
        source.has_tunnel_secret = tunnel_secret.is_some();
        source.has_proxy_secret = proxy_secret.is_some();
        source.recorded_bastion_key = self
            .tunnel_host
            .as_ref()
            .and_then(|(host, port)| recorded_key(host, *port));

        let value = |secret: Option<SecretString>| {
            secret.map(|secret| SecretValue::new(secret.expose_secret().to_string()))
        };
        // Each file the connection names is read here, off the foreground. A
        // file that cannot be read stays a refusal of the copy; its content
        // is never kept beside a refusal.
        let (files, problems) = read_carried_files(&source);
        source.file_problems = problems;
        let files = if source.file_problems.is_empty() {
            files
        } else {
            Vec::new()
        };
        let secrets = CopySecrets {
            password: value(password),
            ssh_secret: value(tunnel_secret),
            proxy_secret: value(proxy_secret),
            files,
        };
        (source, secrets, gap.into_iter().collect())
    }
}

#[cfg(test)]
mod tests;

/// The server's version through the driver's own version query, as a
/// metadata read. A driver without one, or a query that fails, leaves it
/// unknown. Blocks.
fn read_server_version(
    connection: &dyn Connection,
) -> (Option<String>, Option<dbflux_core::AuditGap>) {
    let Ok(query) = connection.version_query() else {
        return (None, None);
    };
    let request =
        QueryRequest::new(query).with_confirmed_ceiling(ExecutionClassification::Metadata);
    let Ok(result) = connection.execute(&QueryRequest {
        limit: Some(1),
        ..request
    }) else {
        return (None, None);
    };
    let version = result
        .rows
        .first()
        .and_then(|row| row.first())
        .and_then(|value| extract_version(&value.as_display_string()));

    (version, result.audit_gap())
}

/// The first dotted number of a version banner (`PostgreSQL 16.2 (Debian…)`,
/// `redis_version:7.2.4`, `8.0.36`).
fn extract_version(answer: &str) -> Option<String> {
    answer
        .split(|character: char| character.is_whitespace() || character == ':' || character == ',')
        .find(|token| token.starts_with(|first: char| first.is_ascii_digit()))
        .map(|token| {
            token
                .chars()
                .take_while(|character| character.is_ascii_digit() || *character == '.')
                .collect::<String>()
                .trim_end_matches('.')
                .to_string()
        })
}

/// The fingerprint this computer recorded for `host:port`.
fn recorded_key(host: &str, port: u16) -> Option<String> {
    match dbflux_ssh::list_recorded_host_keys() {
        Ok(keys) => keys
            .into_iter()
            .find(|key| key.host == host && key.port == port)
            .map(|key| key.fingerprint),
        Err(error) => {
            log::warn!("the recorded host keys could not be read for the copy: {error}");
            None
        }
    }
}
