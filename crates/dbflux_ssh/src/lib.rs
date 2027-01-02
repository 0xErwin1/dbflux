#![allow(clippy::result_large_err)]

//! SSH tunneling support for DBFlux database drivers.
//!
//! Uses `dbflux_tunnel_core::Tunnel` for the shared RAII lifecycle and
//! implements `TunnelConnector` for SSH-specific forwarding logic.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(windows)]
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{DbError, SshAuthMethod, SshTunnelConfig};
use dbflux_tunnel_core::{ForwardingConnection, Tunnel, TunnelConnector, adaptive_sleep};
use ssh2::Session;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// OpenSSH config resolution
// ---------------------------------------------------------------------------

#[cfg(unix)]
pub mod dial;
pub mod host_key;
pub mod ssh_config;

pub use host_key::{
    EnrolledHostKey, InvalidHostKeyPin, RecordedHostKey, SshHostKeyError,
    is_reviewable_host_key_refusal, parse_host_key_pin,
};
pub use ssh_config::{
    ResolvedHost, SshConfigError, SshConfigFile, SshConfigHost, UnsupportedDirective,
};

/// Resolves the SSH config alias a tunnel references, if any, into the parameters to dial.
///
/// A tunnel with no alias is returned unchanged and no SSH config is read. An empty
/// or whitespace-only alias is an error. A resolution failure is an error: the stored
/// host, port and user are never used as a fallback (A7).
pub fn resolve_for_dial(config: &SshTunnelConfig) -> Result<SshTunnelConfig, DbError> {
    let Some(alias) = config.ssh_config_host.as_deref() else {
        let mut resolved = config.clone();
        resolved.ssh_config_host = None;
        return Ok(resolved);
    };
    let Some(home) = dirs::home_dir() else {
        return Err(DbError::connection_failed(format!(
            "No home directory available to resolve SSH config host '{alias}'"
        )));
    };
    resolve_for_dial_in(config, &ssh_config::local_user_from_env(), &home)
}

/// Same as [`resolve_for_dial`] with the home directory and local user injected, so callers
/// and tests never depend on the environment.
pub fn resolve_for_dial_in(
    config: &SshTunnelConfig,
    local_user: &str,
    home: &Path,
) -> Result<SshTunnelConfig, DbError> {
    resolve_dial_plan_in(config, local_user, home).map(|plan| plan.target)
}

/// Resolved SSH dial plan: zero or more `ProxyJump` bastions in dial order,
/// followed by the final target SSH server.
#[derive(Debug)]
struct ResolvedDialPlan {
    jump_hops: Vec<SshTunnelConfig>,
    target: SshTunnelConfig,
}

fn resolve_dial_plan(config: &SshTunnelConfig) -> Result<ResolvedDialPlan, DbError> {
    let Some(alias) = config.ssh_config_host.as_deref() else {
        let mut resolved = config.clone();
        resolved.ssh_config_host = None;
        return Ok(ResolvedDialPlan {
            jump_hops: Vec::new(),
            target: resolved,
        });
    };
    let Some(home) = dirs::home_dir() else {
        return Err(DbError::connection_failed(format!(
            "No home directory available to resolve SSH config host '{alias}'"
        )));
    };
    resolve_dial_plan_in(config, &ssh_config::local_user_from_env(), &home)
}

fn resolve_dial_plan_in(
    config: &SshTunnelConfig,
    local_user: &str,
    home: &Path,
) -> Result<ResolvedDialPlan, DbError> {
    let Some(alias) = config.ssh_config_host.as_deref() else {
        let mut resolved = config.clone();
        resolved.ssh_config_host = None;
        return Ok(ResolvedDialPlan {
            jump_hops: Vec::new(),
            target: resolved,
        });
    };
    if alias.trim().is_empty() {
        // A hand-edited row or an imported bundle can carry an empty alias;
        // it must never select a block (a `Host *` catch-all would match it)
        // and must never fall back to the stored host/port/user (A7).
        return Err(DbError::connection_failed(
            "SSH config host alias is empty; pick a host from the SSH config or clear the field",
        ));
    }

    let config_dir = home.join(".ssh");
    let config_path = config_dir.join("config");
    let file = SshConfigFile::load_with_home(&config_dir, home).map_err(|error| match error {
        SshConfigError::Read { path, message } => DbError::connection_failed(format!(
            "Failed to read SSH config {}: {message}",
            path.display()
        )),
        other => DbError::connection_failed(format!(
            "Failed to read SSH config {}: {other}",
            config_path.display()
        )),
    })?;

    let resolved = file
        .resolve_with_local_user(alias, local_user, home)
        .map_err(|error| match error {
            SshConfigError::UnknownHost { alias } => DbError::connection_failed(format!(
                "SSH config host '{alias}' was not found in {}",
                config_path.display()
            )),
            SshConfigError::UnsupportedHost { alias, directive } => {
                DbError::connection_failed(format!(
                    "SSH config host '{alias}' uses the {directive} directive, which DBFlux's \
                     SSH tunnel does not support"
                ))
            }
            SshConfigError::InvalidProxyJump { alias, detail } => DbError::connection_failed(
                format!("SSH config host '{alias}' has invalid ProxyJump: {detail}"),
            ),
            SshConfigError::ProxyJumpCycle { cycle } => DbError::connection_failed(format!(
                "SSH config ProxyJump cycle detected: {}",
                cycle.join(" -> ")
            )),
            SshConfigError::Read { path, message } => DbError::connection_failed(format!(
                "Failed to read SSH config {}: {message}",
                path.display()
            )),
        })?;

    let jump_hops = resolved
        .proxy_jump
        .into_iter()
        .map(|hop| SshTunnelConfig {
            host: hop.host_name,
            port: hop.port,
            user: hop.user.unwrap_or_else(|| local_user.to_string()),
            auth_method: SshAuthMethod::PrivateKey {
                key_path: hop.identity_file,
            },
            ssh_config_host: None,
        })
        .collect();

    Ok(ResolvedDialPlan {
        jump_hops,
        target: SshTunnelConfig {
            host: resolved.host_name,
            port: resolved.port,
            user: resolved.user.unwrap_or_else(|| local_user.to_string()),
            auth_method: resolve_auth_method(&config.auth_method, resolved.identity_file),
            ssh_config_host: None,
        },
    })
}

/// Auth precedence for a referenced host (A2): a `Password` profile stays
/// `Password` because the user chose it; a `PrivateKey` profile with a
/// non-empty `key_path` keeps that path; an empty or absent profile path
/// takes the config's `IdentityFile`, or stays `None` so the SSH agent and
/// the default keys are tried (S3).
fn resolve_auth_method(
    auth_method: &SshAuthMethod,
    identity_file: Option<PathBuf>,
) -> SshAuthMethod {
    match auth_method {
        SshAuthMethod::Password => SshAuthMethod::Password,
        SshAuthMethod::PrivateKey { key_path } => {
            let profile_path = key_path
                .as_ref()
                .filter(|path| !path.as_os_str().is_empty())
                .cloned();
            SshAuthMethod::PrivateKey {
                key_path: profile_path.or(identity_file),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Session passphrase vault
// ---------------------------------------------------------------------------

/// Session-scoped in-memory store for SSH key passphrases.
///
/// Passphrases are retained for the lifetime of the process and never
/// written to disk, logged, or serialized.
///
/// # Security note
/// Values are stored in process memory in clear text. This is intentional
/// for a local-first client where the OS keyring may not have the passphrase
/// (for example, newly imported keys). NEVER serialize, log, or persist the
/// inner map. The `Debug` implementation deliberately omits all values to
/// prevent accidental passphrase exposure in log output.
pub struct SessionPassphraseVault {
    inner: HashMap<Uuid, String>,
}

impl std::fmt::Debug for SessionPassphraseVault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionPassphraseVault")
            .field("count", &self.inner.len())
            .finish()
    }
}

impl SessionPassphraseVault {
    pub fn new() -> Self {
        Self {
            inner: HashMap::new(),
        }
    }

    /// Retrieve the passphrase stored for `id`, if any.
    pub fn get(&self, id: &Uuid) -> Option<&str> {
        self.inner.get(id).map(String::as_str)
    }

    /// Store or replace the passphrase for `id`.
    pub fn insert(&mut self, id: Uuid, passphrase: String) {
        self.inner.insert(id, passphrase);
    }

    /// Remove the passphrase for a specific tunnel.
    pub fn remove(&mut self, id: &Uuid) {
        self.inner.remove(id);
    }

    /// Remove all stored passphrases.
    pub fn clear(&mut self) {
        self.inner.clear();
    }
}

impl Default for SessionPassphraseVault {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Passphrase-required detection
// ---------------------------------------------------------------------------

/// Returns `true` when a `DbError` from `establish_session` indicates that
/// the SSH private key file requires a passphrase that was not supplied (or
/// that the supplied passphrase was wrong).
///
/// ssh2/libssh2 surfaces this as error messages containing phrases like
/// "Unable to extract public key" or "Failed to decrypt" or "bad decrypt".
pub fn is_passphrase_required_error(error: &DbError) -> bool {
    is_passphrase_required_error_str(&error.to_string())
}

/// Returns `true` when a plain-string error message from a connect attempt
/// indicates that the SSH private key requires a passphrase.
///
/// Use this variant when the original `DbError` has already been converted to
/// a `String` (e.g., after `Result::map_err(|e| e.to_string())`).
pub fn is_passphrase_required_error_str(msg: &str) -> bool {
    let lower = msg.to_lowercase();
    lower.contains("unable to extract public key")
        || lower.contains("failed to decrypt")
        || lower.contains("bad decrypt")
        || lower.contains("unable to open private key")
        || lower.contains("passphrase")
}

/// An active SSH tunnel that forwards local connections to a remote host.
///
/// All SSH operations are serialized through a single thread to avoid
/// libssh2 thread-safety issues. Shuts down on drop.
pub struct SshTunnel {
    inner: Tunnel,
}

impl SshTunnel {
    /// Start a new SSH tunnel forwarding to the specified remote host and port.
    ///
    /// Returns a tunnel that listens on a random local port. Use `local_port()`
    /// to get the assigned port number.
    pub fn start(session: Session, remote_host: String, remote_port: u16) -> Result<Self, DbError> {
        let connector = SshConnector { session };
        let inner = Tunnel::start(connector, remote_host, remote_port, "SSH")?;
        Ok(Self { inner })
    }

    /// Get the local port the tunnel is listening on.
    pub fn local_port(&self) -> u16 {
        self.inner.local_port()
    }
}

/// A started tunnel together with the SSH host it dials after config resolution.
pub struct OpenedSshTunnel {
    pub tunnel: SshTunnel,
    /// The resolved SSH host, so a caller's log line names the target it actually dialed.
    pub ssh_host: String,
}

/// Drivers connect to `127.0.0.1:tunnel.local_port()` with their own parameters
/// and keep the tunnel alive for as long as the connection uses it.
///
/// The bastion's host key is checked against the recorded keys only: a known
/// host must present its recorded key and an unknown host refuses. See
/// [`open_tunnel_with_host_key_pin`] for a caller that carries a pinned key.
pub fn open_tunnel(
    config: &SshTunnelConfig,
    secret: Option<&str>,
    db_host: &str,
    db_port: u16,
) -> Result<OpenedSshTunnel, DbError> {
    open_tunnel_with_host_key_pin(config, secret, db_host, db_port, None)
}

/// Like [`open_tunnel`], but when `pinned_fingerprint` is supplied the bastion
/// must present exactly that key ([`establish_session_pinned`]): an unknown
/// host with a matching pin connects and the key is recorded as an explicit
/// decision, and any other key refuses. With `None` it behaves exactly like
/// [`open_tunnel`].
///
/// The fingerprint is validated by the caller ([`parse_host_key_pin`]); a
/// value that cannot match any key refuses every connection.
pub fn open_tunnel_with_host_key_pin(
    config: &SshTunnelConfig,
    secret: Option<&str>,
    db_host: &str,
    db_port: u16,
    pinned_fingerprint: Option<&str>,
) -> Result<OpenedSshTunnel, DbError> {
    // Resolve before logging, so a tunnel that references a host from the user's SSH
    // config reports the target it actually dials.
    let plan = resolve_dial_plan(config)?;
    let resolved = &plan.target;
    log::info!(
        "[CONNECT] Starting SSH tunnel connection: {}@{}:{} -> {}:{}",
        resolved.user,
        resolved.host,
        resolved.port,
        db_host,
        db_port
    );

    let phase_start = std::time::Instant::now();
    let credentials = SshCredentials {
        secret,
        private_key: None,
    };
    let session = flatten_establish_error(establish_session_for_plan_pin(
        &plan,
        secret,
        pinned_fingerprint,
        |plan, _| establish_session_for_plan_with_expected_key(plan, credentials, None),
        |plan, _, fingerprint| {
            establish_session_for_plan_with_expected_key(plan, credentials, Some(fingerprint))
        },
    ))?;
    log::info!(
        "[CONNECT] SSH session phase completed in {:.2}ms",
        phase_start.elapsed().as_secs_f64() * 1000.0
    );

    log::info!("[SSH] Setting up tunnel to {}:{}", db_host, db_port);
    let phase_start = std::time::Instant::now();
    let tunnel = SshTunnel::start(session, db_host.to_string(), db_port)?;
    log::info!(
        "[SSH] Tunnel ready on 127.0.0.1:{} in {:.2}ms",
        tunnel.local_port(),
        phase_start.elapsed().as_secs_f64() * 1000.0
    );

    Ok(OpenedSshTunnel {
        tunnel,
        ssh_host: resolved.host.clone(),
    })
}

/// Picks the session establisher the pin selects: the pinned one when a
/// fingerprint is supplied, the recorded-keys-only one otherwise. The
/// establishers are parameters so the choice is testable without a server.
#[cfg(test)]
fn establish_session_for_pin<T>(
    config: &SshTunnelConfig,
    secret: Option<&str>,
    pinned_fingerprint: Option<&str>,
    unpinned: impl FnOnce(&SshTunnelConfig, Option<&str>) -> T,
    pinned: impl FnOnce(&SshTunnelConfig, Option<&str>, &str) -> T,
) -> T {
    match pinned_fingerprint {
        Some(fingerprint) => pinned(config, secret, fingerprint),
        None => unpinned(config, secret),
    }
}

fn establish_session_for_plan_pin<T>(
    plan: &ResolvedDialPlan,
    secret: Option<&str>,
    pinned_fingerprint: Option<&str>,
    unpinned: impl FnOnce(&ResolvedDialPlan, Option<&str>) -> T,
    pinned: impl FnOnce(&ResolvedDialPlan, Option<&str>, &str) -> T,
) -> T {
    match pinned_fingerprint {
        Some(fingerprint) => pinned(plan, secret, fingerprint),
        None => unpinned(plan, secret),
    }
}

struct SshConnector {
    session: Session,
}

// Safety: all `Session` access is serialized to the tunnel thread.
#[expect(
    unsafe_code,
    reason = "redundant with the auto trait: ssh2 0.9.6 Session is documented Send (Session wraps Arc<Mutex<SessionInner>>); the explicit impl is kept as the recorded contract for tunnel-thread access"
)]
unsafe impl Send for SshConnector {}

impl TunnelConnector for SshConnector {
    fn test_connection(&self, remote_host: &str, remote_port: u16) -> Result<(), DbError> {
        self.session.set_blocking(true);
        let test_channel = self
            .session
            .channel_direct_tcpip(remote_host, remote_port, None)
            .map_err(|e| {
                DbError::connection_failed(format!(
                    "SSH tunnel test failed - cannot reach {}:{} through SSH server: {}",
                    remote_host, remote_port, e
                ))
            })?;

        drop(test_channel);
        Ok(())
    }

    fn run_tunnel_loop(
        self,
        listener: TcpListener,
        remote_host: String,
        remote_port: u16,
        shutdown: Arc<AtomicBool>,
    ) {
        run_ssh_tunnel_loop(listener, self.session, remote_host, remote_port, shutdown);
    }
}

/// An [`establish_session`] failure that keeps a host-key refusal typed, so
/// [`test_tunnel_connection`] can classify it without parsing messages.
enum EstablishError {
    /// The C1 policy refused the presented host key.
    HostKey(SshHostKeyError),
    /// Any other failure: dial, handshake, store I/O or authentication.
    Other(DbError),
}

/// What a session authenticates with besides the tunnel's own settings.
///
/// A key kept as content (a machine's store holds the key a copy carried) is
/// handed to the SSH library from memory and never written to a file; a
/// tunnel with `private_key` set offers that key and nothing else — no agent,
/// no default key files of whoever runs the process.
#[derive(Clone, Copy, Default)]
pub struct SshCredentials<'a> {
    /// The password, or the passphrase of the key.
    pub secret: Option<&'a str>,
    /// The content of the private key, in OpenSSH or PEM text.
    pub private_key: Option<&'a str>,
}

impl std::fmt::Debug for SshCredentials<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SshCredentials")
            .field("secret", &self.secret.map(|_| "[REDACTED]"))
            .field("private_key", &self.private_key.map(|_| "[REDACTED]"))
            .finish()
    }
}

/// Establish an SSH session using the provided configuration.
///
/// This handles TCP connection, handshake, host-key verification and
/// authentication. Host keys are never trusted on first use (C1): a known
/// host must present its recorded key, and an unknown host refuses unless
/// the key was enrolled explicitly beforehand.
pub fn establish_session(
    config: &SshTunnelConfig,
    secret: Option<&str>,
) -> Result<Session, DbError> {
    flatten_establish_error(establish_session_with_expected_key(
        config,
        SshCredentials {
            secret,
            private_key: None,
        },
        None,
    ))
}

/// Like [`establish_session`], but the server must present the key
/// `pinned_fingerprint` names (C1) — on every connection, known host or not:
/// the pin, not the recorded store, is the trust anchor, so a stored match
/// never overrides a conflicting pin.
///
/// Daemon and headless callers pass the pinned key and never enroll: there
/// is no one to confirm a first-use key, so anything that does not match the
/// pin refuses. A matching pin also records the verified key, so a later
/// change is caught even if the pin stops being supplied.
pub fn establish_session_pinned(
    config: &SshTunnelConfig,
    secret: Option<&str>,
    pinned_fingerprint: &str,
) -> Result<Session, DbError> {
    flatten_establish_error(establish_session_with_expected_key(
        config,
        SshCredentials {
            secret,
            private_key: None,
        },
        Some(pinned_fingerprint),
    ))
}

fn flatten_establish_error(result: Result<Session, EstablishError>) -> Result<Session, DbError> {
    match result {
        Ok(session) => Ok(session),
        Err(EstablishError::HostKey(error)) => Err(error.into()),
        Err(EstablishError::Other(error)) => Err(error),
    }
}

fn establish_session_with_expected_key(
    config: &SshTunnelConfig,
    credentials: SshCredentials<'_>,
    expected_host_key: Option<&str>,
) -> Result<Session, EstablishError> {
    let plan = resolve_dial_plan(config).map_err(EstablishError::Other)?;
    establish_session_for_plan_with_expected_key(&plan, credentials, expected_host_key)
}

#[cfg(unix)]
impl<T: std::os::fd::AsRawFd> std::os::fd::AsRawFd for CancelOnDrop<T> {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.stream.as_raw_fd()
    }
}

#[cfg(windows)]
impl<T: std::os::windows::io::AsSocket> std::os::windows::io::AsSocket for CancelOnDrop<T> {
    fn as_socket(&self) -> std::os::windows::io::BorrowedSocket<'_> {
        self.stream.as_socket()
    }
}

fn establish_session_for_plan_with_expected_key(
    plan: &ResolvedDialPlan,
    credentials: SshCredentials<'_>,
    expected_host_key: Option<&str>,
) -> Result<Session, EstablishError> {
    establish_session_verified_with_plan(
        plan,
        credentials,
        |session, host, port| host_key::verify_host_key_typed(session, host, port, None),
        |session, host, port| {
            host_key::verify_host_key_typed(session, host, port, expected_host_key)
        },
    )
}

/// The host-key decision of one establishment: `Ok(Ok(()))` accepts the key
/// the session presented, `Ok(Err(_))` is a policy refusal and the outer
/// error a store failure.
type HostKeyVerdict = Result<Result<(), SshHostKeyError>, DbError>;

/// Dials, handshakes, asks `verify` about the presented host key and
/// authenticates. Every establishment goes through here, so the order is the
/// same for all of them: no credential is offered to a host that was not
/// accepted.
#[cfg(test)]
fn establish_session_verified(
    config: &SshTunnelConfig,
    credentials: SshCredentials<'_>,
    verify_hop: impl Fn(&Session, &str, u16) -> HostKeyVerdict,
    verify_target: impl FnOnce(&Session, &str, u16) -> HostKeyVerdict,
) -> Result<Session, EstablishError> {
    let plan = resolve_dial_plan(config).map_err(EstablishError::Other)?;
    establish_session_verified_with_plan(&plan, credentials, verify_hop, verify_target)
}

fn establish_session_verified_with_plan(
    plan: &ResolvedDialPlan,
    credentials: SshCredentials<'_>,
    verify_hop: impl Fn(&Session, &str, u16) -> HostKeyVerdict,
    verify_target: impl FnOnce(&Session, &str, u16) -> HostKeyVerdict,
) -> Result<Session, EstablishError> {
    establish_session_with_plan(plan, credentials, verify_hop, verify_target)
}

fn establish_session_with_plan(
    plan: &ResolvedDialPlan,
    credentials: SshCredentials<'_>,
    verify_hop: impl Fn(&Session, &str, u16) -> HostKeyVerdict,
    verify_target: impl FnOnce(&Session, &str, u16) -> HostKeyVerdict,
) -> Result<Session, EstablishError> {
    let total_start = std::time::Instant::now();

    let hop_secret = if matches!(plan.target.auth_method, SshAuthMethod::PrivateKey { .. }) {
        credentials.secret
    } else {
        None
    };

    let mut upstream: Option<Session> = None;
    for hop in &plan.jump_hops {
        let session =
            dial_and_handshake_hop(upstream.take(), hop).map_err(EstablishError::Other)?;
        verify_hop(&session, &hop.host, hop.port)
            .map_err(EstablishError::Other)
            .and_then(|typed| typed.map_err(EstablishError::HostKey))?;
        authenticate_session(
            &session,
            hop,
            SshCredentials {
                secret: hop_secret,
                private_key: None,
            },
        )
        .map_err(EstablishError::Other)?;
        upstream = Some(session);
    }

    let target = &plan.target;
    let session = dial_and_handshake_hop(upstream, target).map_err(EstablishError::Other)?;

    verify_target(&session, &target.host, target.port)
        .map_err(EstablishError::Other)
        .and_then(|typed| typed.map_err(EstablishError::HostKey))?;

    authenticate_session(&session, target, credentials).map_err(EstablishError::Other)?;

    log::info!(
        "[SSH] Session established, total time: {:.2}ms",
        total_start.elapsed().as_secs_f64() * 1000.0
    );

    Ok(session)
}

fn authenticate_session(
    session: &Session,
    config: &SshTunnelConfig,
    credentials: SshCredentials<'_>,
) -> Result<(), DbError> {
    log::info!("[SSH] Phase 3/3: Authenticating as {}", config.user);
    let phase_start = std::time::Instant::now();

    let secret = credentials.secret;
    match &config.auth_method {
        SshAuthMethod::PrivateKey { key_path } => {
            match credentials.private_key {
                Some(private_key) => {
                    authenticate_with_key_content(session, &config.user, private_key, secret)
                }
                None => authenticate_with_key(session, &config.user, key_path.as_deref(), secret),
            }?;
        }
        SshAuthMethod::Password => {
            let password = secret.ok_or_else(|| {
                DbError::connection_failed("SSH password required but not provided".to_string())
            })?;
            session
                .userauth_password(&config.user, password)
                .map_err(|e| {
                    DbError::connection_failed(format!("SSH password authentication failed: {}", e))
                })?;
        }
    }

    if !session.authenticated() {
        return Err(DbError::connection_failed(
            "SSH authentication failed".to_string(),
        ));
    }

    log::info!(
        "[SSH] Phase 3/3: Authentication completed in {:.2}ms",
        phase_start.elapsed().as_secs_f64() * 1000.0
    );
    Ok(())
}

/// Opens a connection (directly over TCP or through an upstream `direct-tcpip`
/// `ProxyJump` session) and runs the SSH handshake.
fn dial_and_handshake_hop(
    upstream: Option<Session>,
    config: &SshTunnelConfig,
) -> Result<Session, DbError> {
    log::info!(
        "[SSH] Phase 1/3: {} connect to {}:{}",
        if upstream.is_some() {
            "ProxyJump"
        } else {
            "TCP"
        },
        config.host,
        config.port
    );
    let phase_start = std::time::Instant::now();
    let mut session = Session::new()
        .map_err(|e| DbError::connection_failed(format!("Failed to create SSH session: {}", e)))?;

    match upstream {
        Some(jump_session) => {
            attach_jump_stream(&mut session, jump_session, &config.host, config.port)?;
        }
        None => {
            let tcp = TcpStream::connect((&*config.host, config.port)).map_err(|e| {
                DbError::connection_failed(format!(
                    "Failed to connect to SSH server {}:{}: {}",
                    config.host, config.port, e
                ))
            })?;
            tcp.set_nodelay(true).ok();
            tcp.set_read_timeout(Some(std::time::Duration::from_secs(30)))
                .ok();
            tcp.set_write_timeout(Some(std::time::Duration::from_secs(30)))
                .ok();
            session.set_tcp_stream(tcp);
        }
    }

    log::info!(
        "[SSH] Phase 1/3: Connect completed in {:.2}ms",
        phase_start.elapsed().as_secs_f64() * 1000.0
    );

    log::info!("[SSH] Phase 2/3: Creating SSH session and handshake");
    let phase_start = std::time::Instant::now();
    session.set_timeout(30000);
    session
        .handshake()
        .map_err(|e| DbError::connection_failed(format!("SSH handshake failed: {}", e)))?;
    log::info!(
        "[SSH] Phase 2/3: Handshake with {}:{} completed in {:.2}ms",
        config.host,
        config.port,
        phase_start.elapsed().as_secs_f64() * 1000.0
    );

    Ok(session)
}

#[cfg(unix)]
fn attach_jump_stream(
    session: &mut Session,
    jump_session: Session,
    next_host: &str,
    next_port: u16,
) -> Result<(), DbError> {
    let channel = jump_session
        .channel_direct_tcpip(next_host, next_port, None)
        .map_err(|e| {
            DbError::connection_failed(format!(
                "Failed to open ProxyJump direct-tcpip channel to {next_host}:{next_port}: {e}"
            ))
        })?;
    let (client_stream, bridge_stream) = std::os::unix::net::UnixStream::pair().map_err(|e| {
        DbError::connection_failed(format!("Failed to create ProxyJump socket pair: {e}"))
    })?;
    client_stream
        .set_read_timeout(Some(std::time::Duration::from_secs(30)))
        .ok();
    client_stream
        .set_write_timeout(Some(std::time::Duration::from_secs(30)))
        .ok();

    let cancelled = Arc::new(AtomicBool::new(false));
    let bridge_cancelled = Arc::clone(&cancelled);
    std::thread::Builder::new()
        .name("dbflux-ssh-jump".to_string())
        .spawn(move || {
            run_jump_bridge(jump_session, channel, bridge_stream, bridge_cancelled);
        })
        .map_err(|e| {
            DbError::connection_failed(format!("Failed to spawn ProxyJump bridge thread: {e}"))
        })?;

    session.set_tcp_stream(CancelOnDrop::new(client_stream, cancelled));
    Ok(())
}

#[cfg(not(unix))]
fn attach_jump_stream(
    session: &mut Session,
    jump_session: Session,
    next_host: &str,
    next_port: u16,
) -> Result<(), DbError> {
    let channel = jump_session
        .channel_direct_tcpip(next_host, next_port, None)
        .map_err(|e| {
            DbError::connection_failed(format!(
                "Failed to open ProxyJump direct-tcpip channel to {next_host}:{next_port}: {e}"
            ))
        })?;
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| {
        DbError::connection_failed(format!("Failed to bind ProxyJump local bridge: {e}"))
    })?;
    let local_addr = listener.local_addr().map_err(|e| {
        DbError::connection_failed(format!("Failed to read ProxyJump bridge address: {e}"))
    })?;
    let tcp = TcpStream::connect(local_addr).map_err(|e| {
        DbError::connection_failed(format!("Failed to connect to ProxyJump bridge: {e}"))
    })?;
    let expected_peer = tcp.local_addr().map_err(|e| {
        DbError::connection_failed(format!("Failed to identify ProxyJump bridge client: {e}"))
    })?;
    tcp.set_nodelay(true).ok();
    tcp.set_read_timeout(Some(std::time::Duration::from_secs(30)))
        .ok();
    tcp.set_write_timeout(Some(std::time::Duration::from_secs(30)))
        .ok();

    let cancelled = Arc::new(AtomicBool::new(false));
    let bridge_cancelled = Arc::clone(&cancelled);
    std::thread::Builder::new()
        .name("dbflux-ssh-jump".to_string())
        .spawn(move || {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let local_stream = loop {
                match listener.accept() {
                    Ok((stream, peer)) if peer == expected_peer => break stream,
                    Ok((stream, _)) => drop(stream),
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(error) => {
                        log::debug!("[SSH] ProxyJump bridge accept failed: {error}");
                        return;
                    }
                }
                if std::time::Instant::now() >= deadline {
                    log::debug!("[SSH] ProxyJump bridge client did not arrive before deadline");
                    return;
                }
            };
            drop(listener);
            local_stream.set_nodelay(true).ok();
            run_jump_bridge(jump_session, channel, local_stream, bridge_cancelled);
        })
        .map_err(|e| {
            DbError::connection_failed(format!("Failed to spawn ProxyJump bridge thread: {e}"))
        })?;

    session.set_tcp_stream(CancelOnDrop::new(tcp, cancelled));
    Ok(())
}

struct CancelOnDrop<T> {
    stream: T,
    cancelled: Arc<AtomicBool>,
}

impl<T> CancelOnDrop<T> {
    fn new(stream: T, cancelled: Arc<AtomicBool>) -> Self {
        Self { stream, cancelled }
    }
}

impl<T: Read> Read for CancelOnDrop<T> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.stream.read(buffer)
    }
}

impl<T: Write> Write for CancelOnDrop<T> {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.stream.write(buffer)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.stream.flush()
    }
}

impl<T> Drop for CancelOnDrop<T> {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
    }
}

fn flush_pending(
    pending: &mut Vec<u8>,
    mut write: impl FnMut(&[u8]) -> std::io::Result<usize>,
) -> std::io::Result<bool> {
    let mut moved = false;
    while !pending.is_empty() {
        match write(pending) {
            Ok(0) => break,
            Ok(count) => {
                pending.drain(..count);
                moved = true;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(moved)
}

trait JumpLocalSocket: Read + Write + Send + 'static {
    fn set_nonblocking_mode(&self) -> std::io::Result<()>;
    fn shutdown_side(&self, how: std::net::Shutdown);
}

#[cfg(unix)]
impl JumpLocalSocket for std::os::unix::net::UnixStream {
    fn set_nonblocking_mode(&self) -> std::io::Result<()> {
        self.set_nonblocking(true)
    }

    fn shutdown_side(&self, how: std::net::Shutdown) {
        self.shutdown(how).ok();
    }
}

impl JumpLocalSocket for TcpStream {
    fn set_nonblocking_mode(&self) -> std::io::Result<()> {
        self.set_nonblocking(true)
    }

    fn shutdown_side(&self, how: std::net::Shutdown) {
        self.shutdown(how).ok();
    }
}

trait JumpRemote: Read + Write {
    fn remote_eof(&self) -> bool;
    fn send_remote_eof(&mut self) -> std::io::Result<()>;
    fn close_remote(&mut self) -> std::io::Result<()>;
}

impl JumpRemote for ssh2::Channel {
    fn remote_eof(&self) -> bool {
        self.eof()
    }

    fn send_remote_eof(&mut self) -> std::io::Result<()> {
        self.send_eof().map_err(std::io::Error::from)
    }

    fn close_remote(&mut self) -> std::io::Result<()> {
        self.close().map_err(std::io::Error::from)
    }
}

/// Non-blocking pump between a `ProxyJump` `direct-tcpip` channel and the local
/// socket fed to the downstream `ssh2::Session`. Buffers pending writes on
/// `WouldBlock` / `Interrupted` so backpressure never drops the SSH session.
fn run_jump_bridge<L: JumpLocalSocket>(
    jump_session: Session,
    channel: ssh2::Channel,
    local: L,
    cancelled: Arc<AtomicBool>,
) {
    if local.set_nonblocking_mode().is_err() {
        return;
    }
    jump_session.set_blocking(false);

    let mut bridge = JumpBridge::new(channel, local, cancelled);
    while !bridge.released {
        let moved = bridge.step();
        adaptive_sleep(moved, true);
    }
    drop(jump_session);
}

struct JumpBridge<R: JumpRemote, L: JumpLocalSocket> {
    remote: R,
    local: L,
    cancelled: Arc<AtomicBool>,
    to_remote: Vec<u8>,
    to_local: Vec<u8>,
    local_finished: bool,
    eof_sent: bool,
    remote_finished: bool,
    local_shut: bool,
    failed: bool,
    released: bool,
    buffer: Vec<u8>,
}

impl<R: JumpRemote, L: JumpLocalSocket> JumpBridge<R, L> {
    fn new(remote: R, local: L, cancelled: Arc<AtomicBool>) -> Self {
        Self {
            remote,
            local,
            cancelled,
            to_remote: Vec::new(),
            to_local: Vec::new(),
            local_finished: false,
            eof_sent: false,
            remote_finished: false,
            local_shut: false,
            failed: false,
            released: false,
            buffer: vec![0_u8; 16 * 1024],
        }
    }

    fn step(&mut self) -> bool {
        if self.released {
            return false;
        }
        let mut moved = false;
        moved |= self.flush_to_remote();
        moved |= self.read_from_local();
        moved |= self.flush_to_remote();
        moved |= self.flush_to_local();
        moved |= self.read_from_remote();
        moved |= self.flush_to_local();
        moved |= self.finish_halves();

        let drained = self.to_remote.is_empty() && self.to_local.is_empty();
        if self.cancelled.load(Ordering::Acquire)
            || self.failed
            || (self.local_finished && self.remote_finished && drained)
        {
            self.release();
            moved = true;
        }
        moved
    }

    fn release(&mut self) {
        if !self.released {
            self.released = true;
            if let Err(error) = self.remote.close_remote() {
                log::debug!("[SSH] ProxyJump channel close failed: {error}");
            }
            self.local.shutdown_side(std::net::Shutdown::Both);
        }
    }

    fn flush_to_remote(&mut self) -> bool {
        match flush_pending(&mut self.to_remote, |pending| self.remote.write(pending)) {
            Ok(moved) => moved,
            Err(error) => {
                log::debug!("[SSH] ProxyJump channel write failed: {error}");
                self.failed = true;
                true
            }
        }
    }

    fn read_from_local(&mut self) -> bool {
        if self.local_finished || !self.to_remote.is_empty() {
            return false;
        }
        match self.local.read(&mut self.buffer) {
            Ok(0) => {
                self.local_finished = true;
                true
            }
            Ok(count) => {
                if let Some(chunk) = self.buffer.get(..count) {
                    self.to_remote.extend_from_slice(chunk);
                }
                true
            }
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    || error.kind() == std::io::ErrorKind::Interrupted =>
            {
                false
            }
            Err(error) => {
                log::debug!("[SSH] ProxyJump local read failed: {error}");
                self.failed = true;
                true
            }
        }
    }

    fn flush_to_local(&mut self) -> bool {
        match flush_pending(&mut self.to_local, |pending| self.local.write(pending)) {
            Ok(moved) => moved,
            Err(error) => {
                log::debug!("[SSH] ProxyJump local write failed: {error}");
                self.failed = true;
                true
            }
        }
    }

    fn read_from_remote(&mut self) -> bool {
        if self.remote_finished || !self.to_local.is_empty() {
            return false;
        }
        match self.remote.read(&mut self.buffer) {
            Ok(0) => {
                if self.remote.remote_eof() {
                    self.remote_finished = true;
                    return true;
                }
                false
            }
            Ok(count) => {
                if let Some(chunk) = self.buffer.get(..count) {
                    self.to_local.extend_from_slice(chunk);
                }
                true
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if self.remote.remote_eof() {
                    self.remote_finished = true;
                    return true;
                }
                false
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => false,
            Err(error) => {
                log::debug!("[SSH] ProxyJump channel read failed: {error}");
                self.failed = true;
                true
            }
        }
    }

    fn finish_halves(&mut self) -> bool {
        let mut moved = false;
        if self.local_finished && self.to_remote.is_empty() && !self.eof_sent {
            match self.remote.send_remote_eof() {
                Ok(()) => {
                    self.eof_sent = true;
                    moved = true;
                }
                Err(io_err) => {
                    if io_err.kind() != std::io::ErrorKind::WouldBlock {
                        log::debug!("[SSH] ProxyJump channel eof failed: {io_err}");
                        self.eof_sent = true;
                    }
                }
            }
        }
        if self.remote_finished && self.to_local.is_empty() && !self.local_shut {
            self.local.shutdown_side(std::net::Shutdown::Write);
            self.local_shut = true;
            moved = true;
        }
        moved
    }
}

/// Walks the `ProxyJump` chain to the first hop whose host key is not yet
/// recorded (or the final target if every jump hop is already known), returning
/// that hop's handshaked `Session` and resolved `(host, port)`.
fn dial_first_untrusted_hop(
    config: &SshTunnelConfig,
    secret: Option<&str>,
) -> Result<(Session, SshTunnelConfig), DbError> {
    let plan = resolve_dial_plan(config)?;
    let known_hosts = host_key::tofu_known_hosts_path()?;
    dial_first_untrusted_hop_in(&plan, secret, &known_hosts)
}

fn dial_first_untrusted_hop_in(
    plan: &ResolvedDialPlan,
    secret: Option<&str>,
    known_hosts: &Path,
) -> Result<(Session, SshTunnelConfig), DbError> {
    let hop_secret = if matches!(plan.target.auth_method, SshAuthMethod::PrivateKey { .. }) {
        secret
    } else {
        None
    };
    let mut upstream: Option<Session> = None;

    for hop in &plan.jump_hops {
        let session = dial_and_handshake_hop(upstream.take(), hop)?;
        let (key, _) = session.host_key().ok_or_else(|| {
            DbError::connection_failed("SSH server did not present a host key".to_string())
        })?;
        match host_key::verify_host_key_at_typed(known_hosts, &hop.host, hop.port, key, None)? {
            Ok(()) => {
                authenticate_session(
                    &session,
                    hop,
                    SshCredentials {
                        secret: hop_secret,
                        private_key: None,
                    },
                )?;
                upstream = Some(session);
            }
            Err(SshHostKeyError::Unknown { .. }) => {
                return Ok((session, hop.clone()));
            }
            Err(other) => {
                return Err(other.into());
            }
        }
    }

    let session = dial_and_handshake_hop(upstream, &plan.target)?;
    Ok((session, plan.target.clone()))
}

/// Reads the host key the server named by `config` presents, without pinning
/// it, so a caller can show the fingerprint before deciding to trust it (C1).
pub fn fetch_host_key_fingerprint(config: &SshTunnelConfig) -> Result<String, DbError> {
    fetch_host_key_fingerprint_with_secret(config, None)
}

/// Same as [`fetch_host_key_fingerprint`], passing `secret` (key passphrase)
/// when authenticating through already-trusted `ProxyJump` bastions.
pub fn fetch_host_key_fingerprint_with_secret(
    config: &SshTunnelConfig,
    secret: Option<&str>,
) -> Result<String, DbError> {
    fetch_untrusted_host_key_with_secret(config, secret).map(|(fingerprint, _)| fingerprint)
}

fn fetch_untrusted_host_key_with_secret(
    config: &SshTunnelConfig,
    secret: Option<&str>,
) -> Result<(String, SshTunnelConfig), DbError> {
    let (session, resolved) = dial_first_untrusted_hop(config, secret)?;
    let fingerprint = host_key::session_fingerprint(&session)?;
    Ok((fingerprint, resolved))
}

/// Connects to the SSH server named by `config`, captures the host key it
/// presents, and pins it for future connections: the explicit enrollment
/// decision of C1, never a side effect of connecting. Returns the pinned
/// fingerprint so the caller can show it for out-of-band comparison.
///
/// `expected_fingerprint`, when supplied, must match the presented key, so an
/// enrollment also proves the key did not change since the caller read it. A
/// different key already recorded for the host is never replaced.
pub fn enroll_host_key(
    config: &SshTunnelConfig,
    expected_fingerprint: Option<&str>,
) -> Result<EnrolledHostKey, DbError> {
    enroll_host_key_with_secret(config, expected_fingerprint, None)
}

/// Same as [`enroll_host_key`], passing `secret` (key passphrase) when
/// authenticating through already-trusted `ProxyJump` bastions.
pub fn enroll_host_key_with_secret(
    config: &SshTunnelConfig,
    expected_fingerprint: Option<&str>,
    secret: Option<&str>,
) -> Result<EnrolledHostKey, DbError> {
    let (session, resolved) = dial_first_untrusted_hop(config, secret)?;
    let (key, _) = session.host_key().ok_or_else(|| {
        DbError::connection_failed("SSH server did not present a host key".to_string())
    })?;
    let known_hosts = host_key::tofu_known_hosts_path()?;
    host_key::enroll_host_key_at(
        &known_hosts,
        &resolved.host,
        resolved.port,
        key,
        expected_fingerprint,
    )
}

/// The typed outcome of an SSH tunnel test (the Settings form's Test tunnel
/// action): the two host-key refusals carry their fingerprints, so the form
/// can offer the trust action without parsing error strings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SshTestOutcome {
    /// The session established: the recorded key matched and authentication
    /// succeeded.
    Connected,
    /// The host is not recorded. `presented` is the fingerprint the server
    /// presented during the test handshake — the fingerprint to show next
    /// to the Trust this host action.
    UnknownHostKey {
        host: String,
        port: u16,
        presented: String,
    },
    /// The host is recorded but the server presented a different key. There
    /// is no trust action for this state: a changed key is either a rebuilt
    /// host or an interception.
    ChangedHostKey {
        host: String,
        port: u16,
        recorded: String,
        presented: String,
    },
    /// Any other failure, with its message.
    Failed(String),
}

/// Runs the SSH tunnel test for `config`, classifying the two host-key
/// refusals the Settings form renders with their fingerprints and a trust
/// action.
pub fn test_tunnel_connection(config: &SshTunnelConfig, secret: Option<&str>) -> SshTestOutcome {
    match establish_session_with_expected_key(
        config,
        SshCredentials {
            secret,
            private_key: None,
        },
        None,
    ) {
        Ok(_) => SshTestOutcome::Connected,
        Err(EstablishError::HostKey(error)) => match error {
            SshHostKeyError::Unknown {
                host,
                port,
                presented,
            } => SshTestOutcome::UnknownHostKey {
                host,
                port,
                presented,
            },
            SshHostKeyError::Changed {
                host,
                port,
                recorded,
                presented,
            } => SshTestOutcome::ChangedHostKey {
                host,
                port,
                recorded,
                presented,
            },
            SshHostKeyError::Mismatch { .. } => SshTestOutcome::Failed(error.to_string()),
        },
        Err(EstablishError::Other(error)) => SshTestOutcome::Failed(error.to_string()),
    }
}

/// The desktop's Trust this host action for an unknown SSH host (C1's
/// show-then-pin flow): pin the host key, accepting only `shown_fingerprint`
/// — the fingerprint the test outcome showed and the user confirmed.
///
/// The seam re-fetches the key the server presents
/// ([`fetch_host_key_fingerprint`]) and refuses when it no longer matches
/// the shown fingerprint; the enrollment then goes through
/// [`enroll_host_key`] with exactly that fingerprint, whose own expected
/// check re-verifies it on the enrollment's dial. A key that changed between
/// the show and the click therefore leaves the host untrusted.
pub fn trust_presented_host_key(
    config: &SshTunnelConfig,
    shown_fingerprint: &str,
) -> Result<EnrolledHostKey, DbError> {
    trust_presented_host_key_with_secret(config, shown_fingerprint, None)
}

/// Same as [`trust_presented_host_key`], forwarding `secret` (key passphrase)
/// so already-trusted `ProxyJump` bastions using passphrase-protected keys
/// can be traversed before enrolling the downstream host.
pub fn trust_presented_host_key_with_secret(
    config: &SshTunnelConfig,
    shown_fingerprint: &str,
    secret: Option<&str>,
) -> Result<EnrolledHostKey, DbError> {
    trust_presented_host_key_with_secret_using(
        config,
        shown_fingerprint,
        secret,
        fetch_untrusted_host_key_with_secret,
        enroll_host_key_with_secret,
    )
}

/// Secret-aware show-then-pin seam with the dial operations injected.
#[cfg(test)]
fn trust_presented_host_key_with(
    config: &SshTunnelConfig,
    shown_fingerprint: &str,
    fetch: impl Fn(&SshTunnelConfig) -> Result<String, DbError>,
    mut enroll: impl FnMut(&SshTunnelConfig, Option<&str>) -> Result<EnrolledHostKey, DbError>,
) -> Result<EnrolledHostKey, DbError> {
    let resolved = resolve_for_dial(config)?;
    trust_presented_host_key_with_secret_using(
        config,
        shown_fingerprint,
        None,
        |config, _| Ok((fetch(config)?, resolved.clone())),
        |config, expected, _| enroll(config, expected),
    )
}

fn trust_presented_host_key_with_secret_using(
    config: &SshTunnelConfig,
    shown_fingerprint: &str,
    secret: Option<&str>,
    fetch: impl Fn(&SshTunnelConfig, Option<&str>) -> Result<(String, SshTunnelConfig), DbError>,
    mut enroll: impl FnMut(
        &SshTunnelConfig,
        Option<&str>,
        Option<&str>,
    ) -> Result<EnrolledHostKey, DbError>,
) -> Result<EnrolledHostKey, DbError> {
    let (presented, resolved) = fetch(config, secret)?;
    let shown = host_key::normalize_fingerprint(shown_fingerprint);
    if presented != shown {
        return Err(SshHostKeyError::Mismatch {
            host: resolved.host,
            port: resolved.port,
            expected: shown,
            presented,
        }
        .into());
    }
    // Enroll exactly the fingerprint the user was shown; the enrollment's
    // own expected-key check re-verifies it on its dial.
    enroll(config, Some(&shown), secret)
}

/// Lists the host keys this desktop has recorded for SSH tunnels, sorted by
/// host then port.
pub fn list_recorded_host_keys() -> Result<Vec<RecordedHostKey>, DbError> {
    let known_hosts = host_key::tofu_known_hosts_path()?;
    host_key::list_recorded_host_keys_at(&known_hosts)
}

/// Lists the recorded host keys in `known_hosts`: the path-injected core of
/// [`list_recorded_host_keys`], and the seam a caller with its own store
/// file uses.
pub fn list_recorded_host_keys_in(known_hosts: &Path) -> Result<Vec<RecordedHostKey>, DbError> {
    host_key::list_recorded_host_keys_at(known_hosts)
}

/// Removes the recorded host key of `host:port`. Returns whether a key was
/// recorded; after a removal the next connection to the host refuses as
/// unknown until a new key is enrolled.
pub fn remove_recorded_host_key(host: &str, port: u16) -> Result<bool, DbError> {
    let known_hosts = host_key::tofu_known_hosts_path()?;
    host_key::remove_recorded_host_key_at(&known_hosts, host, port)
}

/// Removes the recorded host key of `host:port` in `known_hosts`: the
/// path-injected core of [`remove_recorded_host_key`].
pub fn remove_recorded_host_key_in(
    known_hosts: &Path,
    host: &str,
    port: u16,
) -> Result<bool, DbError> {
    host_key::remove_recorded_host_key_at(known_hosts, host, port)
}

/// Expand `~` at the start of a path to the user's home directory.
fn expand_tilde(path: &Path) -> std::path::PathBuf {
    let path_str = path.to_string_lossy();

    let Some(home) = dirs::home_dir() else {
        return path.to_path_buf();
    };

    if let Some(stripped) = path_str.strip_prefix("~/") {
        return home.join(stripped);
    }

    if path_str == "~" {
        return home;
    }

    path.to_path_buf()
}

// ---------------------------------------------------------------------------
// Host-key verification and enrollment (C1) live in `host_key`.
// ---------------------------------------------------------------------------

/// Authenticates with a key held in memory. Nothing else is offered: a key the
/// operator handed over is the only identity this connection may use.
fn authenticate_with_key_content(
    session: &Session,
    user: &str,
    private_key: &str,
    passphrase: Option<&str>,
) -> Result<(), DbError> {
    session
        .userauth_pubkey_memory(user, None, private_key, passphrase)
        .map_err(|error| {
            DbError::connection_failed(format!("SSH key authentication failed: {error}"))
        })?;
    if session.authenticated() {
        Ok(())
    } else {
        Err(DbError::connection_failed(
            "SSH key authentication failed: the key was not accepted by the server".to_string(),
        ))
    }
}

fn authenticate_with_key(
    session: &Session,
    user: &str,
    key_path: Option<&Path>,
    passphrase: Option<&str>,
) -> Result<(), DbError> {
    if key_path.is_none() {
        log::info!("[SSH] No key path specified, trying SSH agent authentication...");
        match session.userauth_agent(user) {
            Ok(()) if session.authenticated() => {
                log::info!("[SSH] Authenticated via SSH agent");
                return Ok(());
            }
            Ok(()) => {
                log::info!("[SSH] SSH agent returned OK but not authenticated");
            }
            Err(e) => {
                log::info!("[SSH] SSH agent not available or failed: {}", e);
            }
        }
    } else {
        log::info!("[SSH] Key path specified, skipping SSH agent");
    }

    let key_paths: Vec<std::path::PathBuf> = if let Some(path) = key_path {
        let expanded = expand_tilde(path);
        log::info!(
            "[SSH] Using specified key path: {} (expanded: {})",
            path.display(),
            expanded.display()
        );
        vec![expanded]
    } else {
        let home = dirs::home_dir().unwrap_or_default();
        log::info!(
            "[SSH] No key path specified, trying default paths in {}",
            home.display()
        );
        vec![
            home.join(".ssh/id_rsa"),
            home.join(".ssh/id_ed25519"),
            home.join(".ssh/id_ecdsa"),
        ]
    };

    let mut last_error: Option<String> = None;

    for path in &key_paths {
        if !path.exists() {
            log::info!("[SSH] Key file not found: {}", path.display());
            continue;
        }

        log::info!(
            "[SSH] Trying key: {} (passphrase: {})",
            path.display(),
            if passphrase.is_some() { "yes" } else { "no" }
        );

        let result = authenticate_with_key_file(session, user, path, passphrase);

        match result {
            Ok(()) if session.authenticated() => {
                log::info!("[SSH] Authenticated with key: {}", path.display());
                return Ok(());
            }
            Ok(()) => {
                log::info!(
                    "[SSH] Key {} returned OK but not authenticated",
                    path.display()
                );
                last_error = Some(format!("Key {} not accepted by server", path.display()));
            }
            Err(error) => {
                log::info!("[SSH] Key {} failed: {}", path.display(), error);
                last_error = Some(error);
            }
        }
    }

    let error_detail = last_error.unwrap_or_else(|| "No valid SSH keys found".to_string());
    Err(DbError::connection_failed(format!(
        "SSH key authentication failed: {}",
        error_detail
    )))
}

#[cfg(windows)]
fn authenticate_with_key_file(
    session: &Session,
    user: &str,
    path: &Path,
    passphrase: Option<&str>,
) -> Result<(), String> {
    let private_key = SecretString::from(std::fs::read_to_string(path).map_err(|error| {
        format!(
            "Failed to read SSH private key {}: {}",
            path.display(),
            error
        )
    })?);

    session
        .userauth_pubkey_memory(user, None, private_key.expose_secret(), passphrase)
        .map_err(|error| error.to_string())
}

#[cfg(not(windows))]
fn authenticate_with_key_file(
    session: &Session,
    user: &str,
    path: &Path,
    passphrase: Option<&str>,
) -> Result<(), String> {
    session
        .userauth_pubkey_file(user, None, path, passphrase)
        .map_err(|error| error.to_string())
}

// ---------------------------------------------------------------------------
// SSH tunnel loop
// ---------------------------------------------------------------------------

/// Single-threaded tunnel loop that multiplexes all SSH connections.
fn run_ssh_tunnel_loop(
    listener: TcpListener,
    session: Session,
    remote_host: String,
    remote_port: u16,
    shutdown: Arc<AtomicBool>,
) {
    session.set_blocking(false);

    let mut connections: Vec<ForwardingConnection<ssh2::Channel>> = Vec::new();

    while !shutdown.load(Ordering::SeqCst) {
        let mut activity = false;

        match listener.accept() {
            Ok((client_stream, addr)) => {
                log::debug!("[SSH] New tunnel connection from {}", addr);

                // Temporarily set blocking to open the channel
                session.set_blocking(true);
                match session.channel_direct_tcpip(&remote_host, remote_port, None) {
                    Ok(channel) => {
                        session.set_blocking(false);
                        match ForwardingConnection::new(client_stream, channel) {
                            Ok(conn) => {
                                connections.push(conn);
                                activity = true;
                            }
                            Err(e) => {
                                log::error!("[SSH] Failed to setup tunnel connection: {}", e);
                            }
                        }
                    }
                    Err(e) => {
                        session.set_blocking(false);
                        log::error!("[SSH] Failed to open SSH channel: {}", e);
                    }
                }
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => {
                log::error!("[SSH] Tunnel listener error: {}", e);
                break;
            }
        }

        for conn in &mut connections {
            if conn.poll(
                |channel, data| channel.write_all(data),
                |client, data| client.write_all(data),
            ) {
                activity = true;
            }
        }

        let before = connections.len();
        connections.retain(|c| !c.closed);
        if connections.len() < before {
            log::debug!(
                "[SSH] Removed {} closed connections, {} active",
                before - connections.len(),
                connections.len()
            );
        }

        adaptive_sleep(activity, !connections.is_empty());
    }

    log::info!("[SSH] Tunnel loop shutting down");
}

// ---------------------------------------------------------------------------
// Tests — resolve_for_dial (T3)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod resolve_for_dial_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use std::fs;
    use tempfile::TempDir;

    /// Fixture rooted at a `TempDir`: `dir/.ssh/config` is the SSH config and
    /// `dir` doubles as the home directory handed to the resolver. Nothing
    /// outside the temp directory is ever touched (S7).
    struct Fixture {
        dir: TempDir,
    }

    impl Fixture {
        fn new() -> Self {
            Self {
                dir: TempDir::new().unwrap(),
            }
        }

        fn home(&self) -> PathBuf {
            self.dir.path().to_path_buf()
        }

        fn write_ssh_config(&self, content: &str) {
            let path = self.dir.path().join(".ssh").join("config");
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        }
    }

    fn aliased_tunnel(alias: &str, key_path: Option<PathBuf>) -> SshTunnelConfig {
        SshTunnelConfig {
            host: String::new(),
            port: 22,
            user: String::new(),
            auth_method: SshAuthMethod::PrivateKey { key_path },
            ssh_config_host: Some(alias.to_string()),
        }
    }

    fn key_path_of(auth: &SshAuthMethod) -> Option<&Path> {
        match auth {
            SshAuthMethod::PrivateKey { key_path } => key_path.as_deref(),
            SshAuthMethod::Password => None,
        }
    }

    #[test]
    fn no_alias_returns_the_input_unchanged_without_reading_ssh_config() {
        // The home directory has no `.ssh` directory at all: the no-alias path
        // must not touch it (and must not fail because it is absent).
        let home = TempDir::new().unwrap();
        let config = SshTunnelConfig {
            host: "db.internal.example.com".to_string(),
            port: 5433,
            user: "manual".to_string(),
            auth_method: SshAuthMethod::PrivateKey {
                key_path: Some(PathBuf::from("/keys/id_ed25519")),
            },
            ssh_config_host: None,
        };

        let resolved = resolve_for_dial_in(&config, "alice", home.path()).unwrap();

        assert_eq!(resolved.host, "db.internal.example.com");
        assert_eq!(resolved.port, 5433);
        assert_eq!(resolved.user, "manual");
        assert_eq!(
            resolved.auth_method,
            SshAuthMethod::PrivateKey {
                key_path: Some(PathBuf::from("/keys/id_ed25519"))
            }
        );
        assert_eq!(resolved.ssh_config_host, None);
    }

    #[test]
    fn alias_resolves_host_port_and_user_and_clears_the_alias() {
        let fixture = Fixture::new();
        fixture
            .write_ssh_config("Host web\n  HostName web.example.com\n  User deploy\n  Port 2222\n");
        let config = aliased_tunnel("web", None);

        let resolved = resolve_for_dial_in(&config, "alice", &fixture.home()).unwrap();

        assert_eq!(resolved.host, "web.example.com");
        assert_eq!(resolved.port, 2222);
        assert_eq!(resolved.user, "deploy");
        assert_eq!(resolved.ssh_config_host, None);
    }

    #[test]
    fn config_without_user_falls_back_to_the_injected_local_user() {
        let fixture = Fixture::new();
        fixture.write_ssh_config("Host web\n  HostName web.example.com\n");
        let config = aliased_tunnel("web", None);

        let resolved = resolve_for_dial_in(&config, "alice", &fixture.home()).unwrap();

        assert_eq!(resolved.user, "alice");
    }

    #[test]
    fn unknown_alias_error_names_the_alias_not_the_stored_host() {
        let fixture = Fixture::new();
        fixture.write_ssh_config("Host web\n  HostName web.example.com\n");
        let config = aliased_tunnel("ghost", None);

        let error = resolve_for_dial_in(&config, "alice", &fixture.home()).unwrap_err();
        let message = error.to_string();

        // The stored host is empty, so a dial attempt could not have produced
        // this message: it must come from resolution, naming the alias.
        assert!(message.contains("ghost"), "got: {message}");
        assert!(message.contains("was not found"), "got: {message}");
        assert!(
            message.contains(fixture.home().join(".ssh/config").to_str().unwrap()),
            "got: {message}"
        );
        assert!(!message.contains("Failed to connect"), "got: {message}");
    }

    #[test]
    fn proxy_jump_resolves_hops_and_cycle_fails_closed_before_dialing() {
        let fixture = Fixture::new();
        fixture.write_ssh_config(
            concat!(
                "Host bastion\n  HostName 127.0.0.1\n  Port 2222\n  User jumpuser\n  IdentityFile ~/.ssh/id_bastion\n",
                "Host via\n  HostName target.internal\n  User targetuser\n  ProxyJump bastion\n",
                "Host loop-a\n  ProxyJump loop-b\n",
                "Host loop-b\n  ProxyJump loop-a\n",
            ),
        );
        let config = aliased_tunnel("via", None);

        let plan = resolve_dial_plan_in(&config, "alice", &fixture.home()).unwrap();
        assert_eq!(plan.jump_hops.len(), 1);
        assert_eq!(plan.jump_hops[0].host, "127.0.0.1");
        assert_eq!(plan.jump_hops[0].port, 2222);
        assert_eq!(plan.jump_hops[0].user, "jumpuser");
        assert_eq!(
            plan.jump_hops[0].auth_method,
            SshAuthMethod::PrivateKey {
                key_path: Some(fixture.home().join(".ssh/id_bastion")),
            }
        );
        assert_eq!(plan.target.host, "target.internal");
        assert_eq!(plan.target.port, 22);
        assert_eq!(plan.target.user, "targetuser");

        let loop_config = aliased_tunnel("loop-a", None);
        let message = resolve_dial_plan_in(&loop_config, "alice", &fixture.home())
            .unwrap_err()
            .to_string();
        assert!(message.contains("cycle"), "got: {message}");
        assert!(!message.contains("Failed to connect"), "got: {message}");
    }

    #[test]
    fn proxy_command_error_names_the_directive_and_never_dials() {
        let fixture = Fixture::new();
        fixture.write_ssh_config(
            "Host viacmd\n  HostName bastion.example.com\n  ProxyCommand nc -w 1 %h %p\n",
        );
        let config = aliased_tunnel("viacmd", None);

        let message = resolve_for_dial_in(&config, "alice", &fixture.home())
            .unwrap_err()
            .to_string();

        assert!(message.contains("ProxyCommand"), "got: {message}");
        assert!(message.contains("does not support"), "got: {message}");
        assert!(!message.contains("Failed to connect"), "got: {message}");
    }

    #[test]
    fn password_auth_survives_a_config_identity_file() {
        let fixture = Fixture::new();
        fixture.write_ssh_config(
            "Host web\n  HostName web.example.com\n  IdentityFile ~/id_ed25519\n",
        );
        let config = SshTunnelConfig {
            auth_method: SshAuthMethod::Password,
            ..aliased_tunnel("web", None)
        };

        let resolved = resolve_for_dial_in(&config, "alice", &fixture.home()).unwrap();

        assert_eq!(resolved.auth_method, SshAuthMethod::Password);
    }

    #[test]
    fn non_empty_profile_key_path_wins_over_the_config_identity_file() {
        let fixture = Fixture::new();
        fixture.write_ssh_config(
            "Host web\n  HostName web.example.com\n  IdentityFile ~/config_key\n",
        );
        let config = aliased_tunnel("web", Some(PathBuf::from("/profile_key")));

        let resolved = resolve_for_dial_in(&config, "alice", &fixture.home()).unwrap();

        assert_eq!(
            key_path_of(&resolved.auth_method),
            Some(Path::new("/profile_key"))
        );
    }

    #[test]
    fn empty_profile_key_path_takes_the_config_identity_file() {
        let fixture = Fixture::new();
        fixture.write_ssh_config(
            "Host web\n  HostName web.example.com\n  IdentityFile ~/config_key\n",
        );
        let config = aliased_tunnel("web", Some(PathBuf::new()));

        let resolved = resolve_for_dial_in(&config, "alice", &fixture.home()).unwrap();

        assert_eq!(
            key_path_of(&resolved.auth_method),
            Some(&*fixture.home().join("config_key"))
        );
    }

    #[test]
    fn no_identity_file_anywhere_leaves_key_path_none_for_the_agent() {
        let fixture = Fixture::new();
        fixture.write_ssh_config("Host web\n  HostName web.example.com\n");
        let config = aliased_tunnel("web", None);

        let resolved = resolve_for_dial_in(&config, "alice", &fixture.home()).unwrap();

        assert_eq!(key_path_of(&resolved.auth_method), None);
    }

    #[test]
    fn identity_file_tokens_expand_into_the_resolved_auth_method() {
        let fixture = Fixture::new();
        fixture.write_ssh_config(
            "Host web\n  HostName web.example.com\n  User alice\n  IdentityFile ~/keys/%h_%r_%d\n",
        );
        let config = aliased_tunnel("web", None);

        let resolved = resolve_for_dial_in(&config, "alice", &fixture.home()).unwrap();

        let home = fixture.home();
        assert_eq!(
            key_path_of(&resolved.auth_method),
            Some(&*home.join(format!("keys/web.example.com_alice_{}", home.display())) as &Path)
        );
    }

    #[test]
    fn empty_alias_does_not_resolve_through_a_catch_all_block() {
        let fixture = Fixture::new();
        fixture.write_ssh_config("Host *\n  HostName catchall.example.com\n");

        // An empty or whitespace-only alias must fail closed, never falling
        // back to the stored host/port/user (A7), and never matching `Host *`.
        for alias in ["", "   "] {
            let config = aliased_tunnel(alias, None);
            let error = resolve_for_dial_in(&config, "alice", &fixture.home())
                .expect_err("empty alias must not resolve");
            let message = error.to_string();
            assert!(!message.contains("catchall.example.com"), "got: {message}");
            assert!(!message.contains("Failed to connect"), "got: {message}");
        }
    }

    #[test]
    fn unreadable_config_error_names_the_path_and_the_underlying_message() {
        let fixture = Fixture::new();
        // `.ssh/config` is a directory, so reading it fails with a non-NotFound
        // error instead of yielding the empty-config default.
        fs::create_dir_all(fixture.home().join(".ssh").join("config")).unwrap();
        let config = aliased_tunnel("web", None);

        let message = resolve_for_dial_in(&config, "alice", &fixture.home())
            .unwrap_err()
            .to_string();

        assert!(
            message.contains(fixture.home().join(".ssh/config").to_str().unwrap()),
            "got: {message}"
        );
    }

    /// S5's fail-closed requirement, proven at the seam `establish_session`
    /// itself calls first. A direct `establish_session` call would have to read
    /// `dirs::home_dir()` (its alias path does), which S7 forbids in tests, so
    /// the env-dependent outer function is exercised through its injected
    /// core here: `establish_session` starts with `resolve_for_dial(config)?`,
    /// so this error is returned before any `TcpStream::connect`.
    #[test]
    fn unresolved_alias_fails_closed_before_any_tcp_connect_at_the_session_seam() {
        let fixture = Fixture::new();
        fixture.write_ssh_config("Host web\n  HostName web.example.com\n");
        let config = aliased_tunnel("ghost", None);

        let error = resolve_for_dial_in(&config, "alice", &fixture.home()).unwrap_err();

        assert!(error.to_string().contains("ghost"));
    }

    /// Round-1 regression lock: a hand-edited or imported whitespace-only
    /// alias must fail closed and the error must never leak a stored value or
    /// a `Host *` catch-all value (A7).
    #[test]
    fn empty_alias_never_falls_back_to_stored_values() {
        let fixture = Fixture::new();
        fixture.write_ssh_config("Host *\n  HostName catchall.example.com\n");
        let config = SshTunnelConfig {
            host: "stored.example.com".to_string(),
            port: 5433,
            user: "storeduser".to_string(),
            ..aliased_tunnel("   ", None)
        };

        let message = resolve_for_dial_in(&config, "alice", &fixture.home())
            .expect_err("an empty alias must fail closed")
            .to_string();

        for forbidden in [
            "stored.example.com",
            "storeduser",
            "5433",
            "catchall.example.com",
        ] {
            assert!(!message.contains(forbidden), "got: {message}");
        }
    }

    #[test]
    fn a_changed_fetched_bastion_key_reports_the_bastion_identity() {
        let target = SshTunnelConfig {
            host: "target.internal".to_string(),
            port: 22,
            user: "alice".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        };
        let bastion = SshTunnelConfig {
            host: "bastion.internal".to_string(),
            port: 2222,
            ..target.clone()
        };

        let error = trust_presented_host_key_with_secret_using(
            &target,
            "SHA256:shown",
            None,
            |_config, _secret| Ok(("SHA256:changed".to_string(), bastion.clone())),
            |_config, _expected, _secret| panic!("a changed fetched key must not be enrolled"),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("bastion.internal:2222"), "got: {error}");
        assert!(!error.contains("target.internal:22"), "got: {error}");
    }

    #[test]
    fn secret_aware_trust_seam_forwards_secret_to_fetch_and_enroll() {
        let saw_fetch = std::cell::Cell::new(false);
        let saw_enroll = std::cell::Cell::new(false);
        let config = SshTunnelConfig {
            host: "target.internal".to_string(),
            port: 22,
            user: "alice".to_string(),
            auth_method: SshAuthMethod::PrivateKey { key_path: None },
            ssh_config_host: None,
        };

        let secret = Some("bastion-passphrase");
        let result = trust_presented_host_key_with_secret_using(
            &config,
            "SHA256:abc",
            secret,
            |_cfg, received_secret| {
                saw_fetch.set(received_secret == secret);
                Ok((
                    "SHA256:abc".to_string(),
                    SshTunnelConfig {
                        host: "target.internal".to_string(),
                        port: 22,
                        .._cfg.clone()
                    },
                ))
            },
            |_cfg, expected, received_secret| {
                saw_enroll.set(received_secret == secret);
                assert_eq!(expected, Some("SHA256:abc"));
                Ok(EnrolledHostKey {
                    host: "target.internal".to_string(),
                    port: 22,
                    fingerprint: "SHA256:abc".to_string(),
                })
            },
        );
        assert!(result.is_ok());
        assert!(saw_fetch.get() && saw_enroll.get());
    }

    #[cfg(unix)]
    mod proxy_jump_sshd {
        use super::*;
        use crate::dial::tests::sshd;
        use std::process::Command;
        use tempfile::TempDir;

        fn fixture_ssh_config(home: &std::path::Path, contents: &str) {
            let ssh_dir = home.join(".ssh");
            std::fs::create_dir_all(&ssh_dir).unwrap();
            std::fs::write(ssh_dir.join("config"), contents).unwrap();
        }

        #[test]
        #[ignore = "needs sshd and ssh-keygen on the machine"]
        #[allow(clippy::too_many_lines)]
        fn two_hop_proxy_jump_verifies_and_enrolls_bastion_then_target_with_passphrase() {
            let bastion = sshd::Sshd::start();
            let bastion2 = sshd::Sshd::start();
            let target = sshd::Sshd::start();

            // Replace bastion's authorized key with a passphrase-protected key
            // so we also verify passphrase forwarding through the trust flow.
            let passphrase = "jump-key-passphrase";
            let bastion_key_path = bastion.directory.path().join("bastion_user_key");
            let status = Command::new(sshd::locate("ssh-keygen"))
                .args([
                    "-q",
                    "-t",
                    "ed25519",
                    "-N",
                    passphrase,
                    "-C",
                    "bastion-test",
                    "-f",
                ])
                .arg(&bastion_key_path)
                .status()
                .expect("run ssh-keygen");
            assert!(status.success());
            let pubkey = std::fs::read_to_string(bastion_key_path.with_extension("pub")).unwrap();
            std::fs::write(bastion.directory.path().join("authorized_keys"), pubkey).unwrap();

            let home = TempDir::new().unwrap();
            let bastion2_key_path = bastion2.directory.path().join("user_key");
            let target_key_path = target.directory.path().join("user_key");
            let user = std::env::var("USER").unwrap_or_else(|_| "alice".to_string());
            fixture_ssh_config(
                home.path(),
                &format!(
                    "Host bastion\n  HostName 127.0.0.1\n  Port {bp}\n  User {user}\n  IdentityFile {bk}\n\n\
                 Host bastion2\n  HostName 127.0.0.1\n  Port {b2p}\n  User {user}\n  IdentityFile {b2k}\n\n\
                 Host target\n  HostName 127.0.0.1\n  Port {tp}\n  User {user}\n  IdentityFile {tk}\n  ProxyJump bastion,bastion2\n",
                    bp = bastion.port,
                    bk = bastion_key_path.display(),
                    b2p = bastion2.port,
                    b2k = bastion2_key_path.display(),
                    tp = target.port,
                    tk = target_key_path.display(),
                ),
            );

            let config = aliased_tunnel("target", None);
            let plan = resolve_dial_plan_in(&config, &user, home.path()).unwrap();
            let known_hosts = home.path().join("known_hosts");

            // 1. Unknown bastion key refuses before reaching target.
            let err = establish_session_with_plan(
                &plan,
                SshCredentials {
                    secret: Some(passphrase),
                    private_key: None,
                },
                |s, h, p| {
                    let (k, _) = s.host_key().unwrap();
                    host_key::verify_host_key_at_typed(&known_hosts, h, p, k, None)
                },
                |s, h, p| {
                    let (k, _) = s.host_key().unwrap();
                    host_key::verify_host_key_at_typed(&known_hosts, h, p, k, None)
                },
            )
            .err()
            .expect("unknown bastion key must be rejected");
            assert!(matches!(
                err,
                EstablishError::HostKey(SshHostKeyError::Unknown { port, .. }) if port == bastion.port
            ));

            // 2. Changed bastion key refuses before reaching target.
            host_key::enroll_host_key_at(
                &known_hosts,
                "127.0.0.1",
                bastion.port,
                b"wrong-key",
                None,
            )
            .unwrap();
            let err = establish_session_with_plan(
                &plan,
                SshCredentials {
                    secret: Some(passphrase),
                    private_key: None,
                },
                |s, h, p| {
                    let (k, _) = s.host_key().unwrap();
                    host_key::verify_host_key_at_typed(&known_hosts, h, p, k, None)
                },
                |_, _, _| panic!("target must not be dialed when bastion key mismatches"),
            )
            .err()
            .expect("changed bastion key must be rejected");
            assert!(matches!(
                err,
                EstablishError::HostKey(SshHostKeyError::Changed { port, .. }) if port == bastion.port
            ));

            // Reset known_hosts and perform show-then-pin enrollment:
            // first bastion, then target (passing passphrase through bastion).
            std::fs::remove_file(&known_hosts).unwrap();

            let (bastion_sess, bastion_resolved) =
                dial_first_untrusted_hop_in(&plan, Some(passphrase), &known_hosts).unwrap();
            assert_eq!(bastion_resolved.port, bastion.port);
            let (b_key, _) = bastion_sess.host_key().unwrap();
            host_key::enroll_host_key_at(
                &known_hosts,
                &bastion_resolved.host,
                bastion_resolved.port,
                b_key,
                Some(&bastion.fingerprint),
            )
            .unwrap();

            // Second bastion enrollment must traverse the passphrase-protected first bastion.
            let (bastion2_sess, bastion2_resolved) =
                dial_first_untrusted_hop_in(&plan, Some(passphrase), &known_hosts).unwrap();
            assert_eq!(bastion2_resolved.port, bastion2.port);
            let (b2_key, _) = bastion2_sess.host_key().unwrap();
            host_key::enroll_host_key_at(
                &known_hosts,
                &bastion2_resolved.host,
                bastion2_resolved.port,
                b2_key,
                Some(&bastion2.fingerprint),
            )
            .unwrap();

            // Target enrollment must traverse both bastions.
            let (target_sess, target_resolved) =
                dial_first_untrusted_hop_in(&plan, Some(passphrase), &known_hosts).unwrap();
            assert_eq!(target_resolved.port, target.port);
            let (t_key, _) = target_sess.host_key().unwrap();
            host_key::enroll_host_key_at(
                &known_hosts,
                &target_resolved.host,
                target_resolved.port,
                t_key,
                Some(&target.fingerprint),
            )
            .unwrap();

            // 3. Full two-hop session establishment after enrolling both bastions and target.
            let session = establish_session_with_plan(
                &plan,
                SshCredentials {
                    secret: Some(passphrase),
                    private_key: None,
                },
                |s, h, p| {
                    let (k, _) = s.host_key().unwrap();
                    host_key::verify_host_key_at_typed(&known_hosts, h, p, k, None)
                },
                |s, h, p| {
                    let (k, _) = s.host_key().unwrap();
                    host_key::verify_host_key_at_typed(&known_hosts, h, p, k, None)
                },
            )
            .unwrap_or_else(|error| {
                let message = match error {
                    EstablishError::Other(error) => error.to_string(),
                    EstablishError::HostKey(error) => error.to_string(),
                };
                panic!("two-hop session establishment failed: {message}");
            });

            assert!(session.authenticated());
            drop(session);
        }
    }
}

// ---------------------------------------------------------------------------
// Tests — SessionPassphraseVault pure logic
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests;
