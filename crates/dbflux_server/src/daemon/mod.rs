//! `dbflux-server daemon`: the long-lived process that owns `dbflux.db` (C2', C3, C10).
//!
//! The daemon is the only process that opens its `dbflux.db`, and it serves agents
//! the MCP tools over the agent socket. What it serves is the existing MCP server
//! with the existing governance stack: the policy engine, the approval queue and
//! the audit trail all run here, against this database (C3). The one thing the
//! daemon adds is identity: the client id of a connection is the one its
//! kernel-attested uid maps to, never one the client states (C2').
//!
//! Startup is fail-closed and ordered: the configuration is validated (a refused
//! configuration must leave no socket and no database behind), then the socket is
//! adopted from systemd or bound for development, and only then is storage opened.
//!
//! Shutdown is the mirror image (C3, C11): SIGTERM or SIGINT stops the accept
//! loop, every connection the daemon is serving ends, the refusals the audit
//! allowance was only counting are written, every client's sessions are
//! disconnected and its hooks cancelled and awaited within a bound, a development
//! run removes the socket it bound (and only that file), and the process exits 0.
//! A unit that stops the daemon therefore leaves an accurate audit trail behind
//! and no socket file the next start has to work around. A second signal during
//! the shutdown stops the daemon immediately with its own exit code, so an
//! operator is never trapped behind a bound.

pub(crate) mod carried;
mod config;
pub(crate) mod egress;
mod startup_error;
pub(crate) mod transport;

use std::fmt;
use std::io;
use std::path::PathBuf;
use std::time::Duration;

use tokio::signal::unix::{Signal, SignalKind, signal};

use dbflux_ipc::daemon_socket::{
    DaemonListener, DaemonSocketError, DaemonSocketOptions, OPERATOR_SOCKET_NAME, PeerPolicy,
    SocketDirectoryPolicy, adopt_daemon_listener, bind_daemon_listener, current_uid,
    take_inherited_channel_listeners, verify_socket_directory,
};
use dbflux_mcp_server::daemon::{DaemonLimits, DaemonServer};
use dbflux_mcp_server::state::ServerState;

pub(crate) use config::configured_telemetry;
pub use config::{AutoUnlock, DaemonMode, DaemonSettings, DaemonStartupError};

use crate::args::DaemonArgs;

/// The name the agent socket has on disk and in socket activation.
const AGENT_SOCKET_NAME: &str = "agent";

/// How long the daemon waits for the sessions and hooks of every client it served
/// once it has stopped accepting.
///
/// Long enough that a hook that is finishing gets to finish, short enough that a
/// wedged client cannot keep a service unit from stopping.
const CLIENT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the teardown waits for the agent socket's queued audit rows.
const AUDIT_DRAIN_TIMEOUT: Duration = Duration::from_secs(15);

/// The exit code of a daemon a second signal stopped before its teardown finished.
///
/// Non-zero on purpose: the shutdown did not complete, so a unit or a script must
/// not read it as a clean stop.
const EXIT_FORCED_STOP: i32 = 3;

/// Runs the daemon until it is told to stop, and returns the process exit code.
pub fn run_and_report(args: DaemonArgs) -> i32 {
    match run(args) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("dbflux-server: {error}");
            2
        }
    }
}

/// Runs the daemon. Returns only when the accept loop fails or the runtime cannot
/// be built.
/// Puts every outbound call of this process on the strict route: the private
/// authority of `egress_ca_file` is trusted by the drivers that verify TLS
/// themselves, and the AWS layer is told it runs in a daemon, so its auth
/// providers, value sources and RDS IAM signer take the verified-TLS client and
/// what cannot work here (interactive SSO login) is refused.
fn apply_process_egress(
    settings: &DaemonSettings,
    config_path: &std::path::Path,
) -> Result<(), DaemonStartupError> {
    if let Some(pem) = settings.egress_authority_pem() {
        dbflux_egress_http::install_process_authorities(pem).map_err(|error| {
            DaemonStartupError::ConfigInvalid {
                path: config_path.to_path_buf(),
                message: format!("egress_ca_file: {error}"),
            }
        })?;
    }
    if settings.egress_mode() == dbflux_core::DaemonEgressMode::Relaxed {
        dbflux_egress_http::refuse_metadata_endpoints();
    }
    #[cfg(any(
        feature = "aws",
        feature = "dynamodb",
        feature = "cloudwatch",
        feature = "s3",
        feature = "aws_secrets"
    ))]
    {
        dbflux_aws::egress::enter_daemon_mode();
        if settings.egress_mode() == dbflux_core::DaemonEgressMode::Relaxed {
            dbflux_aws::egress::allow_relaxed_endpoints();
        }
    }
    Ok(())
}

pub fn run(args: DaemonArgs) -> Result<(), DaemonError> {
    let mode = match &args.dev_bind {
        Some(directory) => DaemonMode::Development {
            socket_directory: directory.clone(),
        },
        None => DaemonMode::SocketActivated,
    };

    let settings = DaemonSettings::load(&args.config, &mode)?;

    apply_process_egress(&settings, &args.config)?;

    // The inherited descriptors are taken, marked close-on-exec, the unserved ones
    // closed and the activation variables cleared *now*, while this is the only
    // thread in the process: clearing the environment is unsafe once another thread
    // could read it.
    //
    // The `unsafe fn`'s precondition is upheld here: the runtime that could start
    // threads is built only after this call returns.
    #[expect(
        unsafe_code,
        reason = "`take_inherited_channel_listeners` converts the descriptors systemd passed \
                  in and clears the activation variables, which is safe only before any \
                  thread exists; this startup boundary is the one place the daemon \
                  guarantees that"
    )]
    let inherited = match &mode {
        DaemonMode::SocketActivated => {
            // SAFETY: this is the single-threaded startup boundary the `unsafe fn`
            // requires — the runtime that could start threads is built only after
            // this call returns.
            Some(unsafe { take_inherited_channel_listeners() }.map_err(DaemonError::Socket)?)
        }
        DaemonMode::Development { .. } => None,
    };

    let runtime =
        tokio::runtime::Runtime::new().map_err(|source| DaemonError::Runtime { source })?;
    let outcome = runtime.block_on(serve(settings, mode, inherited));
    // The teardown inside `serve` is bounded: a driver call that outlived it
    // was cancelled where the driver supports it and reported otherwise.
    // Dropping the runtime would wait for those detached calls to finish,
    // so the process detaches them instead of holding a service unit's stop
    // hostage to a wedged statement.
    runtime.shutdown_background();
    outcome
}

/// Serves the agent and operator sockets until a listener fails or a signal
/// stops the daemon.
///
/// `inherited` is the descriptor socket activation passed in, already prepared; it
/// is `None` for a development run, which binds its own socket.
async fn serve(
    settings: DaemonSettings,
    mode: DaemonMode,
    inherited: Option<dbflux_ipc::daemon_socket::InheritedChannelListeners>,
) -> Result<(), DaemonError> {
    // C11: the daemon holds the store's derived key and every value it
    // resolves, so its memory must not be dumpable before any of that exists.
    crate::hardening::make_process_non_dumpable()
        .map_err(|source| DaemonError::Hardening { source })?;
    // Not fatal, but the operator learns now, not at the first unlock, that the
    // key it will derive can reach swap (the probe's own failure logs the
    // warning that names the remedy).
    if crate::hardening::probe_memory_locking() {
        log::info!("key material is held in locked memory");
    }

    // Installed before anything is bound or opened: a daemon that could not be
    // stopped gracefully must not start, and a failure here must leave nothing
    // behind.
    let mut signals =
        ShutdownSignals::install().map_err(|source| DaemonError::Signal { source })?;

    let mut running = start_serving(&settings, &mode, inherited).await?;

    // The one readiness line: it is written only after every startup
    // validation has passed, so a caller that started this daemon can tell a
    // serving one from a process that is about to refuse and exit. From here
    // the run's teardown owns the sockets' removal.
    announce_ready();
    #[cfg(feature = "telemetry")]
    crate::telemetry::spawn(
        crate::telemetry::announce(settings.telemetry()),
        running.database.clone(),
    );
    #[cfg(not(feature = "telemetry"))]
    crate::telemetry::announce(settings.telemetry());
    running.agent_socket.stand_down();
    running.operator_socket.stand_down();

    let accept_error = running.accept_until_stopped(&settings, &mut signals).await;
    running.shut_down(&mode, &mut signals).await;

    match accept_error {
        Some(error) => Err(DaemonError::Socket(error)),
        None => Ok(()),
    }
}

/// Everything a serving daemon holds: both sockets, both servers and the
/// peer policies they admit by.
struct Running {
    agent_socket: StartupSocket,
    operator_socket: StartupSocket,
    server: DaemonServer,
    operator_server: crate::operator::OperatorServer,
    agent_policy: PeerPolicy,
    operator_policy: PeerPolicy,
    database: Option<PathBuf>,
    #[cfg(feature = "aws")]
    ssm_tunnels: std::sync::Arc<transport::ssm::SsmTunnels>,
}

/// Verifies the socket directory, binds or adopts both sockets, then opens
/// storage and the store and builds the servers.
///
/// The sockets are bound (or adopted) before storage is opened, so a refused
/// configuration or a foreign socket creates nothing to clean up. The startup
/// sockets own the reversal of that order: a later refusal — a store
/// credential that does not unlock, a provider conflict — removes what a
/// development run bound, while an adopted socket stays the unit's.
async fn start_serving(
    settings: &DaemonSettings,
    mode: &DaemonMode,
    inherited: Option<dbflux_ipc::daemon_socket::InheritedChannelListeners>,
) -> Result<Running, DaemonError> {
    let daemon_uid = current_uid();
    let directory_policy = match mode {
        // C10': the unit owns the socket directory, so only root may own it.
        DaemonMode::SocketActivated => SocketDirectoryPolicy::root_owned(),
        // A development machine has one user, which owns the directory it binds.
        DaemonMode::Development { .. } => SocketDirectoryPolicy::new([daemon_uid]),
    };
    let directory = verify_socket_directory(settings.socket_directory(), &directory_policy)?;

    // The two channels are taken apart once, so each listener match moves its
    // own half.
    let (agent_inherited, operator_inherited) = match inherited {
        Some(sockets) => (Some(sockets.agent), Some(sockets.operator)),
        None => (None, None),
    };
    let agent_socket = StartupSocket::wrap(
        mode,
        bind_agent_listener(settings, mode, &directory, agent_inherited, daemon_uid).await?,
    );
    let operator_socket = StartupSocket::wrap(
        mode,
        bind_operator_listener(settings, mode, &directory, operator_inherited, daemon_uid).await?,
    );

    log::info!(
        "dbflux-server daemon listening for {} agent uid(s)",
        settings.identities().len()
    );

    let mut state = open_state(settings)?;
    let database = state.profile_store_path.clone();
    // C1': in strict mode every profile the daemon loaded reaches its database
    // over verified TLS, or is not served.
    let egress_mode = settings.egress_mode();
    egress::admit_loaded_profiles(&state, egress_mode).await;
    let store = unlock_store_at_startup(settings)?;

    // C5: daemon mode resolves values only through the encrypted store and
    // the unit's credentials directory, so a profile that reaches for env,
    // dotenv or an arbitrary file is refused, with the profile and the source
    // named.
    let profiles = state.profile_manager.read().await.profiles.clone();
    let credentials_directory = std::env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
    crate::store::enforce_daemon_value_sources(&profiles, credentials_directory.as_deref())
        .map_err(|source| {
            DaemonError::Startup(DaemonStartupError::ForbiddenValueSource { source })
        })?;

    // The store is the provider the MCP layer resolves through; the layer
    // never learns the file format.
    crate::store::register_store_provider(&mut state, store.clone()).map_err(|conflict| {
        DaemonError::Startup(DaemonStartupError::StoreProviderConflict {
            message: conflict.message,
        })
    })?;

    // C6: in strict mode a proxy or an SSH tunnel is never a listener here. Every
    // connect path, the agents' and the operator's, asks this transport how a
    // profile reaches its database and hands the driver a stream.
    let proxy_ca = read_proxy_ca(settings)?;
    let directories = carried::local_path::DaemonDirectories::of_daemon(
        settings.store_path(),
        settings.carried_directory(),
        credentials_directory.as_deref(),
    );
    let transports = transport::DaemonTransports::new(
        &state,
        store.clone(),
        settings.carried_directory().to_path_buf(),
    )
    .with_proxy_ca_pem(proxy_ca)
    .with_daemon_directories(directories.clone());
    #[cfg(feature = "aws")]
    let ssm_tunnels = transports.ssm_tunnels();
    // Files an earlier run materialized for its connections are gone with
    // those connections; whatever is left is stale and holds key material. A
    // directory the daemon cannot trust does not stop it: a connection that
    // needs carried files is refused with the reason instead, and nothing is
    // written elsewhere.
    match transports.carried_root().sweep_stale() {
        Ok(0) => {}
        Ok(removed) => {
            log::warn!("removed {removed} stale carried-file entries left by an earlier run");
        }
        Err(reason) => {
            log::warn!("connections that need carried TLS files will be refused: {reason}")
        }
    }
    let transports: std::sync::Arc<dyn dbflux_core::EgressTransport> = match egress_mode {
        dbflux_core::DaemonEgressMode::Strict => std::sync::Arc::new(transports),
        dbflux_core::DaemonEgressMode::Relaxed => {
            std::sync::Arc::new(transport::RelaxedTransports::new(transports))
        }
    };
    state.egress = dbflux_core::EgressMode::Daemon(Some(transports));

    let agent_policy = PeerPolicy::from_identity_map(settings.identities());
    let limits: DaemonLimits = settings.limits().clone();
    let server = DaemonServer::new(state.clone(), limits.clone());
    let operator_server = crate::operator::OperatorServer::new(state, store, limits)
        .with_daemon_directories(directories)
        .with_egress_mode(egress_mode)
        .with_agent_sessions(std::sync::Arc::new(server.clone()));
    Ok(Running {
        agent_socket,
        operator_socket,
        server,
        operator_server,
        agent_policy,
        operator_policy: settings.operator_policy(),
        database,
        #[cfg(feature = "aws")]
        ssm_tunnels,
    })
}

impl Running {
    /// Accepts on both sockets until one fails or a signal arrives. The
    /// listener error, when that is what ended it, is returned.
    async fn accept_until_stopped(
        &self,
        settings: &DaemonSettings,
        signals: &mut ShutdownSignals,
    ) -> Option<DaemonSocketError> {
        tokio::select! {
            result = self.server.accept_peers(
                self.agent_socket.listener(),
                &self.agent_policy,
                settings.identities(),
            ) => {
                match result {
                    Ok(()) => None,
                    Err(error) => {
                        log::error!("the agent socket stopped accepting: {error}");
                        Some(error)
                    }
                }
            }
            result = self.operator_server.accept_peers(
                self.operator_socket.listener(),
                &self.operator_policy,
            ) => {
                match result {
                    Ok(()) => None,
                    Err(error) => {
                        log::error!("the operator socket stopped accepting: {error}");
                        Some(error)
                    }
                }
            }
            signal = signals.wait() => {
                log::info!("{signal} received: stopping the daemon");
                None
            }
        }
    }

    /// The bounded teardown. An operator who wants the daemon gone now sends
    /// a second signal; biasing the select toward it means a second signal
    /// that is already pending is always honoured instead of losing a coin
    /// toss against the teardown.
    async fn shut_down(&self, mode: &DaemonMode, signals: &mut ShutdownSignals) {
        let teardown = teardown(
            &self.server,
            &self.operator_server,
            self.agent_socket.listener(),
            self.operator_socket.listener(),
            mode,
        );
        tokio::select! {
            biased;
            signal = signals.wait() => {
                eprintln!(
                    "dbflux-server: {signal} during the shutdown; stopping now without finishing it"
                );
                self.end_tunnels();
                std::process::exit(EXIT_FORCED_STOP);
            }
            () = teardown => {}
        }
        // A tunnel still starting, or held by work that did not stop, must not
        // outlive the daemon.
        self.end_tunnels();
    }

    fn end_tunnels(&self) {
        #[cfg(feature = "aws")]
        self.ssm_tunnels.close();
    }
}

/// Binds (development) or adopts (socket activation) the agent socket.
async fn bind_agent_listener(
    settings: &DaemonSettings,
    mode: &DaemonMode,
    directory: &dbflux_ipc::daemon_socket::SocketDirectory,
    inherited: Option<std::os::unix::net::UnixListener>,
    daemon_uid: u32,
) -> Result<DaemonListener, DaemonError> {
    match mode {
        DaemonMode::SocketActivated => {
            let Some(inherited) = inherited else {
                return Err(DaemonError::Startup(
                    DaemonStartupError::MissingAgentListener,
                ));
            };
            // The unit gives the socket its group and the configuration names that
            // group, so adoption checks it against what the daemon was told instead
            // of believing the socket file (C10').
            let Some(spec) = settings.adopted_spec(daemon_uid) else {
                return Err(DaemonError::Startup(DaemonStartupError::MissingAgentGroup));
            };
            Ok(adopt_daemon_listener(inherited, directory, &spec).await?)
        }
        DaemonMode::Development { .. } => {
            log::warn!(
                "binding the agent socket in a development directory; this mode is not for production"
            );
            Ok(bind_daemon_listener(
                directory,
                &DaemonSocketOptions::new(AGENT_SOCKET_NAME, daemon_uid),
            )
            .await?)
        }
    }
}

/// Binds or adopts the operator socket with the same checks as the agent one
/// — the root-owned 0711 directory, mode 0660, its dedicated group — and is
/// re-listened by the daemon so peers are credited to it (the T3a finding).
/// Its uid allowlist is the configured operator uid alone (C4).
async fn bind_operator_listener(
    settings: &DaemonSettings,
    mode: &DaemonMode,
    directory: &dbflux_ipc::daemon_socket::SocketDirectory,
    inherited: Option<std::os::unix::net::UnixListener>,
    daemon_uid: u32,
) -> Result<DaemonListener, DaemonError> {
    match mode {
        DaemonMode::SocketActivated => {
            let Some(inherited) = inherited else {
                return Err(DaemonError::Startup(
                    DaemonStartupError::MissingOperatorListener,
                ));
            };
            let Some(spec) = settings.adopted_operator_spec(daemon_uid) else {
                return Err(DaemonError::Startup(
                    DaemonStartupError::MissingOperatorGroup,
                ));
            };
            Ok(adopt_daemon_listener(inherited, directory, &spec).await?)
        }
        DaemonMode::Development { .. } => {
            log::warn!(
                "binding the operator socket in a development directory; this mode is not \
                 for production"
            );
            Ok(bind_daemon_listener(
                directory,
                &DaemonSocketOptions::new(OPERATOR_SOCKET_NAME, daemon_uid),
            )
            .await?)
        }
    }
}

/// The CA bundle the configuration names for HTTPS proxies. A file that
/// cannot be read or holds no certificate stops the daemon: a proxy would
/// otherwise be verified against less than the operator meant.
fn read_proxy_ca(settings: &DaemonSettings) -> Result<Option<Vec<u8>>, DaemonError> {
    let Some(path) = settings.proxy_ca_file() else {
        return Ok(None);
    };
    let refuse = |message: String| {
        DaemonError::Startup(DaemonStartupError::ProxyCaFile {
            path: path.to_path_buf(),
            message,
        })
    };
    let pem = std::fs::read(path).map_err(|error| refuse(error.to_string()))?;
    transport::check_proxy_ca_pem(&pem).map_err(refuse)?;
    Ok(Some(pem))
}

/// The daemon's storage, opened only after the sockets are verified.
fn open_state(settings: &DaemonSettings) -> Result<ServerState, DaemonError> {
    let drivers = dbflux_app::AppState::build_builtin_drivers();
    let mut state = ServerState::for_daemon(None, drivers).map_err(DaemonError::Storage)?;
    state.hooks_enabled = settings.hooks_enabled();
    Ok(state)
}

/// The store (S4, C9', C5), opened before the daemon serves anyone: an
/// unlock the unit declared must work before a single agent connects.
fn unlock_store_at_startup(
    settings: &DaemonSettings,
) -> Result<crate::store::SecretStoreHandle, DaemonError> {
    let store = crate::store::SecretStoreHandle::open(settings.store_path());
    let credentials_directory = std::env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
    let unlocked = match settings.auto_unlock() {
        None => {
            refuse_undeclared_credential(credentials_directory.as_deref())?;
            log::info!(
                "no auto_unlock is declared; the secret store starts locked and the operator \
                 unlocks it over the operator channel"
            );
            return Ok(store);
        }
        Some(AutoUnlock::PhysicalTpm) => crate::store::unlock_from_credentials_directory(
            &store,
            credentials_directory.as_deref(),
        ),
        Some(AutoUnlock::CredentialFile) => {
            let passphrase = crate::store::required_credential(credentials_directory.as_deref())
                .map_err(|source| {
                    DaemonError::Startup(DaemonStartupError::DeclaredCredentialUnusable { source })
                })?;
            crate::store::unlock_with_credential(&store, &passphrase)
        }
    };
    match unlocked {
        Ok(crate::store::CredentialUnlock::Unlocked) => log::info!(
            "the secret store {} was unlocked by the unit's credential",
            store.path().display()
        ),
        Ok(crate::store::CredentialUnlock::NoCredential) => log::info!(
            "no store credential was provided; the secret store starts locked and the operator unlocks it over the operator channel"
        ),
        Ok(crate::store::CredentialUnlock::NothingToUnlock)
            if settings.auto_unlock() == Some(AutoUnlock::CredentialFile) =>
        {
            return Err(DaemonError::Startup(
                DaemonStartupError::DeclaredStoreMissing {
                    path: store.path().to_path_buf(),
                },
            ));
        }
        Ok(crate::store::CredentialUnlock::NothingToUnlock) => log::warn!(
            "the unit provides a store credential but {} does not exist; run dbflux-server store init",
            store.path().display()
        ),
        Err(source) => {
            return Err(DaemonError::Startup(DaemonStartupError::StoreUnlock {
                source,
            }));
        }
    }
    Ok(store)
}

/// Refuses a store credential the configuration did not declare (C9'): a
/// credential that is there and unread would leave the unit believing the
/// store unlocks itself. A credential whose presence cannot be determined is
/// refused the same way, because ignoring it would be the same belief.
fn refuse_undeclared_credential(
    credentials_directory: Option<&std::path::Path>,
) -> Result<(), DaemonError> {
    let Some(directory) = credentials_directory else {
        return Ok(());
    };
    let credential = directory.join(crate::store::CREDENTIAL_NAME);
    match std::fs::symlink_metadata(&credential) {
        Ok(_) => Err(DaemonError::Startup(
            DaemonStartupError::UndeclaredStoreCredential { path: credential },
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(DaemonError::Startup(
            DaemonStartupError::UndeclaredStoreCredential { path: credential },
        )),
    }
}

/// The one readiness line, on stdout, where a launcher reads it. A stdout
/// that cannot take it simply leaves readiness unsignalled; the daemon does
/// not stop over it.
fn announce_ready() {
    use std::io::Write;

    let mut stdout = std::io::stdout().lock();
    if let Err(error) = writeln!(stdout, "dbflux-server: serving") {
        log::warn!("cannot announce readiness on stdout: {error}");
    }
}

/// Owns one bound or adopted listener through startup. A development run's
/// bound socket is removed on drop — a startup refusal after the bind, such
/// as a store credential that does not unlock, leaves nothing behind for the
/// next start to work around — unless `stand_down` has handed the removal to
/// the run's teardown. An adopted socket belongs to the unit and is never
/// removed.
struct StartupSocket {
    listener: DaemonListener,
    remove_on_drop: bool,
}

impl StartupSocket {
    fn wrap(mode: &DaemonMode, listener: DaemonListener) -> Self {
        Self {
            listener,
            remove_on_drop: matches!(mode, DaemonMode::Development { .. }),
        }
    }

    fn listener(&self) -> &DaemonListener {
        &self.listener
    }

    /// The teardown owns the removal from here.
    fn stand_down(&mut self) {
        self.remove_on_drop = false;
    }
}

impl Drop for StartupSocket {
    fn drop(&mut self) {
        if self.remove_on_drop {
            remove_development_socket(&self.listener);
        }
    }
}

/// Stops the connections, writes the refusals the allowances were counting,
/// closes the sessions and removes a development run's sockets. The reports
/// go to stderr, where an operator reads them: a statement that outlived its
/// connection task is a fact the audit trail alone does not carry.
async fn teardown(
    server: &DaemonServer,
    operator_server: &crate::operator::OperatorServer,
    listener: &DaemonListener,
    operator_listener: &DaemonListener,
    mode: &DaemonMode,
) {
    // The operator channel stops first: its connections and sessions use
    // the same state the agent teardown is about to take apart (C3, C11).
    for error in operator_server
        .stop_connections(CLIENT_SHUTDOWN_TIMEOUT)
        .await
    {
        eprintln!("dbflux-server: an operator statement did not stop cleanly: {error}");
    }
    operator_server
        .flush_refusals(operator_listener.socket_path())
        .await;
    for error in operator_server
        .close_sessions(CLIENT_SHUTDOWN_TIMEOUT)
        .await
    {
        eprintln!("dbflux-server: an operator session did not close cleanly: {error}");
    }

    // A client that is still connected can still call a tool or open a
    // session, which is exactly what the teardown must not race with, so the
    // connections end first.
    for error in server.stop_connections(CLIENT_SHUTDOWN_TIMEOUT).await {
        eprintln!("dbflux-server: a connection did not stop cleanly: {error}");
    }

    // Whatever ended the accept loop, the refusals it counted and never
    // reported are written before the process ends. On the signal path the
    // accept future was dropped mid-loop, so this flush is the only one that
    // will happen.
    server.flush_refusals(listener.socket_path()).await;

    // A client's sessions outlive a connection on purpose, so nothing has
    // ended them: the daemon does it itself while it still can, each client
    // within its own bound.
    for error in server.shutdown_clients(CLIENT_SHUTDOWN_TIMEOUT).await {
        eprintln!("dbflux-server: a client was not torn down cleanly: {error}");
    }

    // The accept loop was dropped on the signal path, so the refusal and cap
    // rows still queued for the audit writer are drained here, within one
    // bound; rows lost to the bound are logged by the drain itself.
    server.shutdown(AUDIT_DRAIN_TIMEOUT).await;

    // A development run bound these sockets itself, so it removes them; a
    // production socket belongs to the unit's socket activation.
    if matches!(mode, DaemonMode::Development { .. }) {
        remove_development_socket(listener);
        remove_development_socket(operator_listener);
    }
}

/// Removes the socket a development run bound, and only that file.
///
/// The path may hold something else by now — an operator's file, a socket another
/// process bound — and the identity recorded at bind time is what tells the
/// daemon's own file from it.
fn remove_development_socket(listener: &DaemonListener) {
    match listener.remove_bound_socket() {
        Ok(true) => log::info!(
            "removed the development agent socket {}",
            listener.socket_path().display()
        ),
        Ok(false) => log::warn!(
            "leaving {} alone: it is no longer the socket this run bound",
            listener.socket_path().display()
        ),
        Err(error) => log::warn!(
            "cannot remove the development agent socket {}: {error}",
            listener.socket_path().display()
        ),
    }
}

/// The signals a unit or an operator stops the daemon with.
struct ShutdownSignals {
    interrupt: Signal,
    terminate: Signal,
}

impl ShutdownSignals {
    /// Installs both handlers. `Err` means the daemon cannot be stopped the way a
    /// service unit stops it, which is a reason not to start.
    fn install() -> io::Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    /// Resolves with the name of the signal that arrived.
    async fn wait(&mut self) -> &'static str {
        tokio::select! {
            _ = self.interrupt.recv() => "SIGINT",
            _ = self.terminate.recv() => "SIGTERM",
        }
    }
}

/// Why the daemon could not start or could not keep serving.
#[derive(Debug)]
#[non_exhaustive]
pub enum DaemonError {
    Startup(DaemonStartupError),
    Runtime { source: std::io::Error },
    Signal { source: std::io::Error },
    Hardening { source: std::io::Error },
    Socket(DaemonSocketError),
    Storage(String),
}

impl From<DaemonStartupError> for DaemonError {
    fn from(error: DaemonStartupError) -> Self {
        Self::Startup(error)
    }
}

impl From<DaemonSocketError> for DaemonError {
    fn from(error: DaemonSocketError) -> Self {
        Self::Socket(error)
    }
}

impl fmt::Display for DaemonError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Startup(error) => write!(formatter, "{error}"),
            Self::Runtime { source } => {
                write!(formatter, "cannot start the daemon runtime: {source}")
            }
            Self::Signal { source } => write!(
                formatter,
                "cannot install the SIGTERM and SIGINT handlers a service unit stops the daemon \
                 with: {source}"
            ),
            Self::Hardening { source } => write!(
                formatter,
                "cannot mark the daemon non-dumpable, so its memory could be read from a core \
                 dump: {source}"
            ),
            Self::Socket(error) => write!(formatter, "a daemon socket failed: {error}"),
            Self::Storage(message) => {
                write!(formatter, "cannot open the daemon storage: {message}")
            }
        }
    }
}

impl std::error::Error for DaemonError {}

#[cfg(test)]
mod tests;
