use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Instant;

use dbflux_core::access::{AccessHandle, AccessKind, AccessManager};
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    CancelToken, CheckOutcome, CheckResult, CheckSummary, Connection, ConnectionProfile, DbDriver,
    DbError, DiagnosticReport, DiagnosticStep, PipelineInput, SuggestedFix,
};

use super::access::{AccessRequest, PipelineRun, open_access, run_pipeline_deferred};
use super::cancellable::{Interrupted, run_cancellable};
use super::config::{access_kind_of, missing_database_file, validate_profile};
use super::network::{connect_first_reachable, resolve_with_timeout};
use super::session::{ConnectFailure, SessionFacts};
use super::{
    AccessEndpoint, AccessEndpointKind, DiagnosticProgress, DiagnosticsInput, RunSettings,
};

/// Why the remaining steps are skipped after a failure.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Blocker {
    EarlierStepFailed,
    NeedsSignIn,
}

/// State carried from one step to the next.
pub(super) struct Run {
    pub(super) settings: RunSettings,
    pub(super) cancel: CancelToken,
    pub(super) profile: ConnectionProfile,
    pub(super) driver: Arc<dyn DbDriver>,
    password: Result<Option<SecretString>, String>,
    pub(super) ssh_secret: Option<SecretString>,
    pipeline: Result<Option<PipelineInput>, String>,
    access_endpoint: Option<AccessEndpoint>,
    skipped_hook_count: usize,

    pub(super) resolved_profile: Option<ConnectionProfile>,
    pub(super) resolved_password: Option<SecretString>,
    pub(super) used_pipeline: bool,
    pub(super) pending_sign_in_error: Option<DbError>,
    access_request: Option<AccessRequest>,
    access_manager: Option<Arc<dyn AccessManager>>,
    pub(super) access_handle: Option<AccessHandle>,
    addresses: Vec<SocketAddr>,

    pub(super) connection: Option<Box<dyn Connection>>,
    pub(super) connect_failure: Option<ConnectFailure>,
    pub(super) connect_attempted: bool,
    pub(super) schema: Option<Result<dbflux_core::SchemaSnapshot, DbError>>,
    pub(super) session_facts: Option<SessionFacts>,
    /// The reachability step connected to the endpoint, so a later sign-in
    /// failure comes from the server, not from the network path.
    pub(super) reachable: bool,
    /// A blocking step was abandoned because the run was stopped.
    interrupted: bool,
    /// A helper thread could not start or died during the current step.
    worker_lost: bool,
}

/// Where DBFlux itself dials first.
enum DialTarget {
    /// The SSH or proxy server in front of the database.
    AccessServer {
        host: String,
        port: u16,
        note: String,
    },
    /// The database host, directly.
    Database {
        host: String,
        port: u16,
        note: Option<String>,
    },
    /// Nothing to resolve or dial; the detail says why.
    NotApplicable(String),
    /// The target could not be worked out.
    Unresolvable(String),
}

/// The report row of a step the user's Stop kept from finishing.
pub fn cancelled_result(step: DiagnosticStep) -> CheckResult {
    CheckResult::new(step, CheckOutcome::Skipped, CheckSummary::SkippedCancelled)
}

pub(super) fn run(
    input: DiagnosticsInput,
    cancel: &CancelToken,
    settings: RunSettings,
    mut on_progress: impl FnMut(DiagnosticProgress),
) -> DiagnosticReport {
    let started = Instant::now();
    let profile_name = input.profile.name.clone();
    let driver_name = input.driver.metadata().display_name.to_string();
    let mut run = Run::new(input, cancel.clone(), settings);

    let mut checks = Vec::with_capacity(DiagnosticStep::ALL.len());
    let mut blocker: Option<Blocker> = None;

    for step in DiagnosticStep::ALL {
        let result = if cancel.is_cancelled() {
            cancelled_result(step)
        } else if let Some(blocker) = blocker {
            let summary = match blocker {
                Blocker::EarlierStepFailed => CheckSummary::SkippedEarlierStepFailed,
                Blocker::NeedsSignIn => CheckSummary::SkippedNeedsSignIn,
            };
            CheckResult::new(step, CheckOutcome::Skipped, summary)
        } else {
            on_progress(DiagnosticProgress::StepStarted(step));
            let step_started = Instant::now();
            let result = run.execute(step);

            if run.interrupted {
                cancelled_result(step)
            } else if run.worker_lost && result.outcome != CheckOutcome::Failed {
                run.worker_lost = false;
                Run::failed(
                    step,
                    "This check stopped unexpectedly before it could answer.",
                    SuggestedFix::RetryLater,
                )
                .with_duration(step_started.elapsed())
            } else if matches!(
                result.outcome,
                CheckOutcome::Skipped | CheckOutcome::NotSupported
            ) {
                result
            } else {
                result.with_duration(step_started.elapsed())
            }
        };

        if result.outcome == CheckOutcome::Failed {
            blocker = Some(if step == DiagnosticStep::Authentication {
                Blocker::NeedsSignIn
            } else {
                Blocker::EarlierStepFailed
            });
        }

        on_progress(DiagnosticProgress::StepFinished(result.clone()));
        checks.push(result);
    }

    run.close();

    DiagnosticReport {
        profile_name,
        driver_name,
        checks,
        total_duration: started.elapsed(),
    }
}

impl Run {
    fn new(input: DiagnosticsInput, cancel: CancelToken, settings: RunSettings) -> Self {
        Self {
            settings,
            cancel,
            profile: input.profile,
            driver: input.driver,
            password: input.password,
            ssh_secret: input.ssh_secret,
            pipeline: input.pipeline,
            access_endpoint: input.access_endpoint,
            skipped_hook_count: input.skipped_hook_count,
            resolved_profile: None,
            resolved_password: None,
            used_pipeline: false,
            pending_sign_in_error: None,
            access_request: None,
            access_manager: None,
            access_handle: None,
            addresses: Vec::new(),
            connection: None,
            connect_failure: None,
            connect_attempted: false,
            schema: None,
            session_facts: None,
            reachable: false,
            interrupted: false,
            worker_lost: false,
        }
    }

    /// Records why a blocking step ended without a value.
    pub(super) fn note_interrupted(&mut self, interrupted: Interrupted) {
        match interrupted {
            Interrupted::Cancelled => self.interrupted = true,
            Interrupted::WorkerLost => self.worker_lost = true,
        }
    }

    /// Runs blocking `work` against the session connection on a helper thread
    /// while watching for Stop. `None` when there is no connection, the run
    /// was stopped (the connection then closes when the work returns) or the
    /// helper was lost.
    pub(super) fn on_connection<T: Send + 'static>(
        &mut self,
        work: impl FnOnce(&dyn Connection) -> T + Send + 'static,
    ) -> Option<T> {
        let connection = self.connection.take()?;
        let cancel = self.cancel.clone();

        let outcome = run_cancellable(
            &cancel,
            move || {
                let value = work(&*connection);
                (connection, value)
            },
            |(mut connection, _value)| close_connection(&mut connection),
        );

        match outcome {
            Ok((connection, value)) => {
                self.connection = Some(connection);
                Some(value)
            }
            Err(interrupted) => {
                self.note_interrupted(interrupted);
                None
            }
        }
    }

    fn execute(&mut self, step: DiagnosticStep) -> CheckResult {
        match step {
            DiagnosticStep::Configuration => self.check_configuration(),
            DiagnosticStep::Dns => self.check_dns(),
            DiagnosticStep::TunnelAndProxy => self.check_tunnel_and_proxy(),
            DiagnosticStep::NetworkReachability => self.check_reachability(),
            DiagnosticStep::Tls => self.check_tls(),
            DiagnosticStep::Authentication => self.check_authentication(),
            DiagnosticStep::DatabaseSelection => self.check_database_selection(),
            DiagnosticStep::BasicPermissions => self.check_permissions(),
            DiagnosticStep::MetadataAccess => self.check_metadata(),
            DiagnosticStep::SafeQuery => self.check_safe_query(),
        }
    }

    /// The profile the driver connects with: values resolved when the pipeline
    /// succeeded, as configured otherwise.
    pub(super) fn effective_profile(&self) -> &ConnectionProfile {
        self.resolved_profile.as_ref().unwrap_or(&self.profile)
    }

    pub(super) fn password(&self) -> Option<SecretString> {
        self.resolved_password
            .clone()
            .or_else(|| self.password.as_ref().ok().cloned().flatten())
    }

    fn failed(step: DiagnosticStep, message: impl Into<String>, fix: SuggestedFix) -> CheckResult {
        CheckResult::new(
            step,
            CheckOutcome::Failed,
            CheckSummary::Error {
                message: message.into(),
            },
        )
        .with_fix(fix)
    }

    fn not_applicable(step: DiagnosticStep, detail: &str) -> CheckResult {
        CheckResult::new(step, CheckOutcome::Skipped, CheckSummary::NotApplicable)
            .with_details(vec![detail.to_string()])
    }

    // --- 1. Configuration ---

    fn check_configuration(&mut self) -> CheckResult {
        let step = DiagnosticStep::Configuration;

        if let Err((message, fix)) = validate_profile(&self.profile) {
            return Self::failed(step, message, fix);
        }

        // A `path` ValueRef overrides the stored path, so the file check waits
        // for the resolved profile when the pipeline will provide one.
        let path_is_resolved = self.profile.value_refs.contains_key("path");
        if !path_is_resolved && let Some((message, fix)) = missing_database_file(&self.profile) {
            return Self::failed(step, message, fix);
        }

        if let Err(message) = &self.password {
            return Self::failed(step, message.clone(), SuggestedFix::CheckCredentials);
        }

        let mut details = Vec::new();

        match std::mem::replace(&mut self.pipeline, Ok(None)) {
            Err(message) => return Self::failed(step, message, SuggestedFix::CheckConfiguration),
            Ok(Some(pipeline)) => {
                if let Some(failure) = self.run_pipeline_stages(pipeline, &mut details) {
                    return failure;
                }
            }
            Ok(None) => {}
        }

        if path_is_resolved
            && self.resolved_profile.is_some()
            && let Some((message, fix)) = missing_database_file(self.effective_profile())
        {
            return Self::failed(step, message, fix);
        }

        if self.skipped_hook_count > 0 {
            details.push(format!(
                "{} connection hook(s) bound to this profile were not run: diagnostics never execute hooks.",
                self.skipped_hook_count
            ));
        }

        CheckResult::new(step, CheckOutcome::Passed, CheckSummary::ConfigurationValid)
            .with_details(details)
    }

    /// Runs the pipeline's value stages. Returns the Configuration failure,
    /// or `None` when the profile resolved or the failure belongs to the
    /// Authentication step.
    fn run_pipeline_stages(
        &mut self,
        pipeline: PipelineInput,
        details: &mut Vec<String>,
    ) -> Option<CheckResult> {
        let step = DiagnosticStep::Configuration;
        self.used_pipeline = true;
        let PipelineRun {
            outcome,
            request,
            real_manager,
        } = run_pipeline_deferred(pipeline);
        self.access_request = request;
        self.access_manager = Some(real_manager);

        let error = match outcome {
            Ok(success) => {
                self.resolved_profile = Some(success.resolved_profile);
                self.resolved_password = success.resolved_password;
                return None;
            }
            Err(error) => error,
        };

        match error.stage.as_str() {
            "value_resolution" => Some(Self::failed(
                step,
                error.source.to_string(),
                SuggestedFix::CheckCredentials,
            )),
            "cancelled" => Some(cancelled_result(step)),
            _ => {
                details.push(
                    "Signing in through the auth profile failed; the Authentication step reports it."
                        .to_string(),
                );
                self.pending_sign_in_error = Some(error.source);
                None
            }
        }
    }

    // --- 2. DNS ---

    fn check_dns(&mut self) -> CheckResult {
        let step = DiagnosticStep::Dns;
        let mut details = Vec::new();

        let (host, port) = match self.dial_target() {
            DialTarget::AccessServer { host, port, note } => {
                details.push(note);
                (host, port)
            }
            DialTarget::Database { host, port, note } => {
                details.extend(note);
                (host, port)
            }
            DialTarget::NotApplicable(detail) => return Self::not_applicable(step, &detail),
            DialTarget::Unresolvable(message) => {
                return Self::failed(step, message, SuggestedFix::CheckTunnelAndProxy);
            }
        };

        let timeout = self.settings.dns_timeout;
        let resolved = {
            let host = host.clone();
            run_cancellable(
                &self.cancel,
                move || resolve_with_timeout(&host, port, timeout),
                drop,
            )
        };
        let resolved = match resolved {
            Ok(resolved) => resolved,
            Err(interrupted) => {
                self.note_interrupted(interrupted);
                return Self::not_applicable(step, "The lookup did not finish.");
            }
        };

        match resolved {
            Ok(addresses) => {
                let listed = addresses.iter().map(|a| a.ip().to_string()).collect();
                self.addresses = addresses;
                CheckResult::new(
                    step,
                    CheckOutcome::Passed,
                    CheckSummary::Resolved { addresses: listed },
                )
                .with_details(details)
            }
            Err(message) => {
                details.push(format!("Host: {host}"));
                Self::failed(step, message, SuggestedFix::CheckHostName).with_details(details)
            }
        }
    }

    /// Where the first connection goes: the SSH or proxy server when the
    /// profile is tunnelled, as the connect path does, otherwise the database
    /// host. A proxy the connect path skips (disabled, or `no_proxy` matching
    /// the database host) is not the target.
    fn dial_target(&self) -> DialTarget {
        let database = self
            .effective_profile()
            .config
            .host_port()
            .map(|(host, port)| (host.to_string(), port));

        let Some(endpoint) = &self.access_endpoint else {
            if self.uses_remote_access() {
                return DialTarget::NotApplicable(
                    "The database host is resolved remotely by the access method.".to_string(),
                );
            }
            return Self::direct_target(database, None);
        };

        if let AccessEndpointKind::Proxy { enabled, no_proxy } = &endpoint.kind {
            let matched =
                database
                    .as_ref()
                    .zip(no_proxy.as_deref())
                    .is_some_and(|((host, _), patterns)| {
                        dbflux_core::host_matches_no_proxy(host, patterns)
                    });

            if !enabled || matched {
                let reason = if *enabled {
                    "The proxy is skipped for this host (no_proxy)."
                } else {
                    "The proxy is disabled, so DBFlux connects directly."
                };
                return Self::direct_target(database, Some(reason.to_string()));
            }
        }

        match self.endpoint_address(endpoint) {
            Ok((host, port)) => {
                let note = format!(
                    "DBFlux connects to {host}; the database host is resolved remotely by it."
                );
                DialTarget::AccessServer { host, port, note }
            }
            Err(message) => DialTarget::Unresolvable(message),
        }
    }

    fn direct_target(database: Option<(String, u16)>, note: Option<String>) -> DialTarget {
        match database {
            None => DialTarget::NotApplicable(
                "This profile has no network host to resolve.".to_string(),
            ),
            Some((host, _)) if host.starts_with('/') => DialTarget::NotApplicable(format!(
                "{host} is a Unix socket directory, not a network host: there is nothing to resolve or dial."
            )),
            Some((host, port)) => DialTarget::Database { host, port, note },
        }
    }

    /// The host and port DBFlux dials for `endpoint`. An SSH server picked by
    /// an SSH config alias is dialled where that entry says, as the tunnel
    /// does; the stored host and port are placeholders then.
    fn endpoint_address(&self, endpoint: &AccessEndpoint) -> Result<(String, u16), String> {
        let AccessEndpointKind::Ssh {
            config_alias: Some(alias),
        } = &endpoint.kind
        else {
            return Ok((endpoint.host.clone(), endpoint.port));
        };

        let config = dbflux_core::SshTunnelConfig {
            host: endpoint.host.clone(),
            port: endpoint.port,
            user: String::new(),
            auth_method: Default::default(),
            ssh_config_host: Some(alias.clone()),
        };
        let resolved = match &self.settings.ssh_home {
            Some(home) => dbflux_ssh::resolve_for_dial_in(&config, "diagnostics", home),
            None => dbflux_ssh::resolve_for_dial(&config),
        }
        .map_err(|error| error.to_string())?;

        Ok((resolved.host, resolved.port))
    }

    pub(super) fn uses_remote_access(&self) -> bool {
        access_kind_of(&self.profile) != AccessKind::Direct || self.profile.config.has_ssh_tunnel()
    }

    // --- 3. Tunnel and proxy ---

    fn check_tunnel_and_proxy(&mut self) -> CheckResult {
        let step = DiagnosticStep::TunnelAndProxy;

        let request = self
            .access_request
            .clone()
            .or_else(|| self.fallback_request());
        let Some(request) = request.filter(|request| request.kind != AccessKind::Direct) else {
            if self.profile.config.has_ssh_tunnel() {
                return Self::not_applicable(
                    step,
                    "The driver opens the SSH tunnel itself while it signs in; the Authentication step covers it.",
                );
            }
            return CheckResult::new(step, CheckOutcome::Skipped, CheckSummary::NoTunnelOrProxy);
        };

        let Some(manager) = self.access_manager.clone() else {
            return Self::not_applicable(
                step,
                "This profile has no connect pipeline to open the access through.",
            );
        };

        let opened = {
            let token = self.cancel.clone();
            run_cancellable(
                &self.cancel,
                move || open_access(&manager, &request, &token),
                drop,
            )
        };
        let opened = match opened {
            Ok(opened) => opened,
            Err(interrupted) => {
                self.note_interrupted(interrupted);
                return Self::not_applicable(step, "Opening the access did not finish.");
            }
        };

        match opened {
            Ok(handle) => {
                let detail = format!("Local endpoint 127.0.0.1:{}", handle.local_port());
                self.access_handle = Some(handle);
                CheckResult::new(
                    step,
                    CheckOutcome::Passed,
                    CheckSummary::TunnelAndProxyReady,
                )
                .with_details(vec![detail])
            }
            Err(error) => Self::failed(step, error, SuggestedFix::CheckTunnelAndProxy),
        }
    }

    /// The access to open when the pipeline stopped before asking for it.
    fn fallback_request(&self) -> Option<AccessRequest> {
        let kind = self.profile.access_kind.clone()?;
        let (host, port) = self.profile.config.host_port()?;
        Some(AccessRequest {
            kind,
            host: host.to_string(),
            port,
        })
    }

    // --- 4. Network reachability ---

    fn check_reachability(&mut self) -> CheckResult {
        let step = DiagnosticStep::NetworkReachability;

        let addresses = match &self.access_handle {
            Some(handle) if handle.is_tunneled() => {
                vec![SocketAddr::new(
                    IpAddr::from([127, 0, 0, 1]),
                    handle.local_port(),
                )]
            }
            _ => self.addresses.clone(),
        };

        if addresses.is_empty() {
            let detail = match self.dial_target() {
                DialTarget::NotApplicable(detail) => detail,
                _ => "This profile has no network address to reach.".to_string(),
            };
            return Self::not_applicable(step, &detail);
        }

        let timeout = self.settings.reachability_timeout;
        let reached = run_cancellable(
            &self.cancel,
            move || connect_first_reachable(&addresses, timeout),
            drop,
        );
        let reached = match reached {
            Ok(reached) => reached,
            Err(interrupted) => {
                self.note_interrupted(interrupted);
                return Self::not_applicable(step, "The connection attempt did not finish.");
            }
        };

        match reached {
            Ok((address, latency)) => {
                self.reachable = true;
                CheckResult::new(
                    step,
                    CheckOutcome::Passed,
                    CheckSummary::Reachable {
                        address: address.to_string(),
                        latency,
                    },
                )
            }
            Err(message) => Self::failed(step, message, SuggestedFix::CheckNetworkPath),
        }
    }

    // --- Teardown ---

    /// Closes the connection, then the tunnel.
    fn close(&mut self) {
        if let Some(mut connection) = self.connection.take() {
            close_connection(&mut connection);
        }
        self.access_handle = None;
    }
}

pub(super) fn close_connection(connection: &mut Box<dyn Connection>) {
    if let Err(error) = connection.close() {
        log::warn!("Diagnostics could not close the probe connection: {error}");
    }
}
