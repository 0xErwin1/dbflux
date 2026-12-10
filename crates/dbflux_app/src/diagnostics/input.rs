use std::sync::Arc;

use dbflux_core::secrecy::SecretString;
use dbflux_core::{ConnectionProfile, DbDriver, PipelineInput};

/// The SSH or proxy server DBFlux itself dials when the profile is tunnelled.
/// The database host behind it is resolved by that server, not by DBFlux.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessEndpoint {
    pub host: String,
    pub port: u16,
    pub kind: AccessEndpointKind,
}

/// What the endpoint is, with the data the run needs to decide whether DBFlux
/// dials it and where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessEndpointKind {
    /// An SSH server. `config_alias` is set when `host` and `port` are
    /// placeholders and the SSH config entry of that name says where to dial.
    Ssh { config_alias: Option<String> },
    /// A proxy, with the rules that make a connection skip it.
    Proxy {
        enabled: bool,
        no_proxy: Option<String>,
    },
}

/// Everything a run needs, prepared on the foreground the way Test Connection
/// prepares its probe (`AppState::prepare_diagnostics_input`).
pub struct DiagnosticsInput {
    pub profile: ConnectionProfile,
    pub driver: Arc<dyn DbDriver>,
    /// The password to sign in with, or the reason it could not be read (a
    /// locked keyring). An `Err` fails the Configuration step.
    pub password: Result<Option<SecretString>, String>,
    pub ssh_secret: Option<SecretString>,
    /// The connect pipeline, present when `profile.uses_pipeline()`. An `Err`
    /// (a missing auth profile, for example) fails the Configuration step.
    pub pipeline: Result<Option<PipelineInput>, String>,
    /// Set when the profile is tunnelled through SSH or a proxy.
    pub access_endpoint: Option<AccessEndpoint>,
    /// Hooks bound to the profile. They are never run; the report only says
    /// how many were left out.
    pub skipped_hook_count: usize,
}
