use std::future::Future;
use std::sync::{Arc, Mutex};

use dbflux_core::access::{AccessHandle, AccessKind, AccessManager};
use dbflux_core::auth::{AuthSessionState, DynAuthProvider};
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    AuthProfile, CancelToken, ConnectionProfile, DbError, PipelineError, PipelineInput,
    PipelineOutput, run_pipeline,
};

/// The stage name of an outcome that needs the user to sign in first.
pub(super) const INTERACTIVE_SIGN_IN_STAGE: &str = "interactive_sign_in";

/// What the pipeline asked its access manager to open.
#[derive(Debug, Clone)]
pub(super) struct AccessRequest {
    pub(super) kind: AccessKind,
    pub(super) host: String,
    pub(super) port: u16,
}

/// Records the access the pipeline would open and hands back a direct handle.
///
/// The pipeline resolves values and opens access in one call, but the report
/// has separate steps for them, so the tunnel is opened later by the Tunnel
/// and proxy step, through the real manager, with the recorded request.
struct DeferredAccessManager {
    requested: Arc<Mutex<Option<AccessRequest>>>,
}

#[async_trait::async_trait]
impl AccessManager for DeferredAccessManager {
    async fn open(
        &self,
        access_kind: &AccessKind,
        remote_host: &str,
        remote_port: u16,
    ) -> Result<AccessHandle, DbError> {
        *self
            .requested
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(AccessRequest {
            kind: access_kind.clone(),
            host: remote_host.to_string(),
            port: remote_port,
        });
        Ok(AccessHandle::direct())
    }
}

/// How the pipeline stages ended.
pub(super) struct PipelineRun {
    pub(super) outcome: Result<PipelineSuccess, dbflux_core::PipelineError>,
    pub(super) request: Option<AccessRequest>,
    pub(super) real_manager: Arc<dyn AccessManager>,
}

pub(super) struct PipelineSuccess {
    pub(super) resolved_profile: ConnectionProfile,
    pub(super) resolved_password: Option<SecretString>,
}

/// Runs the pipeline's authentication and value stages, deferring access.
pub(super) fn run_pipeline_deferred(mut input: PipelineInput) -> PipelineRun {
    let real_manager = input.access_manager.clone();
    let requested = Arc::new(Mutex::new(None));
    input.access_manager = Arc::new(DeferredAccessManager {
        requested: requested.clone(),
    });

    let (state_tx, _state_rx) = dbflux_core::pipeline_state_channel();
    let outcome = block_on_with_tokio(async move {
        // The pipeline would start the provider's login (a browser or device
        // flow the user cannot see from here) when the session is gone.
        if let Some(provider_name) = sign_in_needed(&input).await {
            return Err(interactive_sign_in_required(&provider_name));
        }
        run_pipeline(input, &state_tx).await
    })
    .map(|output: PipelineOutput| PipelineSuccess {
        resolved_profile: output.resolved_profile,
        resolved_password: output.resolved_password,
    });

    let request = requested
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take();

    PipelineRun {
        outcome,
        request,
        real_manager,
    }
}

/// The display name of the first auth provider whose session needs an
/// interactive sign-in. A provider that cannot tell is left to the pipeline,
/// which reports its error.
async fn sign_in_needed(input: &PipelineInput) -> Option<String> {
    let database_auth = input
        .database_auth
        .as_ref()
        .map(|auth| (&*auth.provider, &auth.profile));
    let primary = input
        .auth_provider
        .as_deref()
        .zip(input.auth_profile.as_ref());

    for (provider, profile) in primary.into_iter().chain(database_auth) {
        if session_needs_sign_in(provider, profile).await {
            return Some(provider.display_name().to_string());
        }
    }

    None
}

async fn session_needs_sign_in(provider: &dyn DynAuthProvider, profile: &AuthProfile) -> bool {
    matches!(
        provider.validate_session(profile).await,
        Ok(AuthSessionState::Expired | AuthSessionState::LoginRequired)
    )
}

fn interactive_sign_in_required(provider_name: &str) -> PipelineError {
    PipelineError {
        stage: INTERACTIVE_SIGN_IN_STAGE.to_string(),
        source: DbError::auth_failed(format!(
            "{provider_name} needs you to sign in first. Diagnostics never start an interactive sign-in: connect from the sidebar to sign in, then run diagnostics again."
        )),
    }
}

/// Opens the access with the app's real manager.
pub(super) fn open_access(
    manager: &Arc<dyn AccessManager>,
    request: &AccessRequest,
    cancel: &CancelToken,
) -> Result<AccessHandle, String> {
    if cancel.is_cancelled() {
        return Err(DbError::Cancelled.to_string());
    }

    block_on_with_tokio(async {
        manager
            .open(&request.kind, &request.host, request.port)
            .await
    })
    .map_err(|error| error.to_string())
}

/// Polls `future` on this thread inside a tokio context that lives only for
/// the call, as the headless connect does: providers may need timers and
/// sockets, and the driver connect that follows may start runtimes of its own.
fn block_on_with_tokio<F: Future>(future: F) -> F::Output {
    match tokio::runtime::Runtime::new() {
        Ok(runtime) => {
            let _context = runtime.enter();
            futures::executor::block_on(future)
        }
        Err(error) => {
            log::warn!("Diagnostics could not start a tokio runtime: {error}");
            futures::executor::block_on(future)
        }
    }
}
