use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::future::Either;

use dbflux_core::pipeline::{ResolvedValueObserver, run_pipeline_observed};
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    AccessHandle, CancelToken, ConnectionOverrides, ConnectionProfile, DbDriver, HookContext,
    HookPhase, PipelineOutput, PipelineState, StateWatcher, ValueRef,
};
use uuid::Uuid;

use super::hooks::run_hook_phase;
use super::login_guard::NoLoginProvider;
use super::{Connected, classify_pipeline_error};
use crate::AppState;
use crate::headless::{HeadlessError, PromptKind, SecretRegistry};

/// Connects a profile that goes through authentication, value resolution and
/// access. An interactive login cancels the attempt instead of waiting.
pub(super) fn connect_via_pipeline(
    state: &AppState,
    profile_id: Uuid,
    password: Option<SecretString>,
    secrets: &SecretRegistry,
) -> Result<Connected, HeadlessError> {
    let cancel = CancelToken::new();
    let (input, _profile_name, driver) = state
        .prepare_pipeline_input(profile_id, cancel.clone())
        .map_err(HeadlessError::Prepare)?;

    // The access manager reads these itself; this preparation reads the same
    // stored secrets, inside the keyring guard, to record them.
    if let Ok(params) = state.prepare_connect_profile_with_secrets(profile_id, None, None) {
        super::record_transport_secrets(&params, secrets);
    }
    let keyring_password = connect_password(state, &input.profile, &*driver, password.clone())?;
    secrets.record_optional(keyring_password.as_ref());
    let hooks = state.resolve_profile_hooks(&input.profile);
    let context = HookContext::from_profile(&input.profile);

    run_hook_phase(
        HookPhase::PreConnect,
        &hooks.pre_connect,
        &context,
        &cancel,
        secrets,
    )?;

    let output = run_pipeline_headless(input, &cancel, secret_observer(secrets))?;
    let PipelineOutput {
        resolved_profile,
        resolved_password,
        access_handle,
        ..
    } = output;
    let overrides = ConnectionOverrides::new(resolved_password.or(keyring_password));

    let connected = connect_driver_blocking(
        &*driver,
        resolved_profile,
        &overrides,
        access_handle,
        &cancel,
    )?;

    run_hook_phase(
        HookPhase::PostConnect,
        &hooks.post_connect,
        &context,
        &cancel,
        secrets,
    )?;

    Ok(connected)
}

fn connect_password(
    state: &AppState,
    profile: &ConnectionProfile,
    driver: &dyn DbDriver,
    typed: Option<SecretString>,
) -> Result<Option<SecretString>, HeadlessError> {
    if driver.generated_password(profile).is_some() {
        return Ok(None);
    }
    match typed {
        Some(password) => Ok(Some(password)),
        None if !profile.save_password => Ok(None),
        None => dbflux_core::keyring_password_for_connect(
            profile,
            driver.requires_password(),
            state.get_password(profile),
        )
        .map_err(HeadlessError::Prepare),
    }
}

/// Drives `run_pipeline` to completion on a thread of its own.
///
/// The future is polled by a plain executor, as the sidebar does on GPUI's
/// executor, so providers that start and block on tokio runtimes of their own
/// stay legal. The runtime only supplies a tokio context (timers, sockets) to
/// the stages and is never a `block_on` frame. It lives for this call: the
/// driver connect that follows may start runtimes of its own.
fn run_pipeline_headless(
    mut input: dbflux_core::PipelineInput,
    cancel: &CancelToken,
    observer: ResolvedValueObserver,
) -> Result<PipelineOutput, HeadlessError> {
    let login_refused = Arc::new(AtomicBool::new(false));
    input.auth_provider = input
        .auth_provider
        .take()
        .map(|provider| NoLoginProvider::boxed(provider, login_refused.clone()));
    input.database_auth =
        input
            .database_auth
            .take()
            .map(|auth| dbflux_core::pipeline::PipelineAuth {
                profile: auth.profile,
                provider: NoLoginProvider::boxed(auth.provider, login_refused.clone()),
            });

    let cancel = cancel.clone();
    let outcome = std::thread::scope(|scope| {
        scope
            .spawn(move || drive_pipeline(input, &cancel, &observer))
            .join()
            .map_err(|_| HeadlessError::Runtime("the connect pipeline panicked".to_string()))
    })??;

    outcome.map_err(|error| {
        if login_refused.load(Ordering::SeqCst) {
            HeadlessError::PromptRequired(PromptKind::Login)
        } else {
            error
        }
    })
}

fn drive_pipeline(
    input: dbflux_core::PipelineInput,
    cancel: &CancelToken,
    observer: &ResolvedValueObserver,
) -> Result<Result<PipelineOutput, HeadlessError>, HeadlessError> {
    let runtime = tokio::runtime::Runtime::new()
        .map_err(|error| HeadlessError::Runtime(error.to_string()))?;
    let _context = runtime.enter();
    let (state_tx, state_rx) = dbflux_core::pipeline_state_channel();

    let pipeline = async { run_pipeline_observed(input, &state_tx, Some(observer)).await };
    let login_wait = wait_for_login(state_rx);
    futures::pin_mut!(pipeline, login_wait);

    Ok(
        match futures::executor::block_on(futures::future::select(pipeline, login_wait)) {
            Either::Left((result, _)) => result.map_err(classify_pipeline_error),
            Either::Right(((), _)) => {
                cancel.cancel();
                Err(HeadlessError::PromptRequired(PromptKind::Login))
            }
        },
    )
}

/// Resolves when the pipeline asks the user to log in. Never resolves if the
/// pipeline finishes first, which drops this future with the select.
async fn wait_for_login(mut watcher: StateWatcher) {
    loop {
        if matches!(
            *watcher.borrow_and_update(),
            PipelineState::WaitingForLogin { .. }
        ) {
            return;
        }
        if watcher.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Opens the driver connection and fetches the schema, two blocking calls
/// with no way to interrupt them.
fn connect_driver_blocking(
    driver: &dyn DbDriver,
    mut profile: ConnectionProfile,
    overrides: &ConnectionOverrides,
    access_handle: AccessHandle,
    cancel: &CancelToken,
) -> Result<Connected, HeadlessError> {
    if cancel.is_cancelled() {
        return Err(HeadlessError::Connect(
            "Connect was cancelled before the driver connected".to_string(),
        ));
    }

    if access_handle.is_tunneled() {
        driver.redirect_to_tunnel(&mut profile, access_handle.local_port());
    }

    let connection = driver
        .connect_with_overrides(&profile, overrides)
        .map_err(|error| HeadlessError::Connect(error.to_string()))?;

    let schema = match connection.schema() {
        Ok(schema) => Some(schema),
        Err(error) => {
            log::warn!("Failed to fetch schema after connect: {}", error);
            None
        }
    };
    let probe = connection.probe_write_privilege();
    let tunnel: Option<Box<dyn std::any::Any + Send + Sync>> = if access_handle.is_tunneled() {
        Some(Box::new(access_handle))
    } else {
        None
    };

    Ok(Connected {
        profile,
        connection: Arc::from(connection),
        schema,
        tunnel,
        probe,
    })
}

/// Records every value a secret-backed ref resolves, the moment it resolves,
/// so a later stage that fails cannot lose it. A literal is plain
/// configuration, except as the password, which is a secret wherever it
/// came from.
fn secret_observer(secrets: &SecretRegistry) -> ResolvedValueObserver {
    let secrets = secrets.clone();
    Arc::new(move |field, value_ref, value| {
        if !matches!(value_ref, ValueRef::Literal { .. }) || field == "password" {
            secrets.record_str(value.expose_secret());
        }
    })
}
