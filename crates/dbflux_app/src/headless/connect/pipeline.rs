use std::sync::Arc;

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    AccessHandle, CancelToken, ConnectionOverrides, ConnectionProfile, DbDriver, HookContext,
    HookPhase, PipelineOutput, PipelineState, StateWatcher, run_pipeline,
};
use uuid::Uuid;

use super::Connected;
use super::hooks::run_hook_phase;
use crate::AppState;
use crate::headless::{HeadlessError, PromptKind};

/// Connects a profile that goes through authentication, value resolution and
/// access. An interactive login cancels the attempt instead of waiting.
pub(super) fn connect_via_pipeline(
    state: &AppState,
    profile_id: Uuid,
    password: Option<SecretString>,
) -> Result<Connected, HeadlessError> {
    let cancel = CancelToken::new();
    let (input, _profile_name, driver) = state
        .prepare_pipeline_input(profile_id, cancel.clone())
        .map_err(HeadlessError::Prepare)?;

    let keyring_password = connect_password(state, &input.profile, &*driver, password)?;
    let hooks = state.resolve_profile_hooks(&input.profile);
    let context = HookContext::from_profile(&input.profile);

    run_hook_phase(HookPhase::PreConnect, &hooks.pre_connect, &context, &cancel)?;

    let output = run_pipeline_headless(input, &cancel)?;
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
        None => dbflux_core::keyring_password_for_connect(
            profile,
            driver.requires_password(),
            state.get_password(profile),
        )
        .map_err(HeadlessError::Prepare),
    }
}

/// `run_pipeline` is async and its providers use tokio, so it needs a runtime.
/// The runtime lives only for this call: the driver connect that follows may
/// start runtimes of its own and must not run inside one.
fn run_pipeline_headless(
    input: dbflux_core::PipelineInput,
    cancel: &CancelToken,
) -> Result<PipelineOutput, HeadlessError> {
    let runtime = tokio::runtime::Runtime::new()
        .map_err(|error| HeadlessError::Runtime(error.to_string()))?;
    let (state_tx, state_rx) = dbflux_core::pipeline_state_channel();

    runtime.block_on(async {
        tokio::select! {
            result = run_pipeline(input, &state_tx) => result
                .map_err(|error| HeadlessError::Connect(error.to_string())),
            () = wait_for_login(state_rx) => {
                cancel.cancel();
                Err(HeadlessError::PromptRequired(PromptKind::Login))
            }
        }
    })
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
