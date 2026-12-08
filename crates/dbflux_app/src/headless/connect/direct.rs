use dbflux_core::secrecy::SecretString;
use dbflux_core::{CancelToken, ConnectProfileParams, HookPhase, keyring_password_for_connect};
use uuid::Uuid;

use super::Connected;
use super::hooks::run_hook_phase;
use crate::AppState;
use crate::headless::{HeadlessError, PromptKind, SecretRegistry};

/// Connects a profile that needs no pipeline in one blocking driver call.
pub(super) fn connect_directly(
    state: &AppState,
    profile_id: Uuid,
    password: Option<SecretString>,
    secrets: &SecretRegistry,
) -> Result<Connected, HeadlessError> {
    let mut params = state
        .prepare_connect_profile_with_secrets(profile_id, None, password)
        .map_err(|error| HeadlessError::Prepare(error.to_string()))?;
    snapshot_keyring_password(state, &mut params, secrets)?;
    super::record_transport_secrets(&params, secrets);
    let hook_execution = params.prepare_hooks(state.resolve_profile_hooks(&params.profile));
    let cancel = CancelToken::new();

    run_hook_phase(
        HookPhase::PreConnect,
        &hook_execution.hooks.pre_connect,
        &hook_execution.context,
        &cancel,
        secrets,
    )?;

    let result = params
        .execute(Some(crate::proxy::create_proxy_tunnel))
        .map_err(|error| {
            if dbflux_ssh::is_passphrase_required_error_str(&error) {
                HeadlessError::PromptRequired(PromptKind::SshPassphrase)
            } else {
                HeadlessError::Connect(error)
            }
        })?;

    run_hook_phase(
        HookPhase::PostConnect,
        &hook_execution.hooks.post_connect,
        &hook_execution.context,
        &cancel,
        secrets,
    )?;

    Ok(Connected {
        profile: result.profile,
        connection: result.connection,
        schema: result.schema,
        tunnel: result.proxy_tunnel,
        probe: result.probe,
    })
}

/// Reads the keyring password where `execute` would, once, and hands the value
/// to `execute` as the override: the value recorded is the value used, and a
/// profile that reads no password never touches the keyring.
fn snapshot_keyring_password(
    state: &AppState,
    params: &mut ConnectProfileParams,
    secrets: &SecretRegistry,
) -> Result<(), HeadlessError> {
    let reads_keyring = params.password_override.is_none()
        && params.secret_store.is_some()
        && params.profile.save_password
        && params.driver.generated_password(&params.profile).is_none();
    if !reads_keyring {
        return Ok(());
    }

    let password = keyring_password_for_connect(
        &params.profile,
        params.driver.requires_password(),
        state.get_password(&params.profile),
    )
    .map_err(HeadlessError::Connect)?;
    secrets.record_optional(password.as_ref());
    params.password_override = password;
    Ok(())
}
