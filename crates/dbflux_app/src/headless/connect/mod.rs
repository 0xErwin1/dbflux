//! Non-interactive connect: the orchestration the sidebar runs on the GPUI
//! foreground, re-expressed over the UI-free pieces of `AppState`.

mod audit;
mod direct;
mod hooks;
mod login_guard;
mod pipeline;

use std::sync::Arc;

use dbflux_core::secrecy::SecretString;
use dbflux_core::{Connection, ConnectionProfile, SchemaSnapshot, WritePrivilege};
use uuid::Uuid;

use super::{HeadlessError, PromptKind, SecretRegistry};
use crate::AppState;

/// What the caller supplies in place of the prompts the GUI would show.
#[derive(Default)]
pub struct HeadlessConnectOptions {
    /// Password for a profile that does not save one. Used for this connect
    /// and its live session only; never persisted.
    pub password: Option<SecretString>,
    /// How long one keyring read may take; `None` uses the 10 second default.
    pub keyring_deadline: Option<std::time::Duration>,
    /// Receives every secret value the connect resolves, on success and on
    /// failure. Keep a clone to scrub what the command prints.
    pub secrets: SecretRegistry,
}

/// A connection the driver opened, ready to register.
struct Connected {
    profile: ConnectionProfile,
    connection: Arc<dyn Connection>,
    schema: Option<SchemaSnapshot>,
    tunnel: Option<Box<dyn std::any::Any + Send + Sync>>,
    probe: WritePrivilege,
}

/// Connects a saved profile and registers the connection in `state`.
///
/// Never prompts. A profile that is already connected is left as it is.
pub fn connect(
    state: &mut AppState,
    profile_id: Uuid,
    options: &HeadlessConnectOptions,
) -> Result<(), HeadlessError> {
    let profile = state
        .profiles()
        .iter()
        .find(|profile| profile.id == profile_id)
        .cloned()
        .ok_or_else(|| HeadlessError::ProfileNotFound {
            query: profile_id.to_string(),
        })?;

    if state.connections().contains_key(&profile_id) {
        return Ok(());
    }

    if options.password.is_none() && state.connection_password_prompt(profile_id).is_some() {
        return Err(HeadlessError::PromptRequired(PromptKind::Password));
    }

    let password = options
        .password
        .clone()
        .or_else(|| state.remembered_connection_password(profile_id));

    let keyring_reads = super::keyring::KeyringReadGuard::install(
        state.secret_store(),
        options
            .keyring_deadline
            .unwrap_or(super::keyring::KEYRING_READ_DEADLINE),
    );
    let secrets = &options.secrets;
    secrets.record_optional(password.as_ref());
    collect_stored_secrets(state, &profile, secrets);
    let attempt = if state.profile_uses_connect_pipeline(&profile) {
        pipeline::connect_via_pipeline(state, profile_id, password.clone(), secrets)
    } else {
        direct::connect_directly(state, profile_id, password.clone(), secrets)
    };
    // SSH and proxy secret reads treat a failed read as an absent secret, so
    // an unanswered read decides the outcome whatever the attempt returned.
    let keyring_unanswered = keyring_reads.unanswered();
    drop(keyring_reads);
    if keyring_unanswered {
        return Err(HeadlessError::KeyringUnavailable);
    }

    let connected = match attempt {
        Ok(connected) => connected,
        Err(error) => {
            let error = scrub(error, secrets);
            if error.is_audited_connect_failure() {
                audit::record_connect_failure(state, &profile, &error.to_string());
            }
            return Err(error);
        }
    };

    audit::record_connect_success(state, &connected.profile);
    state.apply_connect_profile(
        connected.profile,
        connected.connection,
        connected.schema,
        connected.tunnel,
        false,
        connected.probe,
    );
    if let Some(password) = password {
        state.set_session_password(profile_id, password);
    }

    Ok(())
}

/// Records the secrets the connect reads from storage: the keyring
/// password and the SSH and proxy secrets. Runs inside the keyring guard, so
/// a locked keyring answers within the deadline.
fn collect_stored_secrets(state: &AppState, profile: &ConnectionProfile, secrets: &SecretRegistry) {
    if let Ok(password) = state.get_password(profile) {
        secrets.record_optional(password.as_ref());
    }
    if let Ok(params) = state.prepare_connect_profile_with_secrets(profile.id, None, None) {
        secrets.record_optional(params.ssh_secret.as_ref());
        secrets.record_optional(
            params
                .proxy
                .as_ref()
                .and_then(|proxy| proxy.secret.as_ref()),
        );
    }
}

/// Driver and hook messages come from outside DBFlux: remove every secret the
/// connect resolved in case one echoes it back.
fn scrub(error: HeadlessError, secrets: &SecretRegistry) -> HeadlessError {
    match error {
        HeadlessError::Connect(message) => HeadlessError::Connect(secrets.scrub(&message)),
        HeadlessError::HookAborted(message) => HeadlessError::HookAborted(secrets.scrub(&message)),
        HeadlessError::Prepare(message) => HeadlessError::Prepare(secrets.scrub(&message)),
        other => other,
    }
}

/// Sorts a pipeline failure by stage: value resolution is the profile's
/// configuration, and an SSH key that needs a passphrase is a prompt, exactly
/// as on the direct path. Every other stage ran against a server or provider.
pub(super) fn classify_pipeline_error(error: dbflux_core::PipelineError) -> HeadlessError {
    let message = error.to_string();
    match error.stage.as_str() {
        "value_resolution" => HeadlessError::Prepare(message),
        "access" if dbflux_ssh::is_passphrase_required_error_str(&error.source.to_string()) => {
            HeadlessError::PromptRequired(PromptKind::SshPassphrase)
        }
        _ => HeadlessError::Connect(message),
    }
}
