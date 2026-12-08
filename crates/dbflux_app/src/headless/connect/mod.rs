//! Non-interactive connect: the orchestration the sidebar runs on the GPUI
//! foreground, re-expressed over the UI-free pieces of `AppState`.

mod audit;
mod direct;
mod hooks;
mod pipeline;

use std::sync::Arc;

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{Connection, ConnectionProfile, SchemaSnapshot, WritePrivilege};
use uuid::Uuid;

use super::{HeadlessError, PromptKind};
use crate::AppState;

/// What the caller supplies in place of the prompts the GUI would show.
#[derive(Default)]
pub struct HeadlessConnectOptions {
    /// Password for a profile that does not save one. Used for this connect
    /// and its live session only; never persisted.
    pub password: Option<SecretString>,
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

    let attempt = if state.profile_uses_connect_pipeline(&profile) {
        pipeline::connect_via_pipeline(state, profile_id, password.clone())
    } else {
        direct::connect_directly(state, profile_id, password.clone())
    };

    let connected = match attempt {
        Ok(connected) => connected,
        Err(error) => {
            let error = scrub(error, password.as_ref());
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

/// Driver and hook messages come from outside DBFlux: remove the password the
/// caller supplied in case one echoes it back.
fn scrub(error: HeadlessError, password: Option<&SecretString>) -> HeadlessError {
    let Some(password) = password.map(ExposeSecret::expose_secret) else {
        return error;
    };
    if password.is_empty() {
        return error;
    }
    let clean = |message: String| message.replace(password, "[redacted]");

    match error {
        HeadlessError::Connect(message) => HeadlessError::Connect(clean(message)),
        HeadlessError::HookAborted(message) => HeadlessError::HookAborted(clean(message)),
        HeadlessError::Prepare(message) => HeadlessError::Prepare(clean(message)),
        other => other,
    }
}
