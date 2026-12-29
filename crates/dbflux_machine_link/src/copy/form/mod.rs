//! The settings of the connection form, as `update_profile`, `test_profile`
//! and `copy_profile` carry them: a copy's rules, except that what the machine
//! already has and the form hands back unchanged is not judged again.

use dbflux_ipc::daemon_socket::{CarriedAuthProfile, OperatorSecret, ProfileUpdate};

use super::{
    CopyBuildError, CopySecrets, CopySource, ReferenceKind, Refusal, SSH_SECRET_FIELD, compose,
};

/// What the machine has and the form hands back as it read it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeptOnMachine {
    /// The fields whose value reference the machine set.
    pub value_refs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FormBuildError {
    /// What cannot cross the link; nothing is sent.
    Refused(Vec<Refusal>),
    Build(CopyBuildError),
}

/// Refusals the machine gives itself: the copy dialog's words for them speak
/// of copying.
fn left_to_the_machine(refusal: &Refusal) -> bool {
    refusal.kind == ReferenceKind::ClearProxyLogin
        || (refusal.kind == ReferenceKind::AuthProfile && refusal.field == "auth")
}

impl KeptOnMachine {
    fn covers(&self, refusal: &Refusal) -> bool {
        self.value_refs.contains(&refusal.field)
    }
}

/// `source` under `name`, which may be empty for a test. `secrets` holds only
/// the values that replace or add one; `source.has_*` says which to send.
pub fn build_form_settings(
    source: &CopySource,
    name: &str,
    secrets: CopySecrets,
    auth: Option<CarriedAuthProfile>,
    kept: &KeptOnMachine,
) -> Result<ProfileUpdate, FormBuildError> {
    let preview = match &auth {
        Some(auth) => source.preview_with_auth_profile(auth),
        None => source.preview(),
    };
    let refusals: Vec<Refusal> = preview
        .refusals
        .into_iter()
        .filter(|refusal| !left_to_the_machine(refusal) && !kept.covers(refusal))
        .collect();
    if !refusals.is_empty() {
        return Err(FormBuildError::Refused(refusals));
    }

    // A copy sends the secret of a saved tunnel only; the form also holds the
    // one of an inline tunnel.
    let inline_secret = (source.ssh_tunnel.is_none()
        && source.profile.config.ssh_tunnel().is_some())
    .then(|| secrets.ssh_secret.clone())
    .flatten();

    let mut settings =
        compose(source, name.trim(), secrets, auth).map_err(FormBuildError::Build)?;
    if let Some(value) = inline_secret {
        settings.secrets.push(OperatorSecret {
            field: SSH_SECRET_FIELD.to_string(),
            value,
        });
    }

    Ok(settings)
}

#[cfg(test)]
mod tests;
