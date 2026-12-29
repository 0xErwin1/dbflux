//! The audit rows of the profile administration: who removed a connection or
//! replaced one of its credentials, when, and on whose behalf. A row names the
//! operator's kernel-attested uid, the connection and the kind; it never
//! carries a credential value, its length, or any text of it.

use dbflux_core::ConnectionProfile;
use dbflux_core::observability::EventOrigin;
use dbflux_core::observability::types::{EventOutcome, EventRecord, EventSeverity};
use dbflux_ipc::daemon_socket::SecretKind;

use crate::operator::audit::operator_actor;

fn base(
    uid: u32,
    action: &str,
    outcome: EventOutcome,
    profile_id: &str,
    summary: String,
) -> EventRecord {
    EventRecord::config(
        chrono::Utc::now().timestamp_millis(),
        if outcome == EventOutcome::Success {
            EventSeverity::Info
        } else {
            EventSeverity::Warn
        },
        outcome,
        summary,
        "connection_profile",
        profile_id,
    )
    .with_action(action)
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
}

/// A connection removed from the machine, written before anything is deleted.
pub(super) fn removal_event(
    uid: u32,
    profile: &ConnectionProfile,
    agents_bound: &[String],
    confirmed_by_typing: bool,
) -> EventRecord {
    let profile_id = profile.id.to_string();
    base(
        uid,
        "operator_remove_profile",
        EventOutcome::Success,
        &profile_id,
        format!(
            "Operator uid {uid} removed profile '{}' ({profile_id}) with the credentials stored \
                 for it; {} agent(s) are still bound to it by policy",
            profile.name,
            agents_bound.len()
        ),
    )
    .with_details_json(
        serde_json::json!({
            "profile_id": profile_id,
            "name": profile.name,
            "environment": profile.environment.map(|environment| environment.as_str()),
            "agents_bound": agents_bound,
            "typed_confirmation": confirmed_by_typing,
        })
        .to_string(),
    )
}

/// A removal the daemon refused, with the reason code.
pub(super) fn removal_refused_event(
    uid: u32,
    profile: &ConnectionProfile,
    code: &str,
    detail: &str,
) -> EventRecord {
    let profile_id = profile.id.to_string();
    base(
        uid,
        "operator_remove_profile",
        EventOutcome::Failure,
        &profile_id,
        format!(
            "Operator uid {uid} tried to remove profile '{}' ({profile_id}) and the daemon \
                 refused it: {detail}",
            profile.name
        ),
    )
    .with_error(code, "the removal was refused")
}

/// What is left behind when the removal's second half failed: the profile is
/// gone and its stored credentials may remain.
pub(super) fn removal_leftover_event(
    uid: u32,
    profile_id: &str,
    name: &str,
    reason: &str,
) -> EventRecord {
    base(
        uid,
        "operator_remove_profile",
        EventOutcome::Failure,
        profile_id,
        format!(
            "Operator uid {uid} removed profile '{name}' ({profile_id}) but the credentials \
                 stored for it could not all be removed ({reason}); remove them with `dbflux-server \
                 store remove`"
        ),
    )
    .with_error(
        "removal_incomplete",
        "stored credentials may remain for the removed profile",
    )
}

/// One credential replaced, written before the store is touched.
pub(super) fn replacement_event(
    uid: u32,
    profile: &ConnectionProfile,
    kind: SecretKind,
) -> EventRecord {
    let profile_id = profile.id.to_string();
    base(
        uid,
        "operator_replace_secret",
        EventOutcome::Success,
        &profile_id,
        format!(
            "Operator uid {uid} replaced the {} of profile '{}' ({profile_id})",
            kind.wire_name(),
            profile.name
        ),
    )
    .with_details_json(
        serde_json::json!({
            "profile_id": profile_id,
            "kind": kind.wire_name(),
        })
        .to_string(),
    )
}

/// A replacement the daemon refused, with the reason code.
pub(super) fn replacement_refused_event(
    uid: u32,
    profile_id: &str,
    kind: SecretKind,
    code: &str,
) -> EventRecord {
    base(
        uid,
        "operator_replace_secret",
        EventOutcome::Failure,
        profile_id,
        format!(
            "Operator uid {uid} tried to replace the {} of profile {profile_id} and the daemon \
                 refused it ({code})",
            kind.wire_name()
        ),
    )
    .with_error(code, "the replacement was refused")
}

/// The settings of a connection changed, written before anything is. It names
/// the fields and credentials that change and never a value of one.
pub(super) fn update_event(
    uid: u32,
    profile_id: &str,
    name: &str,
    fields: &[String],
    stored: &[&str],
    removed: &[String],
) -> EventRecord {
    base(
        uid,
        "operator_update_profile",
        EventOutcome::Success,
        profile_id,
        format!(
            "Operator uid {uid} updated profile '{name}' ({profile_id}): fields [{}], \
             credentials stored [{}], credentials removed [{}]",
            fields.join(", "),
            stored.join(", "),
            removed.join(", ")
        ),
    )
    .with_details_json(
        serde_json::json!({
            "profile_id": profile_id,
            "fields": fields,
            "stored": stored,
            "removed": removed,
        })
        .to_string(),
    )
}

/// An update that was refused or failed, with the names of the credentials it
/// sent and cleared.
pub(super) fn update_refused_event(
    uid: u32,
    profile_id: &str,
    code: &str,
    sent: &[String],
    cleared: &[String],
) -> EventRecord {
    base(
        uid,
        "operator_update_profile",
        EventOutcome::Failure,
        profile_id,
        format!(
            "Operator uid {uid} tried to update profile {profile_id} and the daemon refused it \
             ({code}); credentials sent [{}], cleared [{}]",
            sent.join(", "),
            cleared.join(", ")
        ),
    )
    .with_error(code, "the update was refused")
}

/// A connection test: of the connection `profile_id`, or of a new one with
/// `None`, and the code it failed with.
pub(super) fn test_event(
    uid: u32,
    profile_id: Option<&str>,
    name: &str,
    failure: Option<&str>,
) -> EventRecord {
    let what = match profile_id {
        Some(id) => format!("profile '{name}' ({id})"),
        None => format!("a new connection named '{name}'"),
    };
    let (outcome, ending) = match failure {
        None => (EventOutcome::Success, "it connected".to_string()),
        Some(code) => (EventOutcome::Failure, format!("it failed ({code})")),
    };
    let event = base(
        uid,
        "operator_test_profile",
        outcome,
        profile_id.unwrap_or("new"),
        format!("Operator uid {uid} tested {what}: {ending}"),
    );
    match failure {
        Some(code) => event.with_error(code, "the connection test failed"),
        None => event,
    }
}

/// What a failed update could not put back.
pub(super) fn update_incomplete_event(
    uid: u32,
    profile_id: &str,
    cleanup: &[String],
) -> EventRecord {
    base(
        uid,
        "operator_update_profile",
        EventOutcome::Failure,
        profile_id,
        format!(
            "Operator uid {uid} tried to update profile {profile_id}; the update failed and \
             could not be fully undone ({})",
            cleanup.join("; ")
        ),
    )
    .with_error(
        "update_incomplete",
        "the previous settings may not be whole",
    )
}
