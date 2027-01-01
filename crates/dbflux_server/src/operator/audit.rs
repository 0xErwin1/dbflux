//! The operator channel's audit rows (C11).
//!
//! Every state-changing operator action writes one row naming the operator's
//! kernel-attested uid: a copied profile, an approved or rejected execution, an
//! unlock (or a refused one, with the count), and every statement executed
//! through the channel. Approvals and rejections are recorded by the runtime
//! itself — the operator passes its uid as the approver — so this module owns
//! the rows only the operator channel can write.
//!
//! Delivery is best-effort, by design: the channel attempts every row within
//! [`AUDIT_WRITE_BOUND`] and logs the ones it cannot write, but an action's
//! outcome is reported to the operator whether or not its row landed. The
//! storage layer gives up on a locked database after [`AUDIT_WRITE_DEADLINE`],
//! before the bound, so a write held up by a locked database does not commit after
//! the bound passed; one held up before it reached the database still might.
//! The runtime's own
//! approval and rejection rows are the exception — they are part of the
//! decision itself, not this channel's accounting.
//!
//! The refusal allowance is the operator socket's twin of the agent socket's:
//! a peer that retries in a loop writes a bounded number of rows per window,
//! and the suppressed rest is reported as one aggregated row when the window
//! closes.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

#[cfg(feature = "aws")]
use dbflux_core::AuthProfile;
use dbflux_core::ConnectionProfile;
use dbflux_core::observability::actions;
use dbflux_core::observability::types::{EventCategory, EventOutcome, EventRecord, EventSeverity};
use dbflux_core::observability::{AuditContext, EventOrigin, EventSink};
#[cfg(feature = "aws")]
use dbflux_ipc::daemon_socket::SsoLoginOutcome;
use dbflux_ipc::daemon_socket::error_code;
use dbflux_mcp_server::state::ServerState;

/// Rows one uid may write per window for one refusal reason.
pub(crate) const REFUSAL_AUDIT_ROWS_PER_WINDOW: usize = 5;
/// How long an allowance lasts.
pub(crate) const REFUSAL_AUDIT_WINDOW: Duration = Duration::from_secs(60);

/// How long the operator channel waits for one audit row to be written.
pub(crate) const AUDIT_WRITE_BOUND: Duration = Duration::from_secs(6);

/// How long the storage layer retries a locked database for one audit row. It
/// is shorter than [`AUDIT_WRITE_BOUND`], so a row is either committed before
/// the bound or abandoned before it: a copy, approval or unlock reported as
/// not done never gets its row afterwards.
pub(crate) const AUDIT_WRITE_DEADLINE: Duration = Duration::from_secs(4);

/// The actor id an operator's kernel-attested uid becomes in the audit trail.
pub(crate) fn operator_actor(uid: u32) -> String {
    format!("operator-uid-{uid}")
}

/// Writes one event through the daemon's audit sink, off the async task and
/// bounded (C11).
///
/// `record` reaches a blocking mutex and a SQLite `INSERT`, which under
/// contention waits for the lock up to [`AUDIT_WRITE_DEADLINE`]; inline it would
/// block the executor thread the accept loop and the connection tasks share.
/// The bound covers acquiring the runtime's read lock and the write itself, so
/// a stalled runtime writer cannot hold a caller past it. A row that cannot
/// be written is logged, never fatal: the channel's work already happened.
pub(crate) async fn write(state: &ServerState, event: EventRecord, failure: &'static str) {
    if let Err(reason) = write_bounded(state, event).await {
        log::warn!("{failure}: {reason}");
    }
}

/// Writes one event the action it records cannot stand without (C11): copy,
/// approve, reject and unlock. `Err` names the action and why the row was not
/// written, and the caller reports its action as failed — undoing it where
/// it changed state.
///
/// A write that times out may still commit a moment later, so the failure
/// says so: the operator learns the action did not stand, and a row that
/// lands anyway can only over-report.
pub(crate) async fn write_required(
    state: &ServerState,
    event: EventRecord,
    action: &str,
) -> Result<(), String> {
    write_bounded(state, event).await.map_err(|reason| {
        format!("{action} was not carried out because its audit row could not be written: {reason}")
    })
}

/// Writes the row of an action that has already run (a statement or a driver
/// request), whose reply carries its result. `Some` is the notice that goes
/// into the reply next to that result (`audit_unavailable`): the action stood,
/// and the operator is told it is not in the audit trail. The failure is also
/// logged, as every row the channel cannot write is.
pub(crate) async fn write_after_effect(
    state: &ServerState,
    event: EventRecord,
    action: &str,
) -> Option<String> {
    match write_bounded(state, event).await {
        Ok(()) => None,
        Err(reason) => {
            log::warn!("unable to record {action}: {reason}");
            Some(format!(
                "{action} ran, but its audit row could not be written: {reason}; it is not in \
                 the audit trail"
            ))
        }
    }
}

/// One bounded write through the daemon's audit sink, off the async task.
async fn write_bounded(state: &ServerState, event: EventRecord) -> Result<(), String> {
    let written = tokio::time::timeout(AUDIT_WRITE_BOUND, async {
        let sink: Arc<dyn EventSink> = {
            let runtime = state.runtime.read().await;
            Arc::new(
                runtime
                    .audit_service()
                    .with_write_deadline(AUDIT_WRITE_DEADLINE),
            )
        };
        tokio::task::spawn_blocking(move || sink.record(event)).await
    })
    .await;
    match written {
        Ok(Ok(Ok(_record))) => Ok(()),
        Ok(Ok(Err(error))) => Err(error.to_string()),
        Ok(Err(join_error)) => Err(format!("the write did not finish cleanly ({join_error})")),
        Err(_) => Err(format!(
            "the write did not finish within {}ms and may still commit",
            AUDIT_WRITE_BOUND.as_millis()
        )),
    }
}

/// What happened when one statement ran, for its audit row (C11).
pub(crate) struct StatementOutcome<'a> {
    pub classification: &'a str,
    pub environment: &'a str,
    /// What typed confirmation did for the statement: `not_required`,
    /// `confirmed`, `challenge_issued` or `refused:<why>`.
    pub confirmation: &'a str,
    pub outcome: EventOutcome,
    pub error_code: Option<&'a str>,
    pub error_message: Option<&'a str>,
    /// The kind of a request of the driver tunnel that is not a statement
    /// (`kv_set_key`, `update_row`, …); `None` for a statement.
    pub driver_request: Option<&'a str>,
    /// What the request acts on, when the channel knows it.
    pub target: Option<&'a AuditTarget>,
}

/// What a request acts on: names only, never content or a presigned URL.
#[derive(Debug, Clone)]
pub(crate) struct AuditTarget {
    /// How the summary names it, such as `s3://bucket/key`.
    pub resource: String,
    /// The same as fields of the row's details; a JSON object.
    pub details: serde_json::Value,
}

/// One statement an operator executed through the channel, succeeded or
/// refused: the row names the uid, the profile and the classification the
/// rules were checked at. The statement's text is deliberately absent — the
/// desktop sent it, and the audit trail does not need it (C11).
pub(crate) fn statement_event(
    uid: u32,
    profile: &ConnectionProfile,
    facts: StatementOutcome<'_>,
) -> EventRecord {
    let profile_id = profile.id.to_string();
    let mut event = EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        if facts.outcome == EventOutcome::Success {
            EventSeverity::Info
        } else {
            EventSeverity::Warn
        },
        EventCategory::Query,
        facts.outcome,
    )
    // No `actions::` constant exists for the operator channel and the catalog
    // lives in `dbflux_core`, outside this crate's change; the name is written
    // here, as the daemon's own rows do for their actions.
    .with_action(if facts.driver_request.is_some() {
        "operator_driver_request"
    } else {
        "operator_execute_statement"
    })
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("connection_profile", &profile_id)
    .with_summary(format!(
        "Operator uid {uid} ran {} on profile '{}' ({profile_id}) classified {} under \
         environment decision {} (confirmation: {})",
        match (facts.driver_request, facts.target) {
            (Some(kind), Some(target)) => {
                format!("the driver request '{kind}' on {}", target.resource)
            }
            (Some(kind), None) => format!("the driver request '{kind}'"),
            (None, _) => "a statement".to_string(),
        },
        profile.name,
        facts.classification,
        facts.environment,
        facts.confirmation
    ))
    .with_details_json({
        let mut details = serde_json::json!({
            "profile_id": profile_id,
            "classification": facts.classification,
            "environment": facts.environment,
            "confirmation": facts.confirmation,
        });
        if let (Some(kind), Some(object)) = (facts.driver_request, details.as_object_mut()) {
            object.insert("request_kind".to_string(), serde_json::json!(kind));
        }
        if let (Some(target), Some(object)) = (facts.target, details.as_object_mut()) {
            object.insert("target".to_string(), target.details.clone());
        }
        details.to_string()
    });
    // A Query row is only valid with its connection context; without it the
    // sink's validation drops the event silently.
    AuditContext::new()
        .with_origin(EventOrigin::local())
        .with_connection(
            profile_id,
            profile.config.database().unwrap_or_default(),
            profile.driver_id(),
        )
        .apply_to(&mut event);
    if let Some(code) = facts.error_code {
        // A driver's failure text can quote the statement it failed on — the
        // token a syntax error names, the value a cast refused — so it never
        // reaches the row for an execution failure: the operator got it in
        // the reply, and the audit trail does not need the statement's text
        // (C11). The channel's own refusal messages are its own words and
        // stay.
        let message = if code == error_code::EXECUTION_FAILED {
            "the statement failed; the driver's message was sent to the operator, not the \
             audit trail"
        } else {
            facts.error_message.unwrap_or("the statement was refused")
        };
        event = event.with_error(code, message);
    }
    event
}

/// One operator asking to copy a profile, written before anything of the copy
/// is. It names ids and the auth profile only: no address, account or
/// credential.
pub(crate) fn copy_requested_event(
    uid: u32,
    source_profile_id: &str,
    new_profile_id: &str,
    auth_profile: Option<&str>,
) -> EventRecord {
    let auth_note = auth_profile
        .map(|name| format!(" with AWS auth profile '{name}'"))
        .unwrap_or_default();
    EventRecord::config(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Info,
        EventOutcome::Success,
        format!(
            "Operator uid {uid} asked to copy profile {source_profile_id} from the desktop as \
             {new_profile_id}{auth_note}"
        ),
        "connection_profile",
        new_profile_id,
    )
    .with_action("operator_copy_profile_requested")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_details_json(
        serde_json::json!({
            "source_profile_id": source_profile_id,
            "new_profile_id": new_profile_id,
        })
        .to_string(),
    )
}

/// One profile copied from the desktop by an operator.
pub(crate) fn copy_event(
    uid: u32,
    source_profile_id: &str,
    new_profile_id: &str,
    name: &str,
    entries: usize,
    not_durable: Option<&str>,
    auth_profile: Option<(&str, bool)>,
) -> EventRecord {
    let auth_note = match auth_profile {
        None => String::new(),
        Some((name, true)) => format!("; added AWS auth profile '{name}' to this user's config"),
        Some((name, false)) => format!("; reused AWS auth profile '{name}'"),
    };
    let severity = if not_durable.is_some() {
        EventSeverity::Warn
    } else {
        EventSeverity::Info
    };
    let durability_note = if not_durable.is_some() {
        "; the store's directory could not be synced, so the copy is not durable"
    } else {
        ""
    };
    EventRecord::config(
        chrono::Utc::now().timestamp_millis(),
        severity,
        EventOutcome::Success,
        format!(
            "Operator uid {uid} copied profile '{name}' ({source_profile_id}) from the desktop \
             as {new_profile_id}, with {entries} secret(s) written into the encrypted store\
             {durability_note}{auth_note}"
        ),
        "connection_profile",
        new_profile_id,
    )
    .with_action("operator_copy_profile")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_details_json(
        serde_json::json!({
            "source_profile_id": source_profile_id,
            "new_profile_id": new_profile_id,
            "secrets_written": entries,
            "durable": not_durable.is_none(),
        })
        .to_string(),
    )
}

/// One refused copy: the normalization or the batch validation refused the
/// profile as it stood, with the channel code the refusal answers with.
///
/// `new_profile_id` is the id its request row names, for a copy that failed
/// after that row was written.
pub(crate) fn copy_refused_event(
    uid: u32,
    source_profile_id: &str,
    new_profile_id: Option<&str>,
    code: &str,
    reason: &str,
) -> EventRecord {
    EventRecord::config(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Warn,
        EventOutcome::Failure,
        format!(
            "Operator uid {uid} tried to copy profile {source_profile_id} and the daemon refused \
             it: {reason}"
        ),
        "connection_profile",
        new_profile_id.unwrap_or(source_profile_id),
    )
    .with_action("operator_copy_profile")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_details_json(
        serde_json::json!({
            "source_profile_id": source_profile_id,
            "new_profile_id": new_profile_id,
        })
        .to_string(),
    )
    .with_error(code, "the copied profile was refused")
}

/// A copy that failed and whose rollback could not remove everything: secret
/// entries may remain under `new_profile_id`.
pub(crate) fn copy_rollback_failed_event(
    uid: u32,
    source_profile_id: &str,
    new_profile_id: &str,
    reason: &str,
    cleanup_failures: &[String],
) -> EventRecord {
    EventRecord::config(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Error,
        EventOutcome::Failure,
        format!(
            "Operator uid {uid} tried to copy profile {source_profile_id} as {new_profile_id}; the \
             copy failed ({reason}) and its rollback could not remove everything written for it: {}",
            cleanup_failures.join("; ")
        ),
        "connection_profile",
        new_profile_id,
    )
    .with_action("operator_copy_profile")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_error(
        "copy_rollback_failed",
        "the failed copy left something behind",
    )
}

/// One read of a pending execution's detail: its redacted plan and a sample of
/// the rows it would touch. The row names what was read and how much came
/// back, never a value of it.
pub(crate) fn approval_detail_event(
    uid: u32,
    execution: &dbflux_approval::PendingExecution,
    detail: &dbflux_ipc::daemon_socket::ApprovalDetail,
) -> EventRecord {
    use dbflux_ipc::daemon_socket::{RowEstimate, RowSample};

    let (sample, sample_rows) = match &detail.sample {
        RowSample::Available { rows, .. } => ("available", rows.len()),
        RowSample::Unavailable { .. } => ("unavailable", 0),
    };
    let estimate = match &detail.estimate {
        RowEstimate::Available { .. } => "available",
        RowEstimate::Unavailable { .. } => "unavailable",
    };
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Info,
        EventCategory::Governance,
        EventOutcome::Success,
    )
    .with_action("operator_approval_detail_read")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("pending_execution", execution.id.to_string())
    .with_summary(format!(
        "Operator uid {uid} read the detail of pending execution {} ({} on connection {})",
        execution.id, execution.plan.tool_id, execution.plan.connection_id
    ))
    .with_details_json(
        serde_json::json!({
            "tool_id": execution.plan.tool_id,
            "connection_id": execution.plan.connection_id,
            "requested_by": execution.plan.actor_id,
            "estimate": estimate,
            "sample": sample,
            "sample_rows": sample_rows,
        })
        .to_string(),
    )
}

#[cfg(feature = "aws")]
/// One operator asking to sign the daemon's user in to an SSO session, written
/// before anything is started. Neither row of a login carries its URL or code.
pub(crate) fn sso_login_requested_event(uid: u32, profile: &AuthProfile) -> EventRecord {
    sso_login_event(
        uid,
        profile,
        "operator_sso_login_requested",
        EventOutcome::Success,
        format!(
            "Operator uid {uid} asked to sign in to AWS SSO with auth profile '{}'",
            profile.name
        ),
    )
}

#[cfg(feature = "aws")]
/// How a login ended.
pub(crate) fn sso_login_result_event(
    uid: u32,
    profile: &AuthProfile,
    outcome: &SsoLoginOutcome,
) -> EventRecord {
    let ended = match outcome {
        SsoLoginOutcome::SignedIn => "signed in".to_string(),
        SsoLoginOutcome::Denied => "was denied".to_string(),
        SsoLoginOutcome::Expired => "expired".to_string(),
        SsoLoginOutcome::Cancelled => "was cancelled".to_string(),
        SsoLoginOutcome::Failed { reason } => format!("failed: {reason}"),
        SsoLoginOutcome::Unknown => "ended".to_string(),
    };
    let result = if *outcome == SsoLoginOutcome::SignedIn {
        EventOutcome::Success
    } else {
        EventOutcome::Failure
    };
    sso_login_event(
        uid,
        profile,
        "operator_sso_login_result",
        result,
        format!(
            "The AWS SSO login of operator uid {uid} with auth profile '{}' {ended}",
            profile.name
        ),
    )
}

#[cfg(feature = "aws")]
fn sso_login_event(
    uid: u32,
    profile: &AuthProfile,
    action: &'static str,
    outcome: EventOutcome,
    summary: String,
) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        if outcome == EventOutcome::Success {
            EventSeverity::Info
        } else {
            EventSeverity::Warn
        },
        EventCategory::System,
        outcome,
    )
    .with_action(action)
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("auth_profile", profile.id.to_string())
    .with_summary(summary)
}

/// One successful unlock of the encrypted store by an operator (C9').
pub(crate) fn unlock_event(uid: u32, store_path: &std::path::Path) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Info,
        EventCategory::System,
        EventOutcome::Success,
    )
    .with_action("operator_store_unlocked")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("secret_store", store_path.display().to_string())
    .with_summary(format!(
        "Operator uid {uid} unlocked the encrypted secret store with the passphrase"
    ))
}

/// One passphrase verified against a store that was already unlocked: nothing
/// changed, and the check is still an operator action worth a row.
pub(crate) fn unlock_verified_event(uid: u32, store_path: &std::path::Path) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Info,
        EventCategory::System,
        EventOutcome::Success,
    )
    .with_action("operator_store_unlock_verified")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("secret_store", store_path.display().to_string())
    .with_summary(format!(
        "Operator uid {uid} verified the passphrase of the already unlocked encrypted secret \
         store"
    ))
}

/// One unlock attempt refused before it was checked, because its uid is
/// waiting out a backoff.
pub(crate) fn unlock_throttled_event(
    uid: u32,
    store_path: &std::path::Path,
    wait: Duration,
) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Warn,
        EventCategory::System,
        EventOutcome::Failure,
    )
    .with_action("operator_store_unlock_throttled")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("secret_store", store_path.display().to_string())
    .with_summary(format!(
        "Operator uid {uid} tried to unlock the encrypted secret store during a backoff of \
         {} s after repeated wrong passphrases; the attempt was not checked",
        wait.as_secs().max(1)
    ))
    .with_error(
        "unlock_throttled",
        "the unlock attempt came before its backoff ended",
    )
}

/// One refused unlock, with how many consecutive refusals preceded it.
pub(crate) fn unlock_refused_event(
    uid: u32,
    store_path: &std::path::Path,
    consecutive_refusals: u32,
) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Warn,
        EventCategory::System,
        EventOutcome::Failure,
    )
    .with_action("operator_store_unlock_refused")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("secret_store", store_path.display().to_string())
    .with_summary(format!(
        "Operator uid {uid} tried to unlock the encrypted secret store with a wrong \
         passphrase (refusal {consecutive_refusals} in a row); the store stays locked"
    ))
    .with_details_json(
        serde_json::json!({ "consecutive_refusals": consecutive_refusals }).to_string(),
    )
    .with_error(
        "wrong_passphrase",
        "the passphrase did not unlock the store",
    )
}

/// One `agent_session` request: a switched link or a refusal. The identity is
/// the operator uid plus the bounded client that was named, never a long or
/// unsafe client string.
pub(crate) fn agent_session_event(
    uid: u32,
    connection_id: u64,
    client: &str,
    usable_client: bool,
    outcome: EventOutcome,
    error_code: Option<&'static str>,
    reason: &'static str,
) -> EventRecord {
    let safe_client = super::dispatch::sanitize_for_log(client);
    let shown_client = if safe_client.is_empty() {
        "<empty>".to_string()
    } else {
        safe_client
    };
    let actor = if usable_client {
        dbflux_mcp::server::request_context::operator_link_actor(uid, client)
    } else {
        operator_actor(uid)
    };
    let severity = if outcome == EventOutcome::Success {
        EventSeverity::Info
    } else {
        EventSeverity::Warn
    };
    let mut event = EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        severity,
        EventCategory::Governance,
        outcome,
    )
    .with_action("operator_agent_session")
    .with_origin(EventOrigin::local())
    .with_actor_id(actor)
    .with_object_ref("operator_connection", connection_id.to_string())
    .with_summary(match outcome {
        EventOutcome::Success => format!(
            "Operator uid {uid} started an agent session for client '{shown_client}' via the \
             operator link on connection {connection_id}"
        ),
        _ => format!(
            "Operator uid {uid} refused an agent_session for client '{shown_client}' via the \
             operator link on connection {connection_id} ({reason})"
        ),
    })
    .with_details_json(
        serde_json::json!({
            "reason": reason,
            "operator_uid": uid,
            "client": shown_client,
            "via": "operator_link",
            "origin": "operator_link",
            "connection_id": connection_id,
        })
        .to_string(),
    );
    if let Some(code) = error_code {
        event = event.with_error(code, reason);
    }
    event
}

/// One frame that broke the operator protocol and ended its connection: a
/// replayed or skipped sequence, another session's nonce or none, a second
/// hello, a frame that is not a request. The row names the uid, the connection
/// and the rule, never the frame: a forged nonce is an attacker's data.
pub(crate) fn protocol_violation_event(
    uid: u32,
    connection_id: u64,
    reason: &'static str,
    detail: &str,
) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Warn,
        EventCategory::System,
        EventOutcome::Failure,
    )
    .with_action("operator_protocol_violation")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("operator_connection", connection_id.to_string())
    .with_summary(format!(
        "Operator uid {uid} broke the operator protocol on connection {connection_id} \
         ({reason}); the daemon refused the frame and closed the connection"
    ))
    .with_details_json(
        serde_json::json!({
            "reason": reason,
            "connection_id": connection_id,
            "detail": detail,
        })
        .to_string(),
    )
    .with_error(
        error_code::PROTOCOL_VIOLATION,
        "the frame broke the protocol",
    )
}

/// The aggregated row that reports protocol violations an earlier window did
/// not write a row for.
pub(crate) fn suppressed_violation_event(
    uid: u32,
    reason: &'static str,
    closed: &RefusalWindowClosed,
) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Warn,
        EventCategory::System,
        EventOutcome::Failure,
    )
    .with_action("operator_protocol_violation")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("operator_connection", "suppressed")
    .with_summary(format!(
        "Suppressed {} further operator protocol violations ({reason}) from uid {uid} between \
         {} and {}",
        closed.suppressed,
        window_timestamp(closed.opened_at),
        window_timestamp(closed.closed_at)
    ))
    .with_details_json(
        serde_json::json!({
            "reason": reason,
            "suppressed": closed.suppressed,
        })
        .to_string(),
    )
    .with_error(
        error_code::PROTOCOL_VIOLATION,
        "the frames broke the protocol",
    )
}

/// One peer the operator socket's uid allowlist refused (C2', C10').
pub(crate) fn peer_refusal_event(
    uid: u32,
    socket_path: &std::path::Path,
    error_code: &'static str,
    summary: String,
) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Warn,
        EventCategory::Mcp,
        EventOutcome::Failure,
    )
    .with_typed_action(actions::MCP_AUTHORIZE)
    .with_origin(EventOrigin::mcp())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("operator_socket", socket_path.display().to_string())
    .with_summary(summary)
    .with_details_json(
        serde_json::json!({
            "reason": error_code,
            "peer_uid": uid,
            "socket_path": socket_path.display().to_string(),
        })
        .to_string(),
    )
    .with_error(error_code, "the operator connection was refused")
}

/// The aggregated row that reports refusals an earlier window suppressed.
pub(crate) fn suppressed_refusal_event(
    uid: u32,
    socket_path: &std::path::Path,
    reason: &'static str,
    closed: &RefusalWindowClosed,
) -> EventRecord {
    peer_refusal_event(
        uid,
        socket_path,
        reason,
        format!(
            "Suppressed {} further operator connection refusals from uid {uid} on {} \
             between {} and {}",
            closed.suppressed,
            socket_path.display(),
            window_timestamp(closed.opened_at),
            window_timestamp(closed.closed_at)
        ),
    )
}

fn window_timestamp(at: SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(at).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// What to write for one refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RefusalRecord {
    /// Write this refusal's own row.
    Row,
    /// Past the allowance: only count it.
    Suppressed,
    /// The previous window closed with suppressed refusals; write one
    /// aggregated row for them, then this refusal's own row.
    RowAndSuppressed(RefusalWindowClosed),
}

/// A window the audit stopped writing refusal rows for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RefusalWindowClosed {
    pub suppressed: usize,
    pub opened_at: SystemTime,
    pub closed_at: SystemTime,
}

/// Suppressed refusals still unsaid when the accept loop stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SuppressedRefusals {
    pub uid: u32,
    pub reason: &'static str,
    pub closed: RefusalWindowClosed,
}

/// The refusal audit's per-uid, per-reason allowance: bounded rows per window,
/// counted past the allowance, reported when the window closes (C11).
#[derive(Debug)]
pub(crate) struct RefusalAudit {
    max_rows: usize,
    window: Duration,
    pub(super) windows: HashMap<(u32, &'static str), RefusalWindow>,
}

#[derive(Debug)]
pub(super) struct RefusalWindow {
    opened: std::time::Instant,
    opened_at: SystemTime,
    rows: usize,
    suppressed: usize,
}

impl RefusalAudit {
    pub(crate) fn new(max_rows: usize, window: Duration) -> Self {
        Self {
            max_rows,
            window,
            windows: HashMap::new(),
        }
    }

    /// The allowance the operator socket runs with.
    pub(crate) fn production() -> Self {
        Self::new(REFUSAL_AUDIT_ROWS_PER_WINDOW, REFUSAL_AUDIT_WINDOW)
    }

    /// Decides what to write for one refusal of `uid` for `reason` at `now`.
    pub(crate) fn decide(
        &mut self,
        uid: u32,
        reason: &'static str,
        now: std::time::Instant,
    ) -> RefusalRecord {
        let max_rows = self.max_rows;
        let window = self.window;
        let entry = self
            .windows
            .entry((uid, reason))
            .or_insert_with(|| RefusalWindow {
                opened: now,
                opened_at: SystemTime::now(),
                rows: 0,
                suppressed: 0,
            });

        if now >= entry.opened + window {
            let suppressed = entry.suppressed;
            let closed = RefusalWindowClosed {
                suppressed,
                opened_at: entry.opened_at,
                closed_at: entry.opened_at + now.duration_since(entry.opened),
            };
            entry.opened = now;
            entry.opened_at = SystemTime::now();
            entry.rows = 1;
            entry.suppressed = 0;
            return if suppressed > 0 {
                RefusalRecord::RowAndSuppressed(closed)
            } else {
                RefusalRecord::Row
            };
        }

        if entry.rows < max_rows {
            entry.rows += 1;
            RefusalRecord::Row
        } else {
            entry.suppressed += 1;
            RefusalRecord::Suppressed
        }
    }

    /// The windows that closed with suppressed refusals still unsaid, for the
    /// flush the accept loop runs when it stops. Every window is evicted once
    /// its aggregate is reported: the flush is the registry's end, and a peer
    /// that never returned must not keep its entry — and the next scan's work
    /// — alive past it.
    pub(crate) fn flush(&mut self) -> Vec<SuppressedRefusals> {
        let now = std::time::Instant::now();
        let mut pending = Vec::new();
        for ((uid, reason), window) in self.windows.iter_mut() {
            if window.suppressed == 0 {
                continue;
            }
            let closed = RefusalWindowClosed {
                suppressed: window.suppressed,
                opened_at: window.opened_at,
                closed_at: window.opened_at + now.duration_since(window.opened),
            };
            window.suppressed = 0;
            pending.push(SuppressedRefusals {
                uid: *uid,
                reason,
                closed,
            });
        }
        self.windows.clear();
        pending
    }
}
