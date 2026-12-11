//! The operator channel's audit rows (C11).
//!
//! Every state-changing operator action writes one row naming the operator's
//! kernel-attested uid: a copied profile, an approved or rejected execution, an
//! unlock (or a refused one, with the count), and every statement executed
//! through the channel. Approvals and rejections are recorded by the runtime
//! itself — the operator passes its uid as the approver — so this module owns
//! the rows only the operator channel can write.
//!
//! The refusal allowance is the operator socket's twin of the agent socket's:
//! a peer that retries in a loop writes a bounded number of rows per window,
//! and the suppressed rest is reported as one aggregated row when the window
//! closes.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use dbflux_core::ConnectionProfile;
use dbflux_core::observability::actions;
use dbflux_core::observability::types::{EventCategory, EventOutcome, EventRecord, EventSeverity};
use dbflux_core::observability::{AuditContext, EventOrigin, EventSink};
use dbflux_mcp_server::state::ServerState;

/// Rows one uid may write per window for one refusal reason.
pub(crate) const REFUSAL_AUDIT_ROWS_PER_WINDOW: usize = 5;
/// How long an allowance lasts.
pub(crate) const REFUSAL_AUDIT_WINDOW: Duration = Duration::from_secs(60);

/// How long the operator channel waits for one audit row to be written: the
/// storage layer's own busy timeout is five seconds, so a row that can be
/// written resolves within this bound.
pub(crate) const AUDIT_WRITE_BOUND: Duration = Duration::from_secs(6);

/// The actor id an operator's kernel-attested uid becomes in the audit trail.
pub(crate) fn operator_actor(uid: u32) -> String {
    format!("operator-uid-{uid}")
}

/// Writes one event through the daemon's audit sink, off the async task and
/// bounded (C11).
///
/// `record` reaches a blocking mutex and a SQLite `INSERT`, which under
/// contention waits out the storage layer's busy timeout; inline it would
/// block the executor thread the accept loop and the connection tasks share.
/// A row that cannot be written is logged, never fatal: the channel's work
/// already happened.
pub(crate) async fn write(state: &ServerState, event: EventRecord, failure: &'static str) {
    let sink: Arc<dyn EventSink> = {
        let runtime = state.runtime.read().await;
        Arc::new(runtime.audit_service().clone())
    };
    let written = tokio::time::timeout(
        AUDIT_WRITE_BOUND,
        tokio::task::spawn_blocking(move || sink.record(event)),
    )
    .await;
    match written {
        Ok(Ok(Ok(_record))) => {}
        Ok(Ok(Err(error))) => log::warn!("{failure}: {error}"),
        Ok(Err(join_error)) => {
            log::warn!("{failure}: the write did not finish cleanly ({join_error})")
        }
        Err(_) => log::warn!(
            "{failure}: the write did not finish within {}ms",
            AUDIT_WRITE_BOUND.as_millis()
        ),
    }
}

/// What happened when one statement ran, for its audit row (C11).
pub(crate) struct StatementOutcome<'a> {
    pub classification: &'a str,
    pub environment: &'a str,
    pub outcome: EventOutcome,
    pub error_code: Option<&'a str>,
    pub error_message: Option<&'a str>,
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
    .with_action("operator_execute_statement")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("connection_profile", &profile_id)
    .with_summary(format!(
        "Operator uid {uid} ran a statement on profile '{}' ({profile_id}) \
         classified {} under environment decision {}",
        profile.name, facts.classification, facts.environment
    ))
    .with_details_json(
        serde_json::json!({
            "profile_id": profile_id,
            "classification": facts.classification,
            "environment": facts.environment,
        })
        .to_string(),
    );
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
        event = event.with_error(
            code,
            facts.error_message.unwrap_or("the statement was refused"),
        );
    }
    event
}

/// One profile copied from the desktop by an operator.
pub(crate) fn copy_event(
    uid: u32,
    source_profile_id: &str,
    new_profile_id: &str,
    name: &str,
    entries: usize,
    bastion_key: bool,
) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Info,
        EventCategory::Config,
        EventOutcome::Success,
    )
    .with_action("operator_copy_profile")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("connection_profile", new_profile_id)
    .with_summary(format!(
        "Operator uid {uid} copied profile '{name}' ({source_profile_id}) from the desktop \
         as {new_profile_id}, with {entries} secret(s) written into the encrypted store"
    ))
    .with_details_json(
        serde_json::json!({
            "source_profile_id": source_profile_id,
            "new_profile_id": new_profile_id,
            "secrets_written": entries,
            "bastion_host_key": bastion_key,
        })
        .to_string(),
    )
}

/// One refused copy: the normalization refused the profile as it stood.
pub(crate) fn copy_refused_event(uid: u32, source_profile_id: &str, reason: &str) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Warn,
        EventCategory::Config,
        EventOutcome::Failure,
    )
    .with_action("operator_copy_profile")
    .with_origin(EventOrigin::local())
    .with_actor_id(operator_actor(uid))
    .with_object_ref("connection_profile", source_profile_id)
    .with_summary(format!(
        "Operator uid {uid} tried to copy profile {source_profile_id} and the daemon refused \
         it: {reason}"
    ))
    .with_error("forbidden_reference", "the copied profile was refused")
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
    windows: HashMap<(u32, &'static str), RefusalWindow>,
}

#[derive(Debug)]
struct RefusalWindow {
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
    /// flush the accept loop runs when it stops.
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
        pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_within_the_allowance_are_written() {
        let mut audit = RefusalAudit::new(2, Duration::from_secs(60));
        let now = std::time::Instant::now();

        assert_eq!(
            audit.decide(7, "peer_not_authorized", now),
            RefusalRecord::Row
        );
        assert_eq!(
            audit.decide(7, "peer_not_authorized", now),
            RefusalRecord::Row
        );
    }

    #[test]
    fn rows_past_the_allowance_are_counted_and_reported_on_the_next_window() {
        let mut audit = RefusalAudit::new(1, Duration::from_secs(60));
        let now = std::time::Instant::now();

        assert_eq!(
            audit.decide(7, "peer_not_authorized", now),
            RefusalRecord::Row
        );
        assert_eq!(
            audit.decide(7, "peer_not_authorized", now),
            RefusalRecord::Suppressed
        );
        assert_eq!(
            audit.decide(7, "peer_not_authorized", now),
            RefusalRecord::Suppressed
        );

        let later = now + Duration::from_secs(61);
        match audit.decide(7, "peer_not_authorized", later) {
            RefusalRecord::RowAndSuppressed(closed) => {
                assert_eq!(closed.suppressed, 2, "both suppressed refusals are said");
            }
            other => panic!("the next window reports what it suppressed: {other:?}"),
        }
    }

    #[test]
    fn the_reasons_are_counted_separately() {
        let mut audit = RefusalAudit::new(1, Duration::from_secs(60));
        let now = std::time::Instant::now();

        assert_eq!(
            audit.decide(7, "peer_not_authorized", now),
            RefusalRecord::Row
        );
        assert_eq!(
            audit.decide(7, "per_uid_connection_cap", now),
            RefusalRecord::Row
        );
    }

    #[test]
    fn the_flush_reports_what_windows_suppressed() {
        let mut audit = RefusalAudit::new(1, Duration::from_secs(60));
        let now = std::time::Instant::now();

        audit.decide(7, "peer_not_authorized", now);
        audit.decide(7, "peer_not_authorized", now);
        audit.decide(9, "peer_not_authorized", now);

        let pending = audit.flush();
        assert_eq!(pending.len(), 1, "only uid 7 suppressed a refusal");
        assert_eq!(pending[0].uid, 7);
        assert_eq!(pending[0].reason, "peer_not_authorized");
        assert_eq!(pending[0].closed.suppressed, 1);

        assert!(
            audit.flush().is_empty(),
            "a flushed window has nothing left to say"
        );
    }
}
