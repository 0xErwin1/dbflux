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
//! outcome is reported to the operator whether or not its row landed, and a
//! write that times out may still commit a moment later. The runtime's own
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

use dbflux_core::ConnectionProfile;
use dbflux_core::observability::actions;
use dbflux_core::observability::types::{EventCategory, EventOutcome, EventRecord, EventSeverity};
use dbflux_core::observability::{AuditContext, EventOrigin, EventSink};
use dbflux_ipc::daemon_socket::error_code;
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
/// The bound covers acquiring the runtime's read lock and the write itself, so
/// a stalled runtime writer cannot hold a caller past it. A row that cannot
/// be written is logged, never fatal: the channel's work already happened.
pub(crate) async fn write(state: &ServerState, event: EventRecord, failure: &'static str) {
    let written = tokio::time::timeout(AUDIT_WRITE_BOUND, async {
        let sink: Arc<dyn EventSink> = {
            let runtime = state.runtime.read().await;
            Arc::new(runtime.audit_service().clone())
        };
        tokio::task::spawn_blocking(move || sink.record(event)).await
    })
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

/// One profile copied from the desktop by an operator.
pub(crate) fn copy_event(
    uid: u32,
    source_profile_id: &str,
    new_profile_id: &str,
    name: &str,
    entries: usize,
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
        })
        .to_string(),
    )
}

/// One refused copy: the normalization or the batch validation refused the
/// profile as it stood, with the channel code the refusal answers with.
pub(crate) fn copy_refused_event(
    uid: u32,
    source_profile_id: &str,
    code: &str,
    reason: &str,
) -> EventRecord {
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
    .with_error(code, "the copied profile was refused")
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
    fn the_flush_reports_what_windows_suppressed_and_clears_the_registry() {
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
        assert!(
            audit.windows.is_empty(),
            "a flush leaves no window behind: over a long run a peer that never \
             returns must not grow the registry"
        );
    }

    #[test]
    fn a_driver_failure_message_never_reaches_the_audit_row() {
        let profile = ConnectionProfile::new(
            "leaky",
            dbflux_core::DbConfig::Postgres {
                use_uri: false,
                uri: None,
                host: "db.example.com".to_string(),
                port: 5432,
                user: "app".to_string(),
                database: "app".to_string(),
                ssl_mode: None,
                ssl_root_cert_path: None,
                ssl_client_cert_path: None,
                ssl_client_key_path: None,
                ssh_tunnel: None,
                ssh_tunnel_profile_id: None,
            },
        );

        // A driver's failure text can quote the statement — the token a
        // syntax error names, the value a cast refused. A secret inside such
        // a fragment must not reach the audit database.
        let event = statement_event(
            7,
            &profile,
            StatementOutcome {
                classification: "Write",
                environment: "allow",
                outcome: EventOutcome::Failure,
                error_code: Some("execution_failed"),
                error_message: Some(
                    "the driver said: 'DROP TABLE users' with secret 'do-not-leak-this'",
                ),
            },
        );

        assert_eq!(
            event.error_code.as_deref(),
            Some("execution_failed"),
            "the row keeps the code"
        );
        let message = event.error_message.as_deref().expect("a message");
        assert!(
            !message.contains("do-not-leak-this") && !message.contains("DROP TABLE"),
            "the driver's raw text never reaches the audit row: {message}"
        );
    }

    #[test]
    fn the_channel_s_own_refusal_messages_reach_the_audit_row() {
        let profile = ConnectionProfile::new(
            "guarded",
            dbflux_core::DbConfig::Postgres {
                use_uri: false,
                uri: None,
                host: "db.example.com".to_string(),
                port: 5432,
                user: "app".to_string(),
                database: "app".to_string(),
                ssl_mode: None,
                ssl_root_cert_path: None,
                ssl_client_cert_path: None,
                ssl_client_key_path: None,
                ssh_tunnel: None,
                ssh_tunnel_profile_id: None,
            },
        );

        // The channel's own refusals are its own text, not a driver's: they
        // stay in the row, where an operator reads why.
        let event = statement_event(
            7,
            &profile,
            StatementOutcome {
                classification: "Write",
                environment: "refuse",
                outcome: EventOutcome::Failure,
                error_code: Some("read_only"),
                error_message: Some("profile 'guarded' is read-only; the channel refuses"),
            },
        );

        assert_eq!(
            event.error_message.as_deref(),
            Some("profile 'guarded' is read-only; the channel refuses")
        );
    }
}
