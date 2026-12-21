//! What a machine asks the operator to confirm before it runs a request.
//!
//! The machine answers a request it will not run yet with a challenge. The
//! challenge belongs to that exact request on that session, so the tunnel
//! carries it to a [`ConfirmationPrompter`], waits for the operator to type
//! the phrase, and sends the same request again with the token. The machine
//! checks every rule again: nothing here decides.

use std::time::Duration;

use dbflux_core::{ConnectionEnvironment, DangerousQueryKind};
use dbflux_ipc::daemon_socket::ConfirmationChallenge;
use dbflux_ipc::driver_protocol::DriverRequestBody;

/// The longest text of an operation the dialog shows; the rest is cut.
const MAX_OPERATION_CHARS: usize = 1_000;

/// One request the machine wants confirmed, as the operator sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfirmationRequest {
    /// The machine that checks the phrase and runs the request.
    pub machine: String,
    /// The profile the request runs on. The phrase to type is its name.
    pub profile_name: String,
    /// The environment the machine reported for the profile.
    pub environment: Option<ConnectionEnvironment>,
    /// What will run: the statement, or a one-line description of the write.
    pub operation: String,
    /// What the operator must type.
    pub phrase: String,
    /// Why, machine-readable: `environment_confirm_typed`, `dangerous:<kind>`.
    pub reasons: Vec<String>,
    /// How long the machine keeps the challenge.
    pub expires_in: Duration,
}

impl ConfirmationRequest {
    pub(crate) fn new(
        machine: &str,
        profile_name: &str,
        environment: Option<ConnectionEnvironment>,
        body: &DriverRequestBody,
        challenge: &ConfirmationChallenge,
    ) -> Self {
        Self {
            machine: machine.to_string(),
            profile_name: profile_name.to_string(),
            environment,
            operation: describe_operation(body),
            phrase: challenge.phrase.clone(),
            reasons: challenge.reasons.clone(),
            expires_in: Duration::from_millis(challenge.expires_in_ms),
        }
    }

    /// The dangerous pattern the machine named, when one of its reasons is
    /// `dangerous:<kind>` and this desktop knows the kind.
    pub fn dangerous_kind(&self) -> Option<DangerousQueryKind> {
        let id = self
            .reasons
            .iter()
            .find_map(|reason| reason.strip_prefix("dangerous:"))?;
        DANGEROUS_KINDS
            .iter()
            .copied()
            .find(|kind| dangerous_reason_id(*kind) == id)
    }

    /// Whether the machine asks because the profile's environment requires a
    /// typed confirmation.
    pub fn asks_for_environment_rule(&self) -> bool {
        self.reasons
            .iter()
            .any(|reason| reason == "environment_confirm_typed")
    }
}

/// An action that ran on a machine and whose audit row the machine could not
/// write: it is not in the machine's audit log. The machine says so next to its
/// answer, and the operator must hear of it even when the answer holds no
/// result to put a notice on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditUnavailable {
    /// The machine that ran the action.
    pub machine: String,
    /// The profile the action ran on.
    pub profile_name: String,
    /// What the machine said, as printable text.
    pub detail: String,
}

/// Asks the operator, and blocks until they answer. It is also where the
/// tunnel tells the operator what a machine could not audit, because both are
/// the machine speaking to the person at this desktop.
///
/// It runs on the thread that made the request, which is a background thread:
/// a driver call never runs on the UI's.
pub trait ConfirmationPrompter: Send + Sync {
    /// What the operator typed, or `None` when they declined or the question
    /// could not be asked.
    fn confirm(&self, request: ConfirmationRequest) -> Option<String>;

    /// Tells the operator an action ran without an audit row. It must not
    /// block: the request that carried it is waiting. An implementation that
    /// cannot reach the operator keeps the trace in the log.
    fn audit_unavailable(&self, notice: AuditUnavailable) {
        log::warn!(
            "{} ran an action on {} that is not in its audit log: {}",
            notice.machine,
            notice.profile_name,
            notice.detail
        );
    }
}

const DANGEROUS_KINDS: [DangerousQueryKind; 17] = [
    DangerousQueryKind::DeleteNoWhere,
    DangerousQueryKind::UpdateNoWhere,
    DangerousQueryKind::Truncate,
    DangerousQueryKind::Drop,
    DangerousQueryKind::Alter,
    DangerousQueryKind::Script,
    DangerousQueryKind::AdminScript,
    DangerousQueryKind::MongoDeleteMany,
    DangerousQueryKind::MongoUpdateMany,
    DangerousQueryKind::MongoDropCollection,
    DangerousQueryKind::MongoDropDatabase,
    DangerousQueryKind::MongoAggregateWrite,
    DangerousQueryKind::RedisFlushAll,
    DangerousQueryKind::RedisFlushDb,
    DangerousQueryKind::RedisMultiDelete,
    DangerousQueryKind::RedisKeysPattern,
    DangerousQueryKind::RawExpressionInSet,
];

/// The id the machine lists a kind under: its name in snake case. The match
/// has no wildcard, so a new kind must be named here.
fn dangerous_reason_id(kind: DangerousQueryKind) -> &'static str {
    match kind {
        DangerousQueryKind::DeleteNoWhere => "delete_no_where",
        DangerousQueryKind::UpdateNoWhere => "update_no_where",
        DangerousQueryKind::Truncate => "truncate",
        DangerousQueryKind::Drop => "drop",
        DangerousQueryKind::Alter => "alter",
        DangerousQueryKind::Script => "script",
        DangerousQueryKind::AdminScript => "admin_script",
        DangerousQueryKind::MongoDeleteMany => "mongo_delete_many",
        DangerousQueryKind::MongoUpdateMany => "mongo_update_many",
        DangerousQueryKind::MongoDropCollection => "mongo_drop_collection",
        DangerousQueryKind::MongoDropDatabase => "mongo_drop_database",
        DangerousQueryKind::MongoAggregateWrite => "mongo_aggregate_write",
        DangerousQueryKind::RedisFlushAll => "redis_flush_all",
        DangerousQueryKind::RedisFlushDb => "redis_flush_db",
        DangerousQueryKind::RedisMultiDelete => "redis_multi_delete",
        DangerousQueryKind::RedisKeysPattern => "redis_keys_pattern",
        DangerousQueryKind::RawExpressionInSet => "raw_expression_in_set",
    }
}

/// What the dialog shows of the request: a statement as it is, anything else
/// as the request's name followed by its fields.
fn describe_operation(body: &DriverRequestBody) -> String {
    let text = match body {
        DriverRequestBody::Execute { request }
        | DriverRequestBody::ExecuteWithHandle { request } => request.sql.clone(),
        other => describe_request(other),
    };

    if text.chars().count() <= MAX_OPERATION_CHARS {
        return text;
    }
    let mut cut: String = text.chars().take(MAX_OPERATION_CHARS).collect();
    cut.push('…');
    cut
}

fn describe_request(body: &DriverRequestBody) -> String {
    let Ok(serde_json::Value::Object(tagged)) = serde_json::to_value(body) else {
        return String::new();
    };
    let Some((name, fields)) = tagged.into_iter().next() else {
        return String::new();
    };

    format!("{name} {fields}")
}

#[cfg(test)]
mod tests;
