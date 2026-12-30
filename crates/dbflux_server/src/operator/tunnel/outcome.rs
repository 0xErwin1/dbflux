//! The audit row of a finished driver request: which row a request writes,
//! and how a store request's row names the desktop's action.

use dbflux_core::ConnectionProfile;
use dbflux_core::observability::types::EventOutcome;
use dbflux_ipc::daemon_socket::error_code;
use dbflux_ipc::driver_protocol::DriverResponseBody;

use super::super::confirmation::ConfirmationOutcome;
use super::super::{OperatorServer, audit};
use super::secret_store::{self, StoreEvent};
use super::{Answer, AuditPlan};

/// What a request's end means for its audit row and its reply.
pub(super) struct Finish<'a> {
    pub(super) outcome: &'a Result<Answer, super::ChannelError>,
    pub(super) reached_store: bool,
    pub(super) changes: bool,
    pub(super) transfer_notice: Option<String>,
    pub(super) transfer_recorded: bool,
}

/// Whether the dispatch writes the request-level audit row. A transfer that
/// recorded its own end does not get a second row.
pub(super) fn records_request_row(audit: &AuditPlan, failed: bool, recorded: bool) -> bool {
    audit.audited && !(audit.ends_with_transfer && (!failed || recorded))
}

impl OperatorServer {
    /// Writes the audit row of a request that ran or was refused, and answers
    /// the notice for a row that could not be written.
    pub(super) async fn record_outcome(
        &self,
        uid: u32,
        profile: &ConnectionProfile,
        audit: &AuditPlan,
        confirmation: ConfirmationOutcome,
        finish: &Finish<'_>,
    ) -> Option<String> {
        let Finish {
            outcome,
            reached_store,
            changes,
            transfer_notice,
            transfer_recorded,
        } = finish;
        let after_store_error = *reached_store && outcome.is_err();
        let store_refused = match outcome {
            Ok(Answer { body, .. }) => {
                secret_store::failure_of(body).is_some_and(|(_, refused)| refused)
            }
            Err(_) => !reached_store,
        };
        let (failure_code, failure_message) = match outcome {
            Ok(Answer { body, .. }) if secret_store::failure_of(body).is_some() => (
                Some(error_code::EXECUTION_FAILED),
                secret_store::failure_of(body).map(|(message, _)| message.to_string()),
            ),
            Ok(Answer {
                body: DriverResponseBody::Error(error),
                ..
            }) => (
                Some(error_code::EXECUTION_FAILED),
                Some(error.message.clone()),
            ),
            Ok(_) => (None, None),
            Err(failure) => (
                Some(failure.code),
                Some(match audit.store_event.as_ref() {
                    Some(_) if after_store_error => {
                        secret_store::reached_error_text(*changes).to_string()
                    }
                    _ => failure.message.clone(),
                }),
            ),
        };
        let fixed_error = (audit.store_event.is_some() && after_store_error)
            .then(|| secret_store::reached_error_text(*changes));
        let records_here = records_request_row(audit, failure_code.is_some(), *transfer_recorded);
        if records_here {
            let row = audit::StatementOutcome {
                classification: &audit.classification,
                environment: audit.environment,
                confirmation: confirmation.label(),
                outcome: if failure_code.is_none() {
                    EventOutcome::Success
                } else {
                    EventOutcome::Failure
                },
                error_code: failure_code,
                error_message: failure_message.as_deref(),
                driver_request: (!audit.statement).then_some(audit.kind),
                target: audit.target.as_ref(),
            };
            match audit.store_event.as_ref() {
                Some(event) => {
                    self.record_store_event(uid, profile, row, event, store_refused, fixed_error)
                        .await
                }
                None => self.record_statement(uid, profile, row).await,
            }
        } else {
            transfer_notice.clone()
        }
    }

    /// Records the desktop's row of a store request. `fixed_error` replaces
    /// the row's error for a request that reached the store and failed there,
    /// so no words of the store or a panic reach the audit trail.
    async fn record_store_event(
        &self,
        uid: u32,
        profile: &ConnectionProfile,
        outcome: audit::StatementOutcome<'_>,
        store_event: &StoreEvent,
        refused: bool,
        fixed_error: Option<&'static str>,
    ) -> Option<String> {
        let mut event = audit::statement_event(uid, profile, outcome);
        if event.outcome == EventOutcome::Failure
            && let Some(fixed) = fixed_error
        {
            event.error_message = Some(fixed.to_string());
        }
        store_event.shape(&mut event, refused);
        audit::write_after_effect(&self.state, event, "the statement").await
    }
}
