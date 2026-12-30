//! The content requests of one session: its transfers are served by
//! `ObjectTransfers`, and the one audit row of an object is written here when
//! its transfer ends.

use std::sync::Arc;

use dbflux_core::observability::types::EventOutcome;
use dbflux_core::{Connection, ConnectionProfile, ExecutionClassification};
use dbflux_ipc::daemon_socket::error_code;
use dbflux_ipc::driver_protocol::DriverResponseBody;
use dbflux_ipc::{
    ObjectStoreRequest, ObjectStoreResponse, TransferDirection, TransferEnd, TransferRecorder,
};
use serde_json::json;

use super::super::confirmation::ConfirmationOutcome;
use super::super::sessions::OperatorSession;
use super::super::{ChannelError, OperatorServer, audit};
use super::call::db_error_response;
use super::{Answer, AuditPlan};

/// What the record of a transfer says besides how it ended.
pub(super) struct TransferRow {
    uid: u32,
    profile: ConnectionProfile,
    classification: String,
    environment: &'static str,
    confirmation: &'static str,
}

impl TransferRow {
    pub(super) fn new(
        uid: u32,
        profile: &ConnectionProfile,
        audit: &AuditPlan,
        confirmation: ConfirmationOutcome,
    ) -> Self {
        Self {
            uid,
            profile: profile.clone(),
            classification: audit.classification.clone(),
            environment: audit.environment,
            confirmation: confirmation.label(),
        }
    }
}

/// Puts how many objects a deleted prefix held into its request's row.
pub(super) fn name_deleted_count(
    target: Option<&mut audit::AuditTarget>,
    outcome: &Result<Answer, ChannelError>,
) {
    if let Some(target) = target
        && let Ok(answer) = outcome
        && let DriverResponseBody::ObjectStore(ObjectStoreResponse::PrefixDeleted {
            outcome: deleted,
        }) = &answer.body
        && let Some(details) = target.details.as_object_mut()
    {
        details.insert("deleted_count".to_string(), deleted.deleted_count.into());
    }
}

impl OperatorServer {
    /// Serves one content request. The answer's notice says an audit row
    /// could not be written.
    pub(super) async fn run_transfer(
        &self,
        session: &Arc<OperatorSession>,
        owner: String,
        connection: Arc<dyn Connection>,
        request: ObjectStoreRequest,
        row: TransferRow,
        refused: Option<String>,
    ) -> (Result<Answer, ChannelError>, Option<String>, bool) {
        let recorder = self.transfer_recorder(Arc::clone(session), row);
        let transfers = Arc::clone(&self.transfers);

        let handled = tokio::task::spawn_blocking(move || {
            if let (ObjectStoreRequest::WriteCommit { transfer_id }, Some(reason)) =
                (&request, &refused)
                && let Some(failure) = transfers.refuse_commit(&owner, *transfer_id, reason)
            {
                return Err(Box::new(failure));
            }
            transfers
                .handle(&owner, &connection, request, recorder)
                .map_err(Box::new)
        })
        .await;

        let (body, notice, recorded) = match handled {
            Ok(Ok(handled)) => (
                DriverResponseBody::ObjectStore(handled.response),
                handled.notice,
                false,
            ),
            Ok(Err(failure)) => (
                db_error_response(&failure.error),
                failure.notice,
                failure.recorded,
            ),
            Err(error) => {
                let failure = ChannelError::new(error_code::INTERNAL, error.to_string());
                return (Err(failure), None, false);
            }
        };
        (Ok(Answer { body, page: None }), notice, recorded)
    }

    /// Why a write that began may no longer be stored: the profile became
    /// read-only, or its environment refuses writes. A typed confirmation was
    /// already given where the write began and is not asked again.
    pub(super) async fn write_refusal(&self, profile: &ConnectionProfile) -> Option<String> {
        let write = ExecutionClassification::Write;
        let environment = self
            .state
            .environment_decision(&profile.id.to_string(), write)
            .await;
        self.profile_requirement(profile, write, &environment, None)
            .await
            .err()
            .map(|refusal| refusal.message)
    }

    /// The row of the transfer that begins with this request. It keeps the
    /// session, and with it the session's hop, until the transfer has ended.
    fn transfer_recorder(
        &self,
        session: Arc<OperatorSession>,
        row: TransferRow,
    ) -> TransferRecorder {
        let server = self.clone_shallow();
        let runtime = tokio::runtime::Handle::current();

        Box::new(move |end: TransferEnd| {
            let kind = match end.direction {
                TransferDirection::Read => "object_read",
                TransferDirection::Write => "object_write",
            };
            let target = audit::AuditTarget {
                resource: format!("s3://{}/{}", end.bucket, end.key),
                details: json!({"bucket": end.bucket, "key": end.key, "size": end.size}),
            };
            let failed = end.error.is_some();
            let notice = runtime.block_on(server.record_statement(
                row.uid,
                &row.profile,
                audit::StatementOutcome {
                    classification: &row.classification,
                    environment: row.environment,
                    confirmation: row.confirmation,
                    outcome: if failed {
                        EventOutcome::Failure
                    } else {
                        EventOutcome::Success
                    },
                    error_code: failed.then_some(error_code::EXECUTION_FAILED),
                    error_message: end.error.as_deref(),
                    driver_request: Some(kind),
                    target: Some(&target),
                },
            ));
            drop(session);
            notice
        })
    }

    /// Ends the transfers of a session that is over.
    pub(in crate::operator) async fn end_transfers(&self, session_id: &str) {
        let transfers = Arc::clone(&self.transfers);
        let owner = session_id.to_string();
        if let Err(error) = tokio::task::spawn_blocking(move || transfers.close_owner(&owner)).await
        {
            log::warn!("the transfers of an operator session did not end: {error}");
        }
    }

    /// Ends every transfer, for the daemon's own shutdown.
    pub(in crate::operator) async fn end_all_transfers(&self) {
        let transfers = Arc::clone(&self.transfers);
        if let Err(error) = tokio::task::spawn_blocking(move || transfers.close_all()).await {
            log::warn!("the object transfers did not end: {error}");
        }
    }
}
