//! The operator session of one remote profile, as a wire for the driver
//! protocol.
//!
//! Every call a connection makes is a request of the driver protocol; the
//! tunnel sends each one through the machine's operator channel and hands back
//! the machine's answer. Three things happen on the way:
//!
//! - a request the machine wants confirmed is answered with a challenge, which
//!   the prompter puts to the operator before the same request is sent again
//!   with the token;
//! - the rows of a result come a page at a time, and the pages the caller
//!   asked for are fetched and joined;
//! - what the machine did to the rows (stopped at its cap, could not keep the
//!   rest) is noted on the result instead of being dropped.

use std::sync::Arc;

use dbflux_core::{ConnectionEnvironment, DbError, FormattedError};
use dbflux_driver_ipc::{DriverWire, ResultNotes, RpcError, WireAnswer};
use dbflux_ipc::daemon_socket::{
    OperatorOp, OperatorReply, PageInfo, StatementConfirmation, TruncatedBy,
};
use dbflux_ipc::driver_protocol::{
    DriverRequestBody, DriverRequestEnvelope, DriverResponseBody, DriverResponseEnvelope,
    ResultSetDto,
};

use crate::confirm::{ConfirmationPrompter, ConfirmationRequest};
use crate::errors::{sanitize, server_error, transport_error};
use crate::transport::RemoteTransport;

/// `metadata_extra` key set on a result the machine cut at its hard cap, with
/// the number of rows it kept.
pub const HARD_CAP_ROWS_KEY: &str = "remote_hard_cap_rows";

/// `metadata_extra` key set next to [`HARD_CAP_ROWS_KEY`] with what the
/// machine says cut the result: `rows`, `bytes` or `driver`. Absent when the
/// machine did not say.
pub const HARD_CAP_CAUSE_KEY: &str = "remote_hard_cap_cause";

/// `metadata_extra` key set on a result whose rows past the first page are
/// gone, with the machine's reason (`too_many_cursors`, `memory_budget`).
pub const CURSOR_UNAVAILABLE_KEY: &str = "remote_cursor_unavailable";

/// `metadata_extra` key on every result the machine produced, with the
/// machine's name: where the rows came from, for the result's own footer.
pub const MACHINE_KEY: &str = "remote_machine";

/// How many times one request is put to the operator: the first challenge and
/// the fresh ones a refused confirmation brings.
const MAX_CHALLENGES: usize = 3;

pub(crate) struct Tunnel {
    transport: Arc<dyn RemoteTransport>,
    machine: String,
    profile_name: String,
    environment: Option<ConnectionEnvironment>,
    session_id: String,
    prompter: Option<Arc<dyn ConfirmationPrompter>>,
}

impl Tunnel {
    pub(crate) fn new(
        transport: Arc<dyn RemoteTransport>,
        machine: String,
        profile_name: String,
        environment: Option<ConnectionEnvironment>,
        session_id: String,
        prompter: Option<Arc<dyn ConfirmationPrompter>>,
    ) -> Self {
        Self {
            transport,
            machine,
            profile_name,
            environment,
            session_id,
            prompter,
        }
    }

    fn ask(&self, op: OperatorOp) -> Result<OperatorReply, RpcError> {
        self.transport
            .request(op)
            .map_err(|error| RpcError::Remote(Box::new(transport_error(&self.machine, error))))
    }

    fn refusal(&self, code: &str, message: &str) -> RpcError {
        RpcError::Remote(Box::new(server_error(&self.machine, code, message)))
    }

    fn unexpected(&self, operation: &str) -> RpcError {
        RpcError::Protocol(format!(
            "{} answered {operation} with a reply that does not belong to it",
            self.machine
        ))
    }

    fn close(&self) -> Result<DriverResponseBody, RpcError> {
        match self.ask(OperatorOp::CloseSession {
            session_id: self.session_id.clone(),
        })? {
            OperatorReply::SessionClosed { .. } => Ok(DriverResponseBody::SessionClosed),
            OperatorReply::Error { code, message, .. } => Err(self.refusal(&code, &message)),
            _ => Err(self.unexpected("a close")),
        }
    }

    fn tunnel(
        &self,
        body: DriverRequestBody,
    ) -> Result<(DriverResponseBody, ResultNotes), RpcError> {
        let wanted = row_limit(&body);
        let mut confirmation = None;

        for _ in 0..MAX_CHALLENGES {
            let reply = self.ask(OperatorOp::DriverRequest {
                session_id: self.session_id.clone(),
                body: Box::new(body.clone()),
                confirmation: confirmation.take(),
            })?;

            match reply {
                OperatorReply::DriverResponse {
                    body: answered,
                    page,
                    ..
                } => return self.collect(*answered, page, wanted),
                OperatorReply::Error {
                    code,
                    message,
                    confirmation: Some(challenge),
                } => {
                    confirmation = Some(self.confirm(&body, &code, &message, challenge)?);
                }
                OperatorReply::Error { code, message, .. } => {
                    return Err(self.refusal(&code, &message));
                }
                _ => return Err(self.unexpected("a request")),
            }
        }

        Err(RpcError::Remote(Box::new(DbError::PermissionDenied(
            FormattedError::new(format!(
                "{} did not accept the confirmation and did not run the request.",
                self.machine
            )),
        ))))
    }

    /// Puts the machine's challenge to the operator and returns the answer to
    /// send with the request. Without a prompter the refusal stands as the
    /// machine worded it.
    fn confirm(
        &self,
        body: &DriverRequestBody,
        code: &str,
        message: &str,
        challenge: dbflux_ipc::daemon_socket::ConfirmationChallenge,
    ) -> Result<StatementConfirmation, RpcError> {
        let Some(prompter) = &self.prompter else {
            return Err(self.refusal(code, message));
        };

        let token = challenge.token.clone();
        let request = ConfirmationRequest::new(
            &self.machine,
            &self.profile_name,
            self.environment,
            body,
            &challenge,
        );
        let phrase = request.phrase.clone();

        match prompter.confirm(request) {
            None => Err(RpcError::Remote(Box::new(DbError::Cancelled))),
            Some(typed) if typed == phrase => Ok(StatementConfirmation {
                token,
                phrase: typed,
            }),
            Some(_) => Err(RpcError::Remote(Box::new(DbError::PermissionDenied(
                FormattedError::new(format!(
                    "The text typed is not the one {} asked for; nothing ran.",
                    self.machine
                )),
            )))),
        }
    }

    /// The note every result carries: the machine it came from. A body that
    /// holds no rows carries none.
    fn origin_notes(&self, body: &mut DriverResponseBody) -> ResultNotes {
        let mut notes = ResultNotes::new();
        if primary_result_set(body).is_some() {
            notes.insert(MACHINE_KEY.to_string(), self.machine.clone().into());
        }
        notes
    }

    /// Fetches the pages after the first until the caller's row limit, the end
    /// of the result or the machine's hard cap, and notes what the machine cut.
    fn collect(
        &self,
        mut body: DriverResponseBody,
        first_page: Option<PageInfo>,
        wanted: Option<usize>,
    ) -> Result<(DriverResponseBody, ResultNotes), RpcError> {
        let Some(mut page) = first_page else {
            let notes = self.origin_notes(&mut body);
            return Ok((body, notes));
        };
        let Some(primary) = primary_result_set(&mut body) else {
            return Ok((body, ResultNotes::new()));
        };
        let mut dropped = false;

        loop {
            if let Some(wanted) = wanted
                && primary.result.rows.len() >= wanted
            {
                dropped |= primary.result.rows.len() > wanted;
                primary.result.rows.truncate(wanted);
                break;
            }
            let Some(cursor) = page.next_cursor.take() else {
                break;
            };

            match self.ask(OperatorOp::FetchPage {
                session_id: self.session_id.clone(),
                cursor,
            })? {
                OperatorReply::PageFetched { rows, page: next } => {
                    primary.result.rows.extend(rows);
                    page = next;
                }
                OperatorReply::Error { code, message, .. } => {
                    return Err(self.refusal(&code, &message));
                }
                _ => return Err(self.unexpected("a page")),
            }
        }

        let mut notes = ResultNotes::new();
        notes.insert(MACHINE_KEY.to_string(), self.machine.clone().into());
        if page.truncated_at_hard_cap {
            notes.insert(HARD_CAP_ROWS_KEY.to_string(), page.rows_retained.into());
            if let Some(cause) = page.truncated_by {
                notes.insert(HARD_CAP_CAUSE_KEY.to_string(), cause_name(cause).into());
            }
        }
        if let Some(reason) = page.cursor_unavailable.as_deref() {
            notes.insert(CURSOR_UNAVAILABLE_KEY.to_string(), sanitize(reason).into());
        }
        primary.rows_truncated = page.next_cursor.is_some()
            || dropped
            || page.truncated_at_hard_cap
            || page.cursor_unavailable.is_some();

        Ok((body, notes))
    }
}

impl DriverWire for Tunnel {
    fn exchange(&self, request: DriverRequestEnvelope) -> Result<WireAnswer, RpcError> {
        let DriverRequestEnvelope {
            protocol_version,
            request_id,
            session_id,
            body,
            ..
        } = request;
        let (body, notes) = match body {
            DriverRequestBody::CloseSession => (self.close()?, ResultNotes::new()),
            body => self.tunnel(body)?,
        };

        Ok(WireAnswer {
            response: DriverResponseEnvelope::ok(protocol_version, request_id, session_id, body),
            notes,
        })
    }
}

fn cause_name(cause: TruncatedBy) -> &'static str {
    match cause {
        TruncatedBy::Rows => "rows",
        TruncatedBy::Bytes => "bytes",
        TruncatedBy::Driver => "driver",
    }
}

/// The rows a statement asked for. A browse takes what the machine keeps.
fn row_limit(body: &DriverRequestBody) -> Option<usize> {
    match body {
        DriverRequestBody::Execute { request }
        | DriverRequestBody::ExecuteWithHandle { request } => {
            request.limit.map(|limit| limit as usize)
        }
        _ => None,
    }
}

/// The first result set of a body that carries rows: the one the machine pages.
fn primary_result_set(body: &mut DriverResponseBody) -> Option<&mut ResultSetDto> {
    match body {
        DriverResponseBody::ExecuteResultSets { results }
        | DriverResponseBody::ExecuteWithHandleResultSets { results, .. }
        | DriverResponseBody::BrowseResultSets { results } => Some(&mut results.primary),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
