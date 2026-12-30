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

use dbflux_core::{
    AUDIT_GAP_METADATA_KEY, AuditGap, ConnectionEnvironment, DbError, FormattedError,
};
use dbflux_driver_ipc::{DriverWire, ResultNotes, RpcError, WireAnswer};
use dbflux_ipc::daemon_socket::{
    OperatorOp, OperatorReply, PageInfo, StatementConfirmation, TruncatedBy, error_code,
};
use dbflux_ipc::driver_protocol::{
    DriverRequestBody, DriverRequestEnvelope, DriverResponseBody, DriverResponseEnvelope, JsonText,
    ResultSetDto,
};

use crate::confirm::{
    AuditNoticeSink, AuditUnavailable, ConfirmationPrompter, ConfirmationRequest,
};
use crate::errors::{login_required, sanitize, server_error, transport_error};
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

/// How long to wait before sending a step of an object transfer again when the
/// machine is being asked too fast, and how many times: a large object is many
/// requests, and one the machine did not run must not fail the whole transfer.
const RATE_WAIT: std::time::Duration = std::time::Duration::from_millis(100);
const MAX_RATE_WAITS: usize = 300;

/// How a dropped session's close retries when the machine is rate limiting:
/// a few short waits with a small backoff, so the thread ends soon.
const CLOSE_RATE_WAITS: usize = 4;
const CLOSE_RATE_FIRST: std::time::Duration = std::time::Duration::from_millis(25);

pub(crate) struct Tunnel {
    /// Set while the session on the machine is to be closed with this tunnel.
    close_on_drop: std::sync::atomic::AtomicBool,
    transport: Arc<dyn RemoteTransport>,
    machine: String,
    profile_name: String,
    environment: Option<ConnectionEnvironment>,
    session_id: String,
    prompter: Option<Arc<dyn ConfirmationPrompter>>,
    audit_notices: Option<Arc<dyn AuditNoticeSink>>,
}

impl Tunnel {
    pub(crate) fn new(
        transport: Arc<dyn RemoteTransport>,
        machine: String,
        profile_name: String,
        environment: Option<ConnectionEnvironment>,
        session_id: String,
        prompter: Option<Arc<dyn ConfirmationPrompter>>,
        audit_notices: Option<Arc<dyn AuditNoticeSink>>,
    ) -> Self {
        Self {
            close_on_drop: std::sync::atomic::AtomicBool::new(false),
            transport,
            machine,
            profile_name,
            environment,
            session_id,
            prompter,
            audit_notices,
        }
    }

    /// Sends one operation. What the machine says about its audit row is added
    /// to `notices`, once per distinct text, and is placed or reported by the
    /// request that owns the operation.
    fn ask(&self, op: OperatorOp, notices: &mut Vec<String>) -> Result<OperatorReply, RpcError> {
        let (reply, notice) = self
            .transport
            .request_noticed(op)
            .map_err(|error| RpcError::Remote(Box::new(transport_error(&self.machine, error))))?;
        if let Some(notice) = notice.map(|notice| sanitize(&notice))
            && !notices.contains(&notice)
        {
            notices.push(notice);
        }

        Ok(reply)
    }

    /// Tells the operator what the machine could not audit, for an answer that
    /// holds no result to carry it.
    fn report(&self, notices: Vec<String>) {
        tell_unaudited(
            self.audit_notices.as_deref(),
            &self.machine,
            &self.profile_name,
            notices,
        );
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

    /// Closes the session on the machine when the last handle on this tunnel
    /// goes without having closed it.
    pub(crate) fn closing_when_dropped(mut self) -> Self {
        *self.close_on_drop.get_mut() = true;
        self
    }

    fn close(&self) -> Result<DriverResponseBody, RpcError> {
        let mut notices = Vec::new();
        let closed = self.ask(
            OperatorOp::CloseSession {
                session_id: self.session_id.clone(),
            },
            &mut notices,
        );
        self.report(notices);

        match closed? {
            OperatorReply::SessionClosed { .. } => {
                self.close_on_drop
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                Ok(DriverResponseBody::SessionClosed)
            }
            OperatorReply::Error { code, message, .. } => {
                if code == error_code::SESSION_NOT_FOUND {
                    self.close_on_drop
                        .store(false, std::sync::atomic::Ordering::SeqCst);
                }
                Err(self.refusal(&code, &message))
            }
            _ => Err(self.unexpected("a close")),
        }
    }

    /// Runs one request and puts what the machine said about its audit row
    /// where the operator sees it: on the result when the answer holds one,
    /// and in front of the operator when it does not.
    fn tunnel(
        &self,
        body: DriverRequestBody,
    ) -> Result<(DriverResponseBody, ResultNotes), RpcError> {
        let mut notices = Vec::new();
        match self.run(body, &mut notices) {
            Ok((answered, notes)) => Ok(self.place(answered, notes, notices)),
            Err(error) => {
                self.report(notices);
                Err(error)
            }
        }
    }

    fn run(
        &self,
        body: DriverRequestBody,
        notices: &mut Vec<String>,
    ) -> Result<(DriverResponseBody, ResultNotes), RpcError> {
        let wanted = row_limit(&body);
        let mut confirmation = None;

        for _ in 0..MAX_CHALLENGES {
            let op = OperatorOp::DriverRequest {
                session_id: self.session_id.clone(),
                body: Box::new(body.clone()),
                confirmation: confirmation.take(),
            };
            let reply = self.ask_paced(&body, op, notices)?;

            match reply {
                OperatorReply::DriverResponse {
                    body: answered,
                    page,
                    ..
                } => return self.collect(*answered, page, wanted, notices),
                OperatorReply::Error {
                    code,
                    message,
                    confirmation: Some(challenge),
                    ..
                } => {
                    confirmation = Some(self.confirm(&body, &code, &message, challenge)?);
                }
                OperatorReply::Error { code, message, .. } => {
                    return Err(self.refusal(&code, &message));
                }
                OperatorReply::LoginRequired { auth_profile, .. } => {
                    return Err(RpcError::Remote(Box::new(login_required(&auth_profile))));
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

    /// [`Self::ask`], sending a step of an object transfer again while the
    /// machine refuses it for the rate of requests.
    fn ask_paced(
        &self,
        body: &DriverRequestBody,
        op: OperatorOp,
        notices: &mut Vec<String>,
    ) -> Result<OperatorReply, RpcError> {
        let paced = matches!(body, DriverRequestBody::ObjectStore(request) if request.is_content());
        let mut waits = 0;
        loop {
            let reply = self.ask(op.clone(), notices)?;
            let limited = matches!(
                &reply,
                OperatorReply::Error { code, .. } if code == error_code::RATE_LIMITED
            );
            if !(paced && limited && waits < MAX_RATE_WAITS) {
                return Ok(reply);
            }
            waits += 1;
            std::thread::sleep(RATE_WAIT);
        }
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

    /// Puts the notices where the answer can carry them. A result takes them
    /// in its `server_notices`, so its footer or body shows them with the rest;
    /// a row edit takes them the same way and the grid reports them; every
    /// other answer has no such place, so they go to the operator.
    fn place(
        &self,
        mut body: DriverResponseBody,
        mut notes: ResultNotes,
        notices: Vec<String>,
    ) -> (DriverResponseBody, ResultNotes) {
        if notices.is_empty() {
            return (body, notes);
        }

        let marks = self.audit_marks(&notices);
        if holds_result(&body) {
            notes.extend(marks);
        } else if let DriverResponseBody::CrudResult { result } = &mut body {
            let extra = result.metadata_extra.get_or_insert_with(Default::default);
            extra.extend(
                marks
                    .into_iter()
                    .map(|(key, value)| (key, JsonText::new(value))),
            );
        } else {
            self.report(notices);
        }

        (body, notes)
    }

    /// The notes a result carries when its action is not in the audit log: the
    /// machine, and a typed gap the UI words in the operator's language.
    fn audit_marks(&self, notices: &[String]) -> ResultNotes {
        let gap = AuditGap {
            machine: self.machine.clone(),
            detail: notices.join("; "),
        };
        let mut marks = ResultNotes::new();
        marks.insert(MACHINE_KEY.to_string(), self.machine.clone().into());
        marks.insert(
            AUDIT_GAP_METADATA_KEY.to_string(),
            serde_json::to_value(gap).unwrap_or_default(),
        );
        marks
    }

    /// Fetches the pages after the first until the caller's row limit, the end
    /// of the result or the machine's hard cap, and notes what the machine cut.
    fn collect(
        &self,
        mut body: DriverResponseBody,
        first_page: Option<PageInfo>,
        wanted: Option<usize>,
        notices: &mut Vec<String>,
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

            match self.ask(
                OperatorOp::FetchPage {
                    session_id: self.session_id.clone(),
                    cursor,
                },
                notices,
            )? {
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

impl Drop for Tunnel {
    fn drop(&mut self) {
        if !*self.close_on_drop.get_mut() {
            return;
        }
        let transport = self.transport.clone();
        let session_id = std::mem::take(&mut self.session_id);
        // Asking the machine blocks, and the last handle can go on the UI
        // thread.
        let spawned = std::thread::Builder::new()
            .name("close-region-session".to_string())
            .spawn(move || close_dropped_session(transport, &session_id));
        if let Err(error) = spawned {
            log::warn!("could not start the close of a session a region switch left: {error}");
        }
    }
}

/// Closes the session a dropped connection left. A rate-limited reply is sent
/// again after a short bounded wait; a session already gone is closed; any
/// other answer is logged.
fn close_dropped_session(transport: Arc<dyn RemoteTransport>, session_id: &str) {
    let mut wait = CLOSE_RATE_FIRST;
    for attempt in 0..=CLOSE_RATE_WAITS {
        let reply = transport.request(OperatorOp::CloseSession {
            session_id: session_id.to_string(),
        });
        match reply {
            Ok(OperatorReply::SessionClosed { .. }) => return,
            Ok(OperatorReply::Error { code, .. }) if code == error_code::SESSION_NOT_FOUND => {
                return;
            }
            Ok(OperatorReply::Error { code, message, .. }) if code == error_code::RATE_LIMITED => {
                if attempt == CLOSE_RATE_WAITS {
                    log::warn!(
                        "closing a session a region switch left stayed rate limited: {message}"
                    );
                    return;
                }
                std::thread::sleep(wait);
                wait = (wait * 2).min(std::time::Duration::from_millis(200));
            }
            Ok(OperatorReply::Error { code, message, .. }) => {
                log::warn!(
                    "closing a session a region switch left was refused ({code}): {message}"
                );
                return;
            }
            Ok(_) => {
                log::warn!("closing a session a region switch left got an unexpected reply");
                return;
            }
            Err(error) => {
                log::debug!("could not close a session a region switch left: {error}");
                return;
            }
        }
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

/// Tells the operator, through `sink`, what a machine could not audit; without
/// a sink the trace stays in the log.
pub(crate) fn tell_unaudited(
    sink: Option<&dyn AuditNoticeSink>,
    machine: &str,
    profile_name: &str,
    notices: Vec<String>,
) {
    for detail in notices {
        let notice = AuditUnavailable {
            machine: machine.to_string(),
            profile_name: profile_name.to_string(),
            detail,
        };
        match sink {
            Some(sink) => sink.audit_unavailable(notice),
            None => log::warn!(
                "{} ran an action that is not in its audit log: {}",
                notice.machine,
                notice.detail
            ),
        }
    }
}

/// Whether the connection puts the wire's notes on the answer's result.
fn holds_result(body: &DriverResponseBody) -> bool {
    matches!(
        body,
        DriverResponseBody::ExecuteResult { .. }
            | DriverResponseBody::ExecuteWithHandleResult { .. }
            | DriverResponseBody::ExecuteResultWithTruncation { .. }
            | DriverResponseBody::ExecuteWithHandleResultWithTruncation { .. }
            | DriverResponseBody::ExecuteResultSets { .. }
            | DriverResponseBody::ExecuteWithHandleResultSets { .. }
            | DriverResponseBody::BrowseResult { .. }
            | DriverResponseBody::BrowseResultSets { .. }
    )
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
