//! A statement a linked machine wants confirmed before it runs it.
//!
//! The machine answers with a challenge instead of running the statement. The
//! editor keeps the statement, shows the confirmation dialog it already has
//! for dangerous statements and for environments that ask for the connection
//! name, and, once the phrase is typed, runs the statement again with the
//! answer. The machine checks every rule again: nothing here decides.
//!
//! It also says when the machine cut a result short, because the machine, not
//! the editor, decides how many rows of one result it keeps.

use std::sync::Arc;

use dbflux_driver_remote::{ConfirmError, PendingChallenge, SessionState};
use dbflux_ui_base::toast::{Toast, now_hms};
use gpui::{AppContext as _, Context, Window};
use gpui_component::input::{InputEvent, InputState};

use super::{
    CodeDocument, ExecutionOrigin, PendingDangerousQuery, ReadOnlyEnforcement, TypedPrompt,
};

impl CodeDocument {
    /// Tells the user when the machine kept fewer rows than the statement
    /// returned: at its hard cap, or because it could not hold the rest for
    /// paging. Nothing is said for a result a connection here produced.
    pub(super) fn report_remote_result_cut(
        &self,
        extra: Option<&std::collections::HashMap<String, serde_json::Value>>,
        cx: &mut Context<Self>,
    ) {
        let (Some(extra), Some(origin)) = (extra, self.connection_origin(cx)) else {
            return;
        };
        let machine = origin.machine_name;

        if let Some(rows) = extra
            .get(dbflux_driver_remote::HARD_CAP_ROWS_KEY)
            .and_then(serde_json::Value::as_u64)
        {
            Toast::warning(dbflux_i18n::t!("machines.result.hard_cap_title"))
                .body(dbflux_i18n::t!(
                    "machines.result.hard_cap_body",
                    machine = machine.clone(),
                    rows = rows
                ))
                .meta_right(now_hms())
                .push(cx);
        }
        if let Some(reason) = extra
            .get(dbflux_driver_remote::CURSOR_UNAVAILABLE_KEY)
            .and_then(serde_json::Value::as_str)
        {
            Toast::warning(dbflux_i18n::t!("machines.result.cursor_unavailable_title"))
                .body(dbflux_i18n::t!(
                    "machines.result.cursor_unavailable_body",
                    machine = machine,
                    reason = reason
                ))
                .meta_right(now_hms())
                .push(cx);
        }
    }

    /// The challenge the machine issued for `statement` on this document's
    /// connection, with the session it belongs to.
    pub(super) fn remote_challenge_for(
        &self,
        statement: &str,
        cx: &gpui::App,
    ) -> Option<(Arc<SessionState>, PendingChallenge)> {
        let session = self
            .app_state
            .read(cx)
            .remote_session(self.connection_id?)?;
        let challenge = session
            .pending_challenge()
            .filter(|challenge| challenge.statement == statement)?;

        Some((session, challenge))
    }

    /// Shows the machine's challenge in the confirmation dialog. The text to
    /// type is the one the machine named, and the reasons pick the dialog's
    /// wording the way a local dangerous statement or environment would.
    pub(super) fn ask_remote_confirmation(
        &mut self,
        session: Arc<SessionState>,
        challenge: PendingChallenge,
        in_new_tab: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let input = cx.new(|cx| {
            InputState::new(window, cx).placeholder(dbflux_i18n::t!(
                "document.code.dangerous_query.typed_placeholder"
            ))
        });
        let subscription = cx.subscribe(&input, |_, _, event: &InputEvent, cx| {
            if matches!(event, InputEvent::Change) {
                cx.notify();
            }
        });

        self.pending.remote_confirmation = Some(session);
        self.ask_dangerous_query_confirm(
            PendingDangerousQuery {
                origin: ExecutionOrigin::User,
                kind: challenge.dangerous_kind(),
                query: challenge.statement,
                in_new_tab,
                suppress: false,
                typed: Some(TypedPrompt {
                    connection_name: challenge.phrase,
                    input,
                    _subscription: subscription,
                }),
            },
            window,
            cx,
        );
    }

    /// Answers the machine's challenge with what the operator typed and runs
    /// the statement again. An expired or replaced challenge says so instead.
    pub(super) fn run_confirmed_remote_query(
        &mut self,
        session: Arc<SessionState>,
        pending: PendingDangerousQuery,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let typed = pending
            .typed
            .as_ref()
            .map(|typed| typed.typed_text(cx))
            .unwrap_or_default();

        match session.confirm(&typed) {
            Ok(_) => {
                let usage_ticket = self.capture_usage_ticket(pending.origin, cx);
                self.execution.typed_confirmation = None;
                self.execute_query_internal(
                    usage_ticket,
                    pending.query,
                    pending.in_new_tab,
                    ReadOnlyEnforcement::None,
                    window,
                    cx,
                );
            }
            Err(error) => {
                let message = match error {
                    ConfirmError::Expired => {
                        dbflux_i18n::t!("machines.confirm.expired")
                    }
                    ConfirmError::WrongPhrase | ConfirmError::NothingPending => {
                        dbflux_i18n::t!("machines.confirm.not_pending")
                    }
                };
                Toast::warning(message).meta_right(now_hms()).push(cx);
            }
        }
    }
}
