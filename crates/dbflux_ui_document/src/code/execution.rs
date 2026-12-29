use super::*;
use crate::data_grid_panel::{LimitedRowActions, LimitedRowTotal};
use dbflux_core::observability::actions as audit_actions;
use dbflux_ui_base::environment_gate::{ApprovalStage, EnvironmentGate, TypedConfirmation};

/// Resolve the `ExecutionSourceContext` for the next query, giving precedence
/// to a panel-emitted override window over the input-field fallback.
///
/// When `override_bounds` is `Some`, the result is a `CollectionWindow` built
/// from those bounds and the current `targets` / `query_mode`. The `fallback`
/// is discarded — including its `Err`, since panel bounds are authoritative
/// and must not be blocked by stale input text.
///
/// When `override_bounds` is `None`, the result is whatever the input-driven
/// `fallback` produced.
fn resolve_source_context(
    override_bounds: Option<(i64, i64)>,
    targets: Vec<String>,
    query_mode: Option<String>,
    fallback: Result<dbflux_core::ExecutionSourceContext, &'static str>,
) -> Result<dbflux_core::ExecutionSourceContext, &'static str> {
    if let Some((start_ms, end_ms)) = override_bounds {
        return Ok(dbflux_core::ExecutionSourceContext::CollectionWindow {
            targets,
            start_ms,
            end_ms,
            query_mode,
        });
    }
    fallback
}

/// What one environment gate looks at: the statement, how the gate behaves
/// and the confirmation the run carries.
struct QueryGate<'a> {
    query: &'a str,
    /// Whether a warn-only rule shows its warning at this gate.
    warn: bool,
    stage: ApprovalStage,
    /// The target the approval carries when the statement is queued.
    context: serde_json::Value,
    confirmation: Option<&'a TypedConfirmation>,
}

/// Decides whether a dangerous query runs, asks first or is refused, from the
/// connection's effective settings. Shared by the code editor and the
/// key-value console so both apply the same rules.
pub(crate) fn evaluate_dangerous_with_effective_settings(
    kind: dbflux_core::DangerousQueryKind,
    is_suppressed: bool,
    effective: &dbflux_core::EffectiveSettings,
    allow_redis_flush: bool,
) -> dbflux_core::DangerousAction {
    dbflux_core::DangerousAction::evaluate(
        kind,
        is_suppressed,
        effective,
        allow_redis_flush,
        dbflux_i18n::t!("document.code.execution.toast.redis_flush_disabled").to_string(),
    )
}

pub(crate) fn confirmed_ceiling_for_dangerous(
    kind: dbflux_core::DangerousQueryKind,
) -> dbflux_core::ExecutionClassification {
    kind.confirmed_ceiling()
}

/// Returns `true` when the connection's profile is set to read-only and
/// `query` would do more than read data or metadata.
///
/// The query is classified with the connection's own language service, so
/// driver-owned dialects are rated by their driver, in the query mode the run
/// uses. Only the profile setting is enforced here; a server that rejects
/// writes reports them itself, and so does a linked machine, which can rate
/// text this desktop cannot.
fn is_refused_by_read_only_profile(
    connected: &dbflux_core::ConnectedProfile,
    query: &str,
    mode: Option<&str>,
) -> bool {
    if connected.read_only_reason != Some(dbflux_core::ReadOnlyReason::ProfileSetting)
        || connected.profile.runtime.origin.is_some()
    {
        return false;
    }

    let classification = dbflux_core::classify_user_request(
        &connected.connection.metadata().query_language,
        query,
        mode,
        Some(connected.connection.language_service()),
    );

    !matches!(
        classification,
        dbflux_core::ExecutionClassification::Metadata | dbflux_core::ExecutionClassification::Read
    )
}

fn show_read_only_profile_toast(cx: &mut App) {
    let msg = dbflux_i18n::t!("document.code.execution.toast.read_only_profile");
    Toast::error(msg.clone())
        .meta_right(now_hms())
        .action(copy_action(msg))
        .push(cx);
}

pub(super) fn task_target_for_execution(
    profile_id: Uuid,
    connected: &dbflux_core::ConnectedProfile,
    target_db: Option<&str>,
) -> TaskTarget {
    let database = target_db.and_then(|database| {
        (connected.connection.schema_loading_strategy()
            == SchemaLoadingStrategy::ConnectionPerDatabase
            && connected
                .schema
                .as_ref()
                .and_then(|schema| schema.current_database())
                .is_none_or(|current| current != database))
        .then(|| database.to_string())
    });

    TaskTarget {
        profile_id,
        database,
    }
}

impl CodeDocument {
    /// Returns selected text when a non-empty selection exists.
    pub(super) fn selected_query(
        &self,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<String> {
        self.selected_query_text(cx)
    }

    pub(super) fn selected_query_text(&self, cx: &App) -> Option<String> {
        let state = self.editor.input_state.read(cx);
        let ranges = state.selected_nonempty_ranges();
        if ranges.is_empty() {
            return None;
        }
        let fragments = ranges
            .into_iter()
            .filter_map(|range| state.value().get(range).map(str::to_string))
            .collect::<Vec<_>>();
        let text = fragments.join("\n");
        let text = text.trim();
        (!text.is_empty()).then(|| text.to_string())
    }

    /// The text an auto-refresh runs, and whether it is the selection: the
    /// selection when there is one, otherwise the whole buffer, exactly as a
    /// manual run picks it.
    pub(super) fn auto_refresh_query(&self, cx: &App) -> (String, bool) {
        match self.selected_query_text(cx) {
            Some(selection) => (selection, true),
            None => (self.editor.input_state.read(cx).value().to_string(), false),
        }
    }

    pub(super) fn clear_live_output(&mut self) {
        self.execution.live_output = None;
        self.execution._live_output_drain = None;
    }

    fn start_live_output(&mut self, receiver: OutputReceiver, cx: &mut Context<Self>) {
        self.execution.live_output = Some(LiveOutputState::new(receiver));
        self.execution._live_output_drain = Some(cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor()
                    .timer(std::time::Duration::from_millis(150))
                    .await;

                let should_continue = cx.update(|cx| {
                    let Some(entity) = this.upgrade() else {
                        return false;
                    };

                    entity.update(cx, |doc, cx| {
                        let Some(live_output) = doc.execution.live_output.as_mut() else {
                            return false;
                        };

                        let changed = live_output.drain();

                        if changed {
                            cx.notify();
                        }

                        !live_output.is_finished()
                    })
                });

                if !should_continue {
                    break;
                }
            }
        }));
    }

    pub fn run_query(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.run_query_with_origin(ExecutionOrigin::User, window, cx);
    }

    pub(super) fn run_query_with_origin(
        &mut self,
        origin: ExecutionOrigin,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.read_only {
            return;
        }
        if !self.supports_connection_context() {
            self.run_script(origin, window, cx);
            return;
        }
        self.run_query_impl(origin, false, window, cx);
    }

    fn run_query_impl(
        &mut self,
        origin: ExecutionOrigin,
        in_new_tab: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.execution.load_all_rows = None;

        // A selection always runs as-is, without the script confirmation.
        if let Some(query) = self.selected_query(window, cx) {
            self.execution.query_origin = None;
            self.run_query_text(origin, query, in_new_tab, window, cx);
            return;
        }

        let state = self.editor.input_state.read(cx);
        let query = state.value().to_string();
        let cursor = state.cursor();

        // Without a selection, a buffer of several statements runs only the
        // one under the cursor; selecting everything runs the whole script.
        // `statement_start` is the offset of that statement in the buffer,
        // distinct from the `ExecutionOrigin` this run was started with.
        let cursor_statement = statements::cursor_statement(
            self.effective_language(),
            self.split_options(cx),
            &query,
            cursor,
        )
        .and_then(|range| Some((range.start, query.get(range)?.to_string())));

        if let Some((statement_start, statement)) = cursor_statement {
            // A lone BEGIN leaves a transaction open that later runs silently
            // join; a lone COMMIT or ROLLBACK ends nothing the script did.
            if statements::is_transaction_boundary(&statement) {
                let statement_count = statements::script_statement_count(
                    self.effective_language(),
                    self.split_options(cx),
                    &query,
                );
                let line = query
                    .get(..statement_start)
                    .map_or(0, |prefix| prefix.matches('\n').count())
                    + 1;

                self.ask_script_confirm(
                    PendingScriptConfirm {
                        origin,
                        query,
                        in_new_tab,
                        statement_count,
                        cursor_statement: Some(CursorStatement {
                            text: statement,
                            origin: statement_start,
                            line,
                            offers_script: statements::guard_offers_script(
                                self.connection_capabilities(cx),
                            ),
                        }),
                    },
                    window,
                    cx,
                );
                return;
            }

            self.execution.query_origin = Some(statement_start);
            self.run_query_text(origin, statement, in_new_tab, window, cx);
            return;
        }

        self.execution.query_origin = Some(0);

        // A language without a statement splitter, or a buffer with a
        // compound block, runs the whole buffer. When
        // it holds more than one statement and the driver can execute batches,
        // confirm before running the entire script.
        if let Some(statement_count) = self.script_statement_count(&query, cx) {
            self.ask_script_confirm(
                PendingScriptConfirm {
                    origin,
                    query,
                    in_new_tab,
                    statement_count,
                    cursor_statement: None,
                },
                window,
                cx,
            );
            return;
        }

        self.run_query_text(origin, query, in_new_tab, window, cx);
    }

    /// Shows the script confirmation and moves focus into it, off the editor
    /// input, so Enter and Escape resolve it instead of editing the buffer
    /// behind it.
    fn ask_script_confirm(
        &mut self,
        pending: PendingScriptConfirm,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.pending.script_confirm = Some(pending);
        self.script_confirm_focus.focus(None, window, cx);
        cx.notify();
    }

    /// Shows the dangerous query confirmation and moves focus into it, off
    /// the editor input, so Enter and Escape resolve it instead of editing the
    /// buffer behind it.
    pub(super) fn ask_dangerous_query_confirm(
        &mut self,
        pending: PendingDangerousQuery,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let input_focus = pending
            .typed
            .as_ref()
            .map(|typed| typed.input.read(cx).focus_handle(cx));
        self.pending.dangerous_query = Some(pending);
        self.dangerous_query_focus
            .focus(input_focus.as_ref(), window, cx);
        cx.notify();
    }

    /// The connection-name field for a typed confirmation, or `None` when the
    /// connection cannot be named, in which case the statement is refused.
    fn typed_prompt(&self, window: &mut Window, cx: &mut Context<Self>) -> Option<TypedPrompt> {
        let name = self
            .connection_id
            .and_then(|id| {
                dbflux_ui_base::environment_gate::connection_name(self.app_state.read(cx), id)
            })
            .filter(|name| !name.is_empty())?;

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

        Some(TypedPrompt {
            connection_name: name,
            input,
            _subscription: subscription,
        })
    }

    /// Returns the statement count when `query` is a multi-statement script and
    /// the active connection's driver advertises `MULTI_STATEMENT`.
    ///
    /// Returns `None` for a single statement or a driver that cannot execute
    /// batches, in which case no confirmation is shown.
    fn script_statement_count(&self, query: &str, cx: &Context<Self>) -> Option<usize> {
        let count = statements::script_statement_count(
            self.effective_language(),
            self.split_options(cx),
            query,
        );
        if count <= 1 {
            return None;
        }

        let conn_id = self.connection_id?;
        let app_state = self.app_state.read(cx);
        let connected = app_state.connections().get(&conn_id)?;

        let supports_batch = connected
            .connection
            .metadata()
            .capabilities
            .contains(DriverCapabilities::MULTI_STATEMENT);

        supports_batch.then_some(count)
    }

    /// Capabilities of the active connection's driver, `None` without one.
    fn connection_capabilities(&self, cx: &Context<Self>) -> Option<DriverCapabilities> {
        let conn_id = self.connection_id?;
        let app_state = self.app_state.read(cx);
        let connected = app_state.connections().get(&conn_id)?;

        Some(connected.connection.metadata().capabilities)
    }

    pub(super) fn confirm_script_query(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        // Enter confirms the dialog; when it offers only the statement under
        // the cursor, that is what Enter runs.
        let statement_only = self
            .pending
            .script_confirm
            .as_ref()
            .and_then(|pending| pending.cursor_statement.as_ref())
            .is_some_and(|statement| !statement.offers_script);
        if statement_only {
            self.confirm_cursor_statement(window, cx);
            return;
        }

        let Some(pending) = self.pending.script_confirm.take() else {
            return;
        };

        self.script_confirm_focus.restore(cx);
        self.focus(window, cx);
        cx.notify();
        self.execution.query_origin = Some(0);
        self.run_query_text(
            pending.origin,
            pending.query,
            pending.in_new_tab,
            window,
            cx,
        );
    }

    /// Runs only the transaction boundary the script confirmation was raised
    /// for, as a run without the confirmation would have.
    pub(super) fn confirm_cursor_statement(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(pending) = self.pending.script_confirm.take() else {
            return;
        };

        self.script_confirm_focus.restore(cx);
        self.focus(window, cx);
        cx.notify();

        let Some(statement) = pending.cursor_statement else {
            return;
        };

        self.execution.query_origin = Some(statement.origin);
        self.run_query_text(
            pending.origin,
            statement.text,
            pending.in_new_tab,
            window,
            cx,
        );
    }

    pub(super) fn cancel_script_query(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.pending.script_confirm = None;
        self.script_confirm_focus.restore(cx);
        self.focus(window, cx);
        cx.notify();
    }

    pub(super) fn run_query_text(
        &mut self,
        origin: ExecutionOrigin,
        query: String,
        in_new_tab: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.run_query_text_with(
            origin,
            query,
            in_new_tab,
            ReadOnlyEnforcement::None,
            window,
            cx,
        );
    }

    /// Runs `query` with the given read-only enforcement. Only auto-refresh
    /// requests [`ReadOnlyEnforcement::Required`]; every run the user starts
    /// goes through [`Self::run_query_text`].
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn run_query_text_with(
        &mut self,
        origin: ExecutionOrigin,
        query: String,
        in_new_tab: bool,
        read_only: ReadOnlyEnforcement,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        // A confirmation covers the one statement it was typed for, and only
        // this run: the gates below see it, and an early return drops it.
        let confirmation = self.execution.typed_confirmation.take();

        if query.trim().is_empty() {
            Toast::warning(dbflux_i18n::t!("document.code.execution.toast.enter_query"))
                .meta_right(now_hms())
                .push(cx);
            return;
        }

        // Refusing before the dangerous-query check keeps a confirmation from
        // being asked for a statement that cannot run anyway.
        let mode = self.current_source_query_mode_value(cx);
        let refused_by_read_only_profile = self.connection_id.is_some_and(|conn_id| {
            self.app_state
                .read(cx)
                .connections()
                .get(&conn_id)
                .is_some_and(|connected| {
                    is_refused_by_read_only_profile(connected, &query, mode.as_deref())
                })
        });

        if refused_by_read_only_profile {
            show_read_only_profile_toast(cx);
            return;
        }

        let mut typed_required = false;
        if let Some(conn_id) = self.connection_id {
            let gate = QueryGate {
                query: &query,
                warn: true,
                stage: ApprovalStage::Deferred,
                context: serde_json::Value::Null,
                confirmation: confirmation.as_ref(),
            };
            match self.environment_gate_for(conn_id, gate, cx) {
                EnvironmentGate::Proceed | EnvironmentGate::ProceedApproved => {}
                EnvironmentGate::Stop => return,
                EnvironmentGate::NeedsTypedConfirmation => typed_required = true,
            }
        }

        let dangerous_kind = self.connection_id.and_then(|conn_id| {
            self.app_state
                .read(cx)
                .connections()
                .get(&conn_id)
                .and_then(|connected| {
                    connected
                        .connection
                        .language_service()
                        .detect_dangerous(&query)
                })
        });

        // An unattended run never asks for a confirmation; a query that needs
        // one cannot auto-refresh.
        if (dangerous_kind.is_some() || typed_required) && read_only.is_required() {
            self.fall_back_to_manual_refresh(cx);
            return;
        }

        // `Some(kind)` once a dialog has to open: for the dangerous pattern, or
        // for the typed confirmation alone (`Some(None)`).
        let mut ask = None;

        if let Some(kind) = dangerous_kind {
            let is_suppressed = self
                .app_state
                .read(cx)
                .dangerous_query_suppressions()
                .is_suppressed(kind);

            let (effective, allow_redis_flush) = {
                let state = self.app_state.read(cx);
                let effective = state.effective_settings_for_connection(self.connection_id);
                let allow_redis_flush = effective
                    .driver_values
                    .get("allow_flush")
                    .map(|value| value == "true")
                    .unwrap_or(false);

                (effective, allow_redis_flush)
            };

            match evaluate_dangerous_with_effective_settings(
                kind,
                is_suppressed,
                &effective,
                allow_redis_flush,
            ) {
                DangerousAction::Allow => {}
                DangerousAction::Confirm(kind) => ask = Some(Some(kind)),
                DangerousAction::Block(msg) => {
                    let toast_msg = msg.to_string();
                    Toast::error(toast_msg.clone())
                        .meta_right(now_hms())
                        .action(copy_action(toast_msg))
                        .push(cx);
                    return;
                }
            }
        }

        // The rule asks for the connection name even when no dangerous pattern
        // or setting would have asked.
        if typed_required && ask.is_none() {
            ask = Some(dangerous_kind);
        }

        if let Some(kind) = ask {
            let typed = if typed_required {
                let Some(typed) = self.typed_prompt(window, cx) else {
                    if let Some(conn_id) = self.connection_id {
                        self.report_unconfirmed_query(conn_id, &query, cx);
                    }
                    return;
                };
                Some(typed)
            } else {
                None
            };
            self.ask_dangerous_query_confirm(
                PendingDangerousQuery {
                    origin,
                    query,
                    kind,
                    in_new_tab,
                    suppress: false,
                    typed,
                },
                window,
                cx,
            );
            return;
        }

        if let Some(conn_id) = self.connection_id
            && let Some(connected) = self.app_state.read(cx).connections().get(&conn_id)
        {
            let lang = connected.connection.language_service();
            match lang.validate(&query) {
                ValidationResult::Valid => {}
                ValidationResult::SyntaxError(diag) => {
                    let msg = match diag.hint {
                        Some(ref hint) => {
                            crate::labels::syntax_error_with_hint(&diag.message, hint)
                        }
                        None => diag.message,
                    };
                    let toast_msg = msg.to_string();
                    Toast::error(toast_msg.clone())
                        .meta_right(now_hms())
                        .action(copy_action(toast_msg))
                        .push(cx);
                    return;
                }
                ValidationResult::WrongLanguage { message, .. } => {
                    let toast_msg = message.to_string();
                    Toast::error(toast_msg.clone())
                        .meta_right(now_hms())
                        .action(copy_action(toast_msg))
                        .push(cx);
                    return;
                }
            }
        }

        if self.should_show_source_controls(cx) {
            let override_bounds = self.pending.window_override.take();
            let targets = self.current_source_targets(cx);
            let query_mode = self.current_source_query_mode_value(cx);
            // Compute the input-driven fallback eagerly so the precedence rule
            // lives in a single pure helper. The fallback's `Err` is only
            // surfaced when no override is present — a panel-emitted window
            // already has valid bounds and must not be blocked by stale inputs.
            let fallback = self.current_source_context(cx);
            match resolve_source_context(override_bounds, targets, query_mode, fallback) {
                Ok(source) => {
                    self.source.exec_ctx.source = Some(source);
                }
                Err(message) => {
                    self.source.exec_ctx.source = None;
                    let toast_msg = crate::labels::source_window_error_message(message);
                    Toast::error(toast_msg.clone())
                        .meta_right(now_hms())
                        .action(copy_action(toast_msg))
                        .push(cx);
                    return;
                }
            }
        }

        // Consent is read when the user starts the run.
        let usage_ticket = self.capture_usage_ticket(origin, cx);
        self.execution.typed_confirmation = confirmation;
        self.execute_query_internal(usage_ticket, query, in_new_tab, read_only, window, cx);
    }

    /// Applies the connection's environment safety rule to `query` and
    /// returns whether it may run. A refused statement has already been
    /// reported to the user; one that needs a typed confirmation it does not
    /// have is refused too, because only the first gate can ask for it.
    fn environment_rule_allows(
        &self,
        conn_id: Uuid,
        gate: QueryGate<'_>,
        cx: &mut Context<Self>,
    ) -> bool {
        let query = gate.query.to_string();
        match self.environment_gate_for(conn_id, gate, cx) {
            EnvironmentGate::Proceed | EnvironmentGate::ProceedApproved => true,
            EnvironmentGate::Stop => false,
            EnvironmentGate::NeedsTypedConfirmation => {
                self.report_unconfirmed_query(conn_id, &query, cx);
                false
            }
        }
    }

    /// Reports a statement a typed-confirmation rule gates that has no
    /// confirmation, and audits it with the connection's environment.
    fn report_unconfirmed_query(&self, conn_id: Uuid, query: &str, cx: &mut Context<Self>) {
        let classification = self.environment_classification(conn_id, query, cx);

        dbflux_ui_base::environment_gate::report_unconfirmed(
            &self.app_state,
            conn_id,
            classification,
            cx,
        );
    }

    /// How the environment gates classify `query` on `conn_id`: the same
    /// classification as the read-only gate. `None` when the connection is not
    /// connected.
    pub(super) fn environment_classification(
        &self,
        conn_id: Uuid,
        query: &str,
        cx: &Context<Self>,
    ) -> Option<dbflux_core::ExecutionClassification> {
        let mode = self.current_source_query_mode_value(cx);

        self.app_state
            .read(cx)
            .connections()
            .get(&conn_id)
            .map(|connected| {
                dbflux_core::classify_user_request(
                    &connected.connection.metadata().query_language,
                    query,
                    mode.as_deref(),
                    Some(connected.connection.language_service()),
                )
            })
    }

    /// Applies the connection's environment safety rule to `query`.
    fn environment_gate_for(
        &self,
        conn_id: Uuid,
        gate: QueryGate<'_>,
        cx: &mut Context<Self>,
    ) -> EnvironmentGate {
        let QueryGate {
            query,
            warn,
            stage,
            context,
            confirmation,
        } = gate;
        let Some(classification) = self.environment_classification(conn_id, query, cx) else {
            return EnvironmentGate::Proceed;
        };

        dbflux_ui_base::environment_gate::enforce_environment_rule(
            &self.app_state,
            dbflux_ui_base::environment_gate::EnvironmentGateRequest {
                profile_id: conn_id,
                classification,
                tool_id: "query.run",
                payload: serde_json::json!({ "query": query, "context": context }),
                subject: query,
                confirmation,
            },
            warn,
            stage,
            cx,
        )
    }

    #[cfg_attr(not(feature = "telemetry"), allow(unused_variables))]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn execute_query_internal(
        &mut self,
        usage_ticket: Option<super::UsageTicket>,
        query: String,
        in_new_tab: bool,
        read_only: ReadOnlyEnforcement,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.clear_query_error(cx);

        // Taken whether or not it is used, so it never outlives this run.
        let confirmation = self.execution.typed_confirmation.take();

        // A Load all rows run goes back to where its result came from, which
        // may no longer be the document's connection or database.
        let load_all = self
            .execution
            .load_all_rows
            .take()
            .filter(|load_all| load_all.query == query);
        let result_grid = load_all.as_ref().map(|load_all| load_all.grid);
        let rerun_origin = load_all.map(|load_all| load_all.origin);

        let Some(conn_id) = rerun_origin
            .as_ref()
            .map(|origin| origin.connection_id)
            .or(self.connection_id)
        else {
            let msg = dbflux_i18n::t!("document.code.execution.toast.no_active_connection");
            Toast::error(msg.clone())
                .meta_right(now_hms())
                .action(copy_action(msg))
                .push(cx);
            return;
        };

        let (connection, active_database, task_target) = {
            let mode = self.current_source_query_mode_value(cx);
            let connections = self.app_state.read(cx).connections();
            let Some(connected) = connections.get(&conn_id) else {
                let msg = dbflux_i18n::t!("document.code.execution.toast.connection_not_found");
                Toast::error(msg.clone())
                    .meta_right(now_hms())
                    .action(copy_action(msg))
                    .push(cx);
                return;
            };

            if is_refused_by_read_only_profile(connected, &query, mode.as_deref()) {
                show_read_only_profile_toast(cx);
                return;
            }

            if let Some(origin) = &rerun_origin {
                let database = origin.context.database.clone();
                (
                    origin.context.root.clone(),
                    database.clone(),
                    task_target_for_execution(conn_id, connected, database.as_deref()),
                )
            } else {
                let active_database = self
                    .source
                    .exec_ctx
                    .database
                    .clone()
                    .or_else(|| connected.active_database.clone());

                match connected.resolve_connection_for_execution(active_database.as_deref()) {
                    Ok(connection) => (
                        connection,
                        active_database.clone(),
                        task_target_for_execution(conn_id, connected, active_database.as_deref()),
                    ),
                    Err(dbflux_core::ConnectionResolutionError::PendingDatabaseConnection {
                        database,
                    }) => {
                        let msg = dbflux_i18n::t!(
                            "document.code.execution.toast.connecting",
                            database = database
                        );
                        Toast::error(msg.clone())
                            .meta_right(now_hms())
                            .action(copy_action(msg))
                            .push(cx);
                        return;
                    }
                }
            }
        };

        // The last gate: a confirmed dangerous query and a Load all rows run
        // reach this point without passing the one in `run_query_text_with`.
        // It sits after every return that does not execute, because it uses
        // up an approval.
        let approval_context = serde_json::json!({
            "database": active_database,
            "schema": self.source.exec_ctx.schema,
            "container": self.source.exec_ctx.container,
        });
        let gate = QueryGate {
            query: &query,
            warn: false,
            stage: ApprovalStage::Request,
            context: approval_context,
            confirmation: confirmation.as_ref(),
        };
        if !self.environment_rule_allows(conn_id, gate, cx) {
            return;
        }

        let session_context = ExecutionSessionContext {
            root: connection.clone(),
            database: active_database.clone(),
        };
        // A rerun on a context the document has left runs on that context's
        // own connection, so the editor session stays bound where it is.
        let on_session = rerun_origin.is_none()
            || self
                .current_execution_context(cx)
                .is_some_and(|current| current.same_as(&session_context));
        // A rerun keeps the language its result ran in: the editor's language
        // may have changed since, and the rows must come from the same
        // dialect. The new origin carries it on, so later pages inherit it.
        let language = rerun_origin
            .as_ref()
            .map(|origin| origin.language.clone())
            .unwrap_or_else(|| self.effective_language().clone());
        let exec_ctx = rerun_origin
            .map(|origin| origin.exec_ctx)
            .unwrap_or_else(|| self.source.exec_ctx.clone());
        let origin = ResultOrigin {
            connection_id: conn_id,
            context: session_context.clone(),
            exec_ctx: exec_ctx.clone(),
            language: language.clone(),
        };

        if on_session {
            self.execution_session_context = Some(session_context);
        }
        self.clear_live_output();
        self.result_tabs.run_in_new_tab = in_new_tab;

        let description = dbflux_core::truncate_string_safe(query.trim(), 80);
        let uses_isolated_session = on_session && connection.execution_session_factory().is_some();
        let (task_id, cancel_token) = self.runner.start_primary_query_for_target(
            description,
            task_target.clone(),
            (!uses_isolated_session).then(|| connection.clone()),
            cx,
        );
        self.app_state.update(cx, |state, _cx| {
            state.set_task_query_text(task_id, query.trim());
        });

        let exec_id = Uuid::new_v4();
        let record = ExecutionRecord {
            id: exec_id,
            started_at: Instant::now(),
            finished_at: None,
            result: None,
            error: None,
            rows_affected: None,
            is_script: false,
        };
        self.execution.execution_history.push(record);
        self.execution.active_execution_index = Some(self.execution.execution_history.len() - 1);
        self.execution.active_query_task = Some(ActiveQueryTask { task_id });

        self.state = DocumentState::Executing;
        cx.emit(DocumentEvent::ExecutionStarted);
        cx.notify();

        // Drivers that cannot enforce a row budget refuse a request that carries
        // one, so the editor's cap goes only to the connections that advertise
        // the enforcement; the others run the query with no cap at all.
        let row_limit = enforces_request_row_limit(connection.as_ref()).then(|| {
            if result_grid.is_some() {
                usize::MAX
            } else {
                self.app_state.read(cx).general_settings().editor_row_limit
            }
        });

        let session_database = active_database.clone();
        let mut request = query_request_for_execution(
            query.clone(),
            active_database,
            &exec_ctx,
            language,
            row_limit,
        );

        // A failure position is relative to the text the driver received, so
        // it can be marked only when that text is exactly what the buffer
        // holds where the run started (time macros, for one, change it).
        let sent_buffer_start = (result_grid.is_none() && request.sql == query)
            .then(|| self.sent_text_start(&query, cx))
            .flatten();

        // Governance ceiling for a driver-dispatched multi-statement script
        // (see `QueryRequest::confirmed_ceiling`). Reusing `detect_dangerous`
        // here — rather than threading the earlier `run_query_text` call's
        // result through `pending` — keeps this a pure re-derivation from
        // the query text and connection, with no extra state to go stale.
        // Any dangerous kind reaching this point was already either
        // confirmed by the user or explicitly allowed by settings, so it is
        // safe to raise the ceiling; an absent dangerous kind leaves the
        // ceiling `None`, which the driver defaults to the restrictive
        // `Read`. This never branches on a concrete driver id — the
        // downstream driver decides whether the ceiling even applies to it.
        let confirmed_ceiling = self
            .app_state
            .read(cx)
            .connections()
            .get(&conn_id)
            .and_then(|connected| {
                connected
                    .connection
                    .language_service()
                    .detect_dangerous(&query)
                    .map(confirmed_ceiling_for_dangerous)
            });
        if let Some(ceiling) = confirmed_ceiling {
            request = request.with_confirmed_ceiling(ceiling);
        }
        request = request.with_read_only(read_only);

        // Capture audit_service, task_target, and started_at before spawning so we can emit
        // audit events even if the document is closed before the deferred task runs.
        let audit_service = self.app_state.read(cx).audit_service().clone();
        let task_target_for_audit = task_target.clone();
        let started_at = Instant::now();
        let query_for_cancel = query.clone();

        // Capture honest connection metadata (connection_id string + driver_id) before spawn
        // so we can emit proper fallback events without needing cx in the async block.
        let fallback_conn_id = Some(conn_id.to_string());
        let fallback_driver_id = self
            .app_state
            .read(cx)
            .connections()
            .get(&conn_id)
            .map(|c| c.profile.driver_id())
            .unwrap_or_default();
        // The row names the decision the gate took, so it takes the class the
        // gate rated.
        let classification = self.environment_classification(conn_id, &query, cx);
        let fallback_environment = self
            .app_state
            .read(cx)
            .environment_audit(conn_id, classification);

        let session_binding = self.execution_session.clone();
        let session_generation = session_binding.current_generation();
        let invalidation_app_state = self.app_state.clone();
        let task = cx.background_executor().spawn({
            let connection = connection.clone();
            let session_binding = session_binding.clone();
            let dispatch_token = cancel_token.clone();
            async move {
                // The editor is released as soon as its task is cancelled, so a
                // cancel that lands before this worker runs must keep the
                // statement from reaching the database at all.
                let execution = if dispatch_token.is_cancelled() {
                    None
                } else if on_session {
                    session_binding.execute_unless_cancelled(
                        connection,
                        session_database,
                        &request,
                        &dispatch_token,
                    )
                } else {
                    Some(super::execution_session::SessionExecution {
                        result: connection.execute(&request),
                        isolated: false,
                    })
                };

                match execution {
                    Some(execution) => (true, execution),
                    None => {
                        let skipped = super::execution_session::SessionExecution {
                            result: Err(DbError::Cancelled),
                            isolated: false,
                        };
                        (false, skipped)
                    }
                }
            }
        });

        cx.spawn(async move |this, cx| {
            let (dispatched, session_execution) = task.await;
            let session_isolated = session_execution.isolated;
            let result = session_execution.result;

            // The statement reached the database whether or not it succeeded
            // (a SQL Server batch commits a DDL statement before a later error)
            // and whether or not the editor still wants its result, so the
            // cache is dropped before the result can be discarded.
            if dispatched {
                cx.update(|cx| {
                    Self::drop_cached_details_after_ddl(
                        &invalidation_app_state,
                        Some(conn_id),
                        &query,
                        cx,
                    );
                });
            }

            if cancel_token.is_cancelled() && session_isolated {
                // Local task cancellation does not cancel the remote isolated session. Wait for
                // the completed operation, then retire only that session in the background.
                let cleanup_binding = session_binding.clone();
                let cleanup = cx
                    .background_executor()
                    .spawn(async move {
                        let generation = cleanup_binding.invalidate();
                        cleanup_binding.close_invalidated(generation)
                    })
                    .await;
                if let Err(error) = cleanup {
                    dbflux_ui_base::user_error::report_error_async(
                        dbflux_ui_base::user_error::UserFacingError::new(
                            dbflux_ui_base::user_error::ErrorKind::Driver,
                            "Could not confirm cleanup of the cancelled isolated query",
                        )
                        .with_cause(error.to_string()),
                        cx,
                    );
                }

                // The worker has finished, so the task settles here whether or
                // not the editor is still open to process the result.
                cx.update(|cx| {
                    crate::task_runner::settle_task_after_cancel(
                        &invalidation_app_state,
                        task_id,
                        &result,
                        cx,
                    );
                });
            } else if cancel_token.is_cancelled() {
                log::info!("Query was cancelled, discarding result");

                // The cleanup rolls back the connection's transaction. A query
                // that never reached the driver left nothing to undo, and a
                // statement whose cancel the driver refused was not stopped:
                // rolling back would discard a transaction the user opened.
                let cancel_accepted = cx.update(|cx| {
                    crate::task_runner::driver_accepted_cancel(&invalidation_app_state, task_id, cx)
                });
                if dispatched
                    && cancel_accepted
                    && let Err(error) = connection.cleanup_after_cancel()
                {
                    log::warn!("Cleanup after cancel failed: {error}");
                }

                cx.update(|cx| {
                    crate::task_runner::settle_task_after_cancel(
                        &invalidation_app_state,
                        task_id,
                        &result,
                        cx,
                    );
                });
            }

            // A statement the driver did not stop keeps its own result: the
            // shared path discards it, the isolated one publishes it below.
            if cancel_token.is_cancelled()
                && (!session_isolated || matches!(result, Err(DbError::Cancelled)))
            {
                let inner_result = this.update(cx, |doc, cx| {
                    doc.complete_cancelled_query(
                        task_id,
                        exec_id,
                        &task_target_for_audit,
                        Some(query_for_cancel),
                        &result,
                        cx,
                    );
                });
                if inner_result.is_err() {
                    let ts_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as i64)
                        .unwrap_or(0);
                    let duration_ms = started_at.elapsed().as_millis() as i64;
                    let details_json = serde_json::json!({ "query": query }).to_string();
                    let audit = super::cancel_audit::audit_for_cancelled_run(&result, false);
                    let severity = match audit.outcome {
                        EventOutcome::Failure => EventSeverity::Error,
                        EventOutcome::Success => EventSeverity::Info,
                        _ => EventSeverity::Warn,
                    };
                    let mut event =
                        EventRecord::new(ts_ms, severity, EventCategory::Query, audit.outcome)
                            .with_typed_action(audit.action)
                            .with_summary(&audit.summary)
                            .with_connection_context(
                                fallback_conn_id.clone().unwrap_or_default(),
                                task_target_for_audit.database.clone().unwrap_or_default(),
                                fallback_driver_id.clone(),
                            )
                            .with_details_json(details_json)
                            .with_environment(fallback_environment.as_ref());
                    event.error_message = audit.error;
                    event.source_id = EventSourceId::Local;
                    event.actor_type = EventActorType::User;
                    event.duration_ms = Some(duration_ms);
                    if let Err(error) = audit_service.record(event) {
                        log::warn!(
                            "Failed to emit cancelled query audit event via fallback: {error}"
                        );
                    }
                }
                return;
            }

            if !cancel_token.is_cancelled()
                && on_session
                && !session_binding.is_current_generation(session_generation)
            {
                #[expect(
                    clippy::let_underscore_must_use,
                    reason = "legacy discard; handle the Result with ?, log_err or report_error"
                )]
                let _ = this.update(cx, |doc, cx| {
                    doc.discard_stale_query(task_id, exec_id, cx);
                });
                return;
            }

            // Emit fallback when entity is gone AND result delivery fails.
            // When entity is gone, process_pending_result never runs → emit directly.
            //
            // Extract outcome details BEFORE moving result into the closure so we can
            // emit the correct success/failure event when the entity is already gone.
            let (outcome, severity, summary, error_detail, action) = match &result {
                Ok(qr) => {
                    let affected_rows = qr.affected_rows.unwrap_or(qr.rows.len() as u64);
                    let rows_label = if qr.affected_rows.is_some() {
                        "affected"
                    } else {
                        "returned"
                    };
                    let summary = format!(
                        "Query executed successfully: {} rows {}",
                        affected_rows, rows_label
                    );
                    (
                        EventOutcome::Success,
                        EventSeverity::Info,
                        summary,
                        None,
                        audit_actions::QUERY_EXECUTE,
                    )
                }
                Err(e) => {
                    let summary = format!("Query failed: {}", e);
                    (
                        EventOutcome::Failure,
                        EventSeverity::Error,
                        summary,
                        Some(e.to_string()),
                        audit_actions::QUERY_EXECUTE_FAILED,
                    )
                }
            };

            // Compute duration before result is consumed by the closure.
            let duration_ms = started_at.elapsed().as_millis() as i64;

            // Capture query text before it gets moved into PendingQueryResult so we can
            // use it in the fallback event if needed.
            let query_text = query.clone();

            let inner_result = this.update(cx, |doc, cx| {
                // A cancelled isolated run skipped the generation check above, so
                // it publishes only while it is still the editor's latest run.
                if cancel_token.is_cancelled() && !doc.is_latest_execution(exec_id) {
                    doc.discard_superseded_result(exec_id);
                    return;
                }

                doc.pending.result = Some(PendingQueryResult {
                    task_id,
                    exec_id,
                    query,
                    result,
                    sent_buffer_start,
                    is_script: false,
                    read_only,
                    result_grid,
                    origin: Some(origin),
                    #[cfg(feature = "telemetry")]
                    usage_ticket,
                    #[cfg(feature = "telemetry")]
                    usage_success: true,
                    #[cfg(feature = "telemetry")]
                    usage_cancel: cancel_token,
                    #[cfg(feature = "telemetry")]
                    usage_session_generation: on_session.then_some(session_generation),
                });
                cx.notify();
            });

            // Fallback fires if the entity is gone (this.update failed). If this.update
            // succeeded, the entity is alive and process_pending_result will emit via the
            // normal path — no second probe needed. This avoids both double-logging and
            // the overhead of a separate cx.update call.
            if inner_result.is_err() {
                // Entity is gone; process_pending_result won't run. Emit via fallback so the event
                // is not silently dropped.
                let ts_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);

                let details_json = serde_json::json!({ "query": query_text }).to_string();

                let mut event = EventRecord::new(ts_ms, severity, EventCategory::Query, outcome)
                    .with_typed_action(action)
                    .with_summary(&summary)
                    .with_connection_context(
                        fallback_conn_id.clone().unwrap_or_default(),
                        task_target_for_audit.database.clone().unwrap_or_default(),
                        fallback_driver_id.clone(),
                    )
                    .with_details_json(details_json)
                    .with_environment(fallback_environment.as_ref());
                event.source_id = EventSourceId::Local;
                event.actor_type = EventActorType::User;
                event.duration_ms = Some(duration_ms);
                if let Some(err) = error_detail {
                    event.error_message = Some(err);
                }
                if let Err(e) = audit_service.record(event) {
                    log::warn!("Failed to emit query audit event via fallback: {}", e);
                }
            }
        })
        .detach();
    }

    pub(super) fn confirm_dangerous_query(
        &mut self,
        suppress: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        // The name must match before anything else happens, whichever key or
        // button asked, so a premature Enter leaves the dialog as it was.
        let confirmation = match self.pending.dangerous_query.as_ref() {
            None => return,
            Some(pending) => match pending.typed.as_ref() {
                None => None,
                Some(typed) => {
                    let Some(confirmation) = TypedConfirmation::from_input(
                        &typed.connection_name,
                        &typed.input,
                        pending.query.clone(),
                        cx,
                    ) else {
                        return;
                    };
                    Some(confirmation)
                }
            },
        };

        let Some(pending) = self.pending.dangerous_query.take() else {
            return;
        };

        if let Some(kind) = pending.kind {
            if suppress && pending.typed.is_none() {
                self.app_state.update(cx, |state, _| {
                    state
                        .dangerous_query_suppressions_mut()
                        .set_suppressed(kind);
                });
            }

            // Emit audit event for dangerous query confirmation
            self.emit_dangerous_query_audit_event(cx, kind);
        }

        self.dangerous_query_focus.restore(cx);
        self.focus(window, cx);
        cx.notify();

        // A statement confirmed only for its environment goes back through
        // the normal run, so validation and the source context still apply.
        if pending.kind.is_none() {
            self.execution.typed_confirmation = confirmation;
            self.run_query_text_with(
                pending.origin,
                pending.query,
                pending.in_new_tab,
                ReadOnlyEnforcement::None,
                window,
                cx,
            );
            return;
        }

        let usage_ticket = self.capture_usage_ticket(pending.origin, cx);
        self.execution.typed_confirmation = confirmation;
        self.execute_query_internal(
            usage_ticket,
            pending.query,
            pending.in_new_tab,
            ReadOnlyEnforcement::None,
            window,
            cx,
        );
    }

    fn complete_cancelled_query(
        &mut self,
        task_id: dbflux_core::TaskId,
        exec_id: Uuid,
        target: &TaskTarget,
        query: Option<String>,
        result: &Result<dbflux_core::QueryResult, DbError>,
        cx: &mut Context<Self>,
    ) {
        // Determine if this is a script execution by looking up the record
        let is_script = match self
            .execution
            .execution_history
            .iter()
            .find(|r| r.id == exec_id)
        {
            Some(r) => r.is_script,
            None => {
                log::warn!(
                    "Execution record not found for exec_id={}, cannot determine is_script, defaulting to false",
                    exec_id
                );
                false
            }
        };

        if let Some(record) = self
            .execution
            .execution_history
            .iter_mut()
            .find(|record| record.id == exec_id)
        {
            record.finished_at = Some(Instant::now());
        }

        let is_active_task = self
            .execution
            .active_query_task
            .as_ref()
            .is_some_and(|task| task.task_id == task_id);

        if is_active_task {
            self.runner.clear_primary(task_id);
            self.execution.active_query_task = None;
            self.state = DocumentState::Clean;
        }

        if let Some(database) = target.database.as_deref() {
            self.app_state.update(cx, |state, cx| {
                if state.remove_database_connection(target.profile_id, database) {
                    cx.emit(AppStateChanged);
                }
            });
        }

        if is_active_task {
            cx.emit(DocumentEvent::ExecutionFinished);
            cx.emit(DocumentEvent::MetaChanged);
            cx.notify();
        }

        // Emit audit event for cancelled execution with correct category
        let duration_ms = self
            .execution
            .execution_history
            .iter()
            .find(|r| r.id == exec_id)
            .and_then(|r| {
                r.finished_at
                    .map(|finished| finished.saturating_duration_since(r.started_at))
            })
            .map(|d| d.as_millis() as i64);

        let audit = super::cancel_audit::audit_for_cancelled_run(result, is_script);

        self.emit_audit_event(
            cx,
            if is_script {
                EventCategory::Script
            } else {
                EventCategory::Query
            },
            audit.action,
            audit.outcome,
            audit.summary,
            query.as_deref(),
            duration_ms,
            audit.error.as_deref(),
            None,
        );
    }

    fn is_latest_execution(&self, exec_id: Uuid) -> bool {
        self.execution
            .execution_history
            .last()
            .is_some_and(|record| record.id == exec_id)
    }

    /// Records that a cancelled run's result was dropped because a newer run
    /// owns the editor; the document state, grid and pending result are the
    /// newer run's and stay untouched.
    fn discard_superseded_result(&mut self, exec_id: Uuid) {
        if let Some(record) = self
            .execution
            .execution_history
            .iter_mut()
            .find(|record| record.id == exec_id)
        {
            record.finished_at.get_or_insert_with(Instant::now);
            record.error = Some("Execution result discarded after a newer query started".into());
        }
    }

    fn discard_stale_query(
        &mut self,
        task_id: dbflux_core::TaskId,
        exec_id: Uuid,
        cx: &mut Context<Self>,
    ) {
        if let Some(record) = self
            .execution
            .execution_history
            .iter_mut()
            .find(|record| record.id == exec_id)
        {
            record.finished_at = Some(Instant::now());
            record.error = Some("Execution result discarded after context changed".to_string());
        }
        if self
            .execution
            .active_query_task
            .as_ref()
            .is_some_and(|task| task.task_id == task_id)
        {
            self.runner.clear_primary(task_id);
            self.execution.active_query_task = None;
            self.state = DocumentState::Clean;
            cx.emit(DocumentEvent::ExecutionFinished);
            cx.emit(DocumentEvent::MetaChanged);
            cx.notify();
        }
    }

    pub(super) fn cancel_dangerous_query(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.pending.dangerous_query = None;
        self.dangerous_query_focus.restore(cx);
        self.focus(window, cx);
        cx.notify();
    }

    /// Fans a script run's dispatch ledger (`metadata_extra["script_operations"]`,
    /// a JSON array shaped by `dbflux_js`/the driver — see
    /// `ScriptLedgerEntry`) into one `EventRecord` per entry, all sharing
    /// `correlation_id`. Keyed on the generic field name only; no driver-id
    /// branching.
    fn emit_script_operation_events(
        &self,
        cx: &Context<Self>,
        correlation_id: Uuid,
        ledger: &[serde_json::Value],
    ) {
        let Some(conn_id) = self.connection_id else {
            return;
        };
        let Some((database_name, driver_id)) = self
            .app_state
            .read(cx)
            .connections()
            .get(&conn_id)
            .map(|c| {
                let db = self
                    .source
                    .exec_ctx
                    .database
                    .clone()
                    .or(c.active_database.clone());
                (db.unwrap_or_default(), c.profile.driver_id())
            })
        else {
            return;
        };

        let audit_service = self.app_state.read(cx).audit_service().clone();
        let environment = self.app_state.read(cx).environment_audit(conn_id, None);
        let ts_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        for entry in ledger {
            let failed = entry.get("outcome").and_then(|v| v.as_str()) == Some("failed");
            let outcome = if failed {
                EventOutcome::Failure
            } else {
                EventOutcome::Success
            };
            let action = if failed {
                audit_actions::QUERY_EXECUTE_FAILED
            } else {
                audit_actions::QUERY_EXECUTE
            };
            let severity = if failed {
                EventSeverity::Error
            } else {
                EventSeverity::Info
            };
            let method = entry.get("method").and_then(|v| v.as_str()).unwrap_or("");

            let mut event = EventRecord::new(ts_ms, severity, EventCategory::Query, outcome)
                .with_typed_action(action)
                .with_summary(format!("Script operation .{method}()"))
                .with_connection_context(
                    conn_id.to_string(),
                    database_name.clone(),
                    driver_id.clone(),
                )
                .with_origin(EventOrigin::local())
                .with_correlation_id(correlation_id.to_string())
                .with_details_json(entry.to_string())
                .with_environment(environment.as_ref());

            if let Some(message) = entry.get("message").and_then(|v| v.as_str()) {
                event.error_message = Some(message.to_string());
            }

            if let Err(e) = audit_service.record(event) {
                log::warn!("Failed to emit script operation audit event: {}", e);
            }
        }
    }

    /// Process pending query selected from history modal (called from render).
    pub(super) fn process_pending_set_query(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(selected) = self.pending.set_query.take() else {
            return;
        };

        self.editor
            .input_state
            .update(cx, |state, cx| state.set_value(&selected.sql, window, cx));
        // `set_value` emits no `Change`, so the statement gutter is refreshed
        // here rather than by the edit handler.
        self.refresh_statements(cx);

        if let Some(name) = selected.name {
            self.title = name;
        }

        self.editor.saved_query_id = selected.saved_query_id;

        self.focus_mode = SqlQueryFocus::Editor;

        cx.emit(DocumentEvent::MetaChanged);
        cx.notify();
    }

    pub(super) fn process_pending_auto_refresh(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self.pending.auto_refresh {
            return;
        }

        self.pending.auto_refresh = false;

        if !self.can_auto_refresh(cx) {
            self.fall_back_to_manual_refresh(cx);
            return;
        }

        self.execution.load_all_rows = None;
        let (query, from_selection) = self.auto_refresh_query(cx);
        self.execution.query_origin = if from_selection { None } else { Some(0) };
        self.run_query_text_with(
            ExecutionOrigin::Automatic,
            query,
            false,
            ReadOnlyEnforcement::Required,
            window,
            cx,
        );
    }

    #[cfg_attr(not(feature = "telemetry"), allow(unused_variables))]
    pub(super) fn capture_usage_ticket(
        &mut self,
        origin: ExecutionOrigin,
        cx: &mut Context<Self>,
    ) -> Option<super::UsageTicket> {
        #[cfg(feature = "telemetry")]
        {
            if origin != ExecutionOrigin::User {
                return None;
            }
            self.app_state.update(cx, |state, _| {
                let source = state.telemetry_usage_source(chrono::Utc::now())?;
                match source.ticket() {
                    Ok(ticket) => ticket,
                    Err(error) => {
                        log::warn!("Usage ticket capture failed: {error:?}");
                        None
                    }
                }
            })
        }
        #[cfg(not(feature = "telemetry"))]
        {
            None
        }
    }

    /// Turns auto-refresh off and tells the user why: the query cannot run
    /// unattended under read-only enforcement.
    fn fall_back_to_manual_refresh(&mut self, cx: &mut Context<Self>) {
        self.refresh.refresh_policy = dbflux_core::RefreshPolicy::Manual;
        self.refresh._refresh_timer = None;
        self.refresh.refresh_dropdown.update(cx, |dd, cx| {
            dd.set_selected_index(Some(dbflux_core::RefreshPolicy::Manual.index()), cx);
        });
        Toast::warning(dbflux_i18n::t!(
            "document.code.execution.toast.auto_refresh_blocked"
        ))
        .meta_right(now_hms())
        .push(cx);
    }

    /// Process pending query result (called from render where we have window access).
    /// A statement that changes the schema changes tables the parser does not
    /// name, so the connection's cached table details are dropped whole. SQL
    /// classifies `ALTER` and `DROP` as destructive, not as admin DDL, so the
    /// destructive class counts too.
    fn drop_cached_details_after_ddl(
        app_state: &Entity<AppStateEntity>,
        connection_id: Option<Uuid>,
        query: &str,
        cx: &mut App,
    ) {
        let Some(connection_id) = connection_id else {
            return;
        };

        let is_ddl = app_state
            .read(cx)
            .connections()
            .get(&connection_id)
            .is_some_and(|connected| {
                matches!(
                    dbflux_core::classify_user_query(
                        &connected.connection.metadata().query_language,
                        query,
                        Some(connected.connection.language_service()),
                    ),
                    dbflux_core::ExecutionClassification::AdminSafe
                        | dbflux_core::ExecutionClassification::Admin
                        | dbflux_core::ExecutionClassification::AdminDestructive
                        | dbflux_core::ExecutionClassification::Destructive
                )
            });

        if is_ddl {
            app_state.update(cx, |state, _| {
                state.clear_table_details(connection_id);
            });
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn process_pending_result(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(pending) = self.pending.result.take() else {
            return;
        };

        #[cfg(feature = "telemetry")]
        let usage_current = !pending.usage_cancel.is_cancelled()
            && pending
                .usage_session_generation
                .is_none_or(|generation| self.execution_session.is_current_generation(generation))
            && self
                .execution
                .active_execution_index
                .and_then(|index| self.execution.execution_history.get(index))
                .is_some_and(|record| record.id == pending.exec_id && record.finished_at.is_none());

        self.clear_live_output();
        self.state = DocumentState::Clean;

        let Some(record) = self
            .execution
            .execution_history
            .iter_mut()
            .find(|r| r.id == pending.exec_id)
        else {
            return;
        };

        record.finished_at = Some(Instant::now());

        // Compute duration before we start borrowing self for other operations
        let duration_ms = record
            .finished_at
            .map(|finished| finished.saturating_duration_since(record.started_at))
            .map(|d| d.as_millis() as i64);

        let is_script = pending.is_script;
        let read_only_refused = pending.read_only.is_required()
            && matches!(pending.result, Err(DbError::NotSupported(_)));

        match pending.result {
            Ok(mut qr) => {
                if !is_script {
                    crate::result_warnings::handoff_sql_editor_result(&mut qr, |warning| {
                        warning.report(cx)
                    });
                }

                self.runner.complete_primary(pending.task_id, cx);

                // Use affected_rows when available (INSERT/UPDATE/DELETE), otherwise rows.len() (SELECT)
                let affected_rows = qr.affected_rows;
                let row_count = affected_rows.unwrap_or(qr.rows.len() as u64);
                let execution_time = qr.execution_time;

                // Extract driver-provided audit fields before the result is moved into Arc.
                let metadata_extra = qr.metadata_extra.clone();

                record.rows_affected = Some(row_count);
                let arc_result = Arc::new(qr);
                record.result = Some(arc_result.clone());

                let (database, connection_name) = self
                    .connection_id
                    .and_then(|id| self.app_state.read(cx).connections().get(&id))
                    .map(|c| {
                        let db = self
                            .source
                            .exec_ctx
                            .database
                            .clone()
                            .or(c.active_database.clone());
                        (db, Some(c.profile.name.clone()))
                    })
                    .unwrap_or((None, None));

                let history_entry = HistoryEntry::new(
                    pending.query.clone(),
                    database,
                    connection_name,
                    execution_time,
                    Some(row_count as usize),
                );
                self.app_state.update(cx, |state, _| {
                    state.add_history_entry(history_entry);
                });

                // A statement that returned no result set has nothing to read:
                // it opens no tab and leaves the result the user is reading the
                // way it is, rather than replacing a visible SELECT with an
                // empty grid. A toast and `CodeDocument::status_segments`
                // report its outcome instead.
                let shows_result = Self::shows_a_result(&arc_result, is_script);

                let script_failed = metadata_extra
                    .as_ref()
                    .is_some_and(|extra| extra.contains_key("script_failure"));

                // Only auto-refresh requires read-only enforcement, and it
                // must not toast on every tick.
                if !shows_result && !script_failed && !pending.read_only.is_required() {
                    Self::confirm_statement_outcome(&arc_result, cx);
                }

                if shows_result {
                    self.setup_data_grid(
                        arc_result,
                        pending.query.clone(),
                        pending.result_grid,
                        pending.origin,
                        window,
                        cx,
                    );
                } else {
                    // Nothing consumed the request, so the next run must not
                    // inherit it.
                    self.result_tabs.run_in_new_tab = false;
                }

                #[cfg(feature = "telemetry")]
                if usage_current
                    && pending.usage_success
                    && metadata_extra
                        .as_ref()
                        .is_none_or(|extra| extra.get("script_failure").is_none())
                    && let Some(ticket) = pending.usage_ticket
                {
                    let feature = if is_script {
                        dbflux_core::observability::usage::UsageFeature::ScriptRun
                    } else {
                        dbflux_core::observability::usage::UsageFeature::QueryRun
                    };
                    if let Err(error) = ticket.record(feature) {
                        log::warn!("Usage completion failed: {error:?}");
                    }
                    if !is_script
                        && self.connection_origin(cx).is_some()
                        && let Err(error) = ticket
                            .record(dbflux_core::observability::usage::UsageFeature::RemoteQuery)
                    {
                        log::warn!("Usage completion failed: {error:?}");
                    }
                }

                if shows_result && self.layout == SqlQueryLayout::EditorOnly {
                    self.layout = SqlQueryLayout::Split;
                }

                // Only flip the internal focus_mode to Results when the user is
                // not actively typing in the editor input. Otherwise the GPUI
                // focus stays on the input but our key-routing thinks Results
                // is active, so Workspace::on_key_down sends single-letter keys
                // (l, r, o, x, …) through the Results keymap layer and steals
                // them from the editor.
                let input_focused = self
                    .editor
                    .input_state
                    .read(cx)
                    .focus_handle(cx)
                    .is_focused(window);
                if shows_result && !input_focused {
                    self.focus_mode = SqlQueryFocus::Results;
                }

                // Emit audit event for successful execution (query or script)
                let summary = if is_script {
                    "Script executed successfully".to_string()
                } else {
                    // Distinguish between mutation row counts and SELECT result counts
                    let rows_label = if affected_rows.is_some() {
                        "affected"
                    } else {
                        "returned"
                    };
                    format!(
                        "Query executed successfully: {} rows {}",
                        row_count, rows_label
                    )
                };

                if is_script {
                    self.emit_audit_event(
                        cx,
                        EventCategory::Script,
                        audit_actions::SCRIPT_EXECUTE,
                        EventOutcome::Success,
                        summary,
                        Some(&pending.query),
                        duration_ms,
                        None,
                        None,
                    );
                } else {
                    self.emit_audit_event(
                        cx,
                        EventCategory::Query,
                        audit_actions::QUERY_EXECUTE,
                        EventOutcome::Success,
                        summary,
                        Some(&pending.query),
                        duration_ms,
                        None,
                        metadata_extra.as_ref(),
                    );
                }

                // A driver-dispatched multi-statement script (currently only
                // MongoDB's JS engine) carries its own dispatch ledger under
                // the generic `script_operations`/`script_failure` keys.
                // Fan the ledger into one audit row per dispatched operation
                // sharing this run's correlation id, and route a mid-script
                // failure through the same seam every other user-facing
                // driver failure uses. This is the ONLY catch site for
                // `script_failure` — the driver never toasts and the engine
                // never reports.
                if let Some(extra) = metadata_extra.as_ref() {
                    if let Some(script_operations) =
                        extra.get("script_operations").and_then(|v| v.as_array())
                    {
                        self.emit_script_operation_events(cx, pending.exec_id, script_operations);
                    }

                    if let Some(failure) = extra.get("script_failure") {
                        let message = failure
                            .get("message")
                            .and_then(|v| v.as_str())
                            .unwrap_or("script execution failed")
                            .to_string();

                        self.state = DocumentState::Error;
                        dbflux_ui_base::user_error::report_error(
                            dbflux_ui_base::user_error::UserFacingError::from_formatted(
                                dbflux_ui_base::user_error::ErrorKind::Driver,
                                dbflux_core::FormattedError::new(message),
                            ),
                            cx,
                        );
                    }
                }
            }
            Err(e) => {
                self.runner.fail_primary(pending.task_id, e.to_string(), cx);

                let error_msg = e.to_string();
                record.error = Some(error_msg.clone());

                self.state = DocumentState::Error;
                let has_marker =
                    self.mark_failed_query(&pending.query, pending.sent_buffer_start, &e, cx);

                // A read-only refusal on an unattended run is expected: the
                // fallback to Manual below tells the user, so it is not shown
                // as a failed query.
                if !read_only_refused {
                    let title: SharedString = if is_script {
                        dbflux_i18n::t!("document.code.execution.result_title.script_failed").into()
                    } else {
                        dbflux_i18n::t!("document.code.execution.result_title.query_failed").into()
                    };
                    let now = dbflux_core::chrono::Local::now()
                        .format("%H:%M:%S")
                        .to_string();
                    let copy_payload = error_msg.clone();

                    // Pull structured info (code, message, detail, hint) from
                    // FormattedError when the driver provided it; fall back to
                    // the to_string() form otherwise.
                    let mut toast = match e.formatted() {
                        Some(f) => {
                            let mut t = dbflux_ui_base::toast::Toast::error(title)
                                .meta_right(now)
                                .body(f.message.clone());
                            if let Some(code) = f.code.as_ref() {
                                t = t.subtitle(format!("ERROR {}", code));
                            }
                            if let Some(detail) = f.detail.as_ref() {
                                t = t.details(detail.clone());
                            }
                            if let Some(hint) = f.hint.as_ref() {
                                t = t.code_block(format!("HINT: {}", hint));
                            }
                            t.collapsible()
                        }
                        None => dbflux_ui_base::toast::Toast::error(title)
                            .meta_right(now)
                            .body(error_msg.clone()),
                    };

                    toast = toast.action(
                        dbflux_ui_base::toast::ToastAction::new(
                            "copy-error",
                            dbflux_i18n::t!("document.code.execution.copy_error"),
                        )
                        .primary()
                        .on_click(move |cx: &mut App| {
                            cx.write_to_clipboard(gpui::ClipboardItem::new_string(
                                copy_payload.clone(),
                            ));
                        }),
                    );
                    if has_marker {
                        toast = toast.action(self.go_to_error_action(cx));
                    }
                    toast.push(cx);
                }
                let _ = window;

                // Emit audit event for failed execution
                let summary = if is_script {
                    format!("Script failed: {}", error_msg)
                } else {
                    format!("Query failed: {}", error_msg)
                };

                if is_script {
                    self.emit_audit_event(
                        cx,
                        EventCategory::Script,
                        audit_actions::SCRIPT_EXECUTE_FAILED,
                        EventOutcome::Failure,
                        summary,
                        Some(&pending.query),
                        duration_ms,
                        Some(&error_msg),
                        None,
                    );
                } else {
                    self.emit_audit_event(
                        cx,
                        EventCategory::Query,
                        audit_actions::QUERY_EXECUTE_FAILED,
                        EventOutcome::Failure,
                        summary,
                        Some(&pending.query),
                        duration_ms,
                        Some(&error_msg),
                        None,
                    );
                }

                if read_only_refused {
                    self.fall_back_to_manual_refresh(cx);
                }
            }
        }

        if self
            .execution
            .active_query_task
            .as_ref()
            .is_some_and(|task| task.task_id == pending.task_id)
        {
            self.execution.active_query_task = None;
        }

        cx.emit(DocumentEvent::ExecutionFinished);
        cx.emit(DocumentEvent::MetaChanged);
    }

    /// Shows `result` in a new tab, or in place of the tab holding
    /// `result_grid` when set, else of the active tab. A `result_grid` whose
    /// tab was closed meanwhile drops the result.
    pub(super) fn setup_data_grid(
        &mut self,
        result: Arc<QueryResult>,
        query: String,
        result_grid: Option<gpui::EntityId>,
        origin: Option<ResultOrigin>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let set_count = if result.has_additional_results() {
            result.iter_result_sets().count()
        } else {
            1
        };
        let buffer = self.editor.input_state.read(cx).value().to_string();
        let caption_options = super::statements::caption_split_options(
            origin.as_ref().map(|origin| origin.context.root.dialect()),
            self.split_options(cx),
        );
        let captions = super::statements::result_statement_captions(
            self.effective_language(),
            caption_options,
            &buffer,
            &query,
            self.execution.query_origin,
            set_count,
        );

        // A multi-statement batch yields one result set per statement. Give
        // each its own tab so every statement's output is visible, rather than
        // surfacing only the primary set.
        if result.has_additional_results() {
            self.leave_plan_tab(cx);
            self.create_result_tabs_for_batch(result, query, captions, origin, window, cx);
            return;
        }

        let caption: Option<SharedString> = captions.into_iter().next().flatten().map(Into::into);

        let target_index = match result_grid {
            Some(grid_id) => {
                let Some(index) = self
                    .result_tabs
                    .result_tabs
                    .iter()
                    .position(|tab| tab.grid.entity_id() == grid_id)
                else {
                    self.result_tabs.run_in_new_tab = false;
                    return;
                };
                self.result_tabs.active_result_index = Some(index);
                Some(index)
            }
            None if self.result_tabs.run_in_new_tab => None,
            None => self.result_tabs.active_result_index,
        };

        self.result_tabs.run_in_new_tab = false;
        // A result takes the results area from the Plan tab, which stays in
        // the header for the user to come back to.
        self.leave_plan_tab(cx);

        let profile_id = origin
            .as_ref()
            .map(|origin| origin.connection_id)
            .or(self.connection_id);
        let limited_row_actions = self.limited_row_actions(&query, profile_id, cx);

        if let Some(tab) =
            target_index.and_then(|index| self.result_tabs.result_tabs.get_mut(index))
        {
            tab.origin = origin;
            tab.grid.update(cx, |g, cx| {
                g.set_query_result(result, query.clone(), profile_id, cx);
                g.set_result_caption(caption, cx);
            });
        } else {
            self.create_result_tab(result, query, caption, origin, window, cx);
        }

        if let Some(grid) = self.active_result_grid() {
            grid.update(cx, |grid, cx| {
                grid.set_limited_row_actions(limited_row_actions, cx);
            });
        }
    }

    /// Whether a result carries nothing the user can see: a statement without
    /// a result set that the server said nothing about.
    ///
    /// A statement the server warned about keeps whatever surface the grid
    /// gives it, so the warning is never dropped.
    pub(super) fn statement_has_no_surface(result: &QueryResult) -> bool {
        result.is_statement_without_result_set()
            && result.server_notices().is_empty()
            && result.audit_gap().is_none()
    }

    /// Whether a finished execution shows anything at all: a script, or any one
    /// of its result sets.
    ///
    /// Every set is checked, not just the primary, because a batch's primary
    /// set is its first statement: `UPDATE widgets SET value = 2; SELECT 1`
    /// returns the UPDATE first and the SELECT in `additional_results`.
    fn shows_a_result(result: &QueryResult, is_script: bool) -> bool {
        is_script
            || result
                .iter_result_sets()
                .any(|set| !Self::statement_has_no_surface(set))
    }

    /// Confirms a run that opened no result tab with one success toast, worded
    /// like the status bar: the outcome of the run's last statement.
    fn confirm_statement_outcome(result: &QueryResult, cx: &mut App) {
        let affected_rows = result
            .iter_result_sets()
            .last()
            .and_then(|set| set.affected_rows);

        Toast::success(crate::labels::statement_outcome_label(affected_rows))
            .meta_right(dbflux_ui_base::toast::now_hms())
            .push(cx);
    }

    /// Creates one result tab per result set of a multi-statement batch.
    ///
    /// The first new tab is activated so the user lands on the first
    /// statement's output. Each set is rendered on its own, so the per-set
    /// `additional_results` is stripped from the primary before display.
    fn create_result_tabs_for_batch(
        &mut self,
        result: Arc<QueryResult>,
        query: String,
        captions: Vec<Option<String>>,
        origin: Option<ResultOrigin>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.result_tabs.run_in_new_tab = false;

        let first_new_index = self.result_tabs.result_tabs.len();

        for (index, set) in result.iter_result_sets().enumerate() {
            // A statement that returned no result set, and that the server
            // said nothing about, is not a result to browse; it opens no tab.
            if Self::statement_has_no_surface(set) {
                continue;
            }

            let mut single = set.clone();
            single.additional_results.clear();

            let caption = captions.get(index).cloned().flatten().map(Into::into);
            self.create_result_tab(
                Arc::new(single),
                query.clone(),
                caption,
                origin.clone(),
                window,
                cx,
            );
        }

        if first_new_index < self.result_tabs.result_tabs.len() {
            self.result_tabs.active_result_index = Some(first_new_index);
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn create_result_tab(
        &mut self,
        result: Arc<QueryResult>,
        query: String,
        caption: Option<SharedString>,
        origin: Option<ResultOrigin>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.result_tabs.result_tab_counter += 1;
        let tab_id = Uuid::new_v4();
        let title = dbflux_i18n::t!(
            "document.code.execution.result_tab_title",
            index = self.result_tabs.result_tab_counter
        );

        let app_state = self.app_state.clone();
        let profile_id = origin
            .as_ref()
            .map(|origin| origin.connection_id)
            .or(self.connection_id);
        let grid = cx.new(|cx| {
            DataGridPanel::new_for_result(result, query.clone(), profile_id, app_state, window, cx)
        });

        grid.update(cx, |grid, cx| {
            grid.set_side_panels_hosted(true);
            grid.set_result_caption(caption, cx);
        });

        if self.supports_connection_context() {
            let document = cx.entity().downgrade();
            grid.update(cx, |grid, _| {
                grid.set_explain_host(Some(std::rc::Rc::new(move |query, cx| {
                    if let Err(error) = document.update(cx, |document, cx| {
                        document.explain_result_query(tab_id, query, cx);
                    }) {
                        log::debug!("document closed before its result was explained: {error}");
                    }
                })));
            });
        }

        if let Some(panel) = self.source.source_time_range_panel.clone() {
            grid.update(cx, |g, cx| {
                g.set_chart_time_range_panel(Some(panel), cx);
            });
        }

        let subscription =
            cx.subscribe(&grid, |this, grid, event: &DataGridEvent, cx| match event {
                DataGridEvent::RequestHide => {
                    this.hide_results(cx);
                }
                DataGridEvent::RequestToggleMaximize => {
                    this.toggle_maximize_results(cx);
                }
                DataGridEvent::Focused => {
                    this.focus_mode = SqlQueryFocus::Results;
                    cx.emit(DocumentEvent::RequestFocus);
                    cx.notify();
                }
                DataGridEvent::RequestSqlPreview {
                    context,
                    generation_type,
                } => {
                    cx.emit(DocumentEvent::RequestSqlPreview {
                        context: context.clone(),
                        generation_type: *generation_type,
                    });
                }
                DataGridEvent::OpenInspector {
                    title,
                    content,
                    content_has_header,
                } => {
                    cx.emit(DocumentEvent::OpenInspector {
                        title: title.clone(),
                        content: content.clone(),
                        content_has_header: *content_has_header,
                    });
                }
                DataGridEvent::CloseInspector => {
                    cx.emit(DocumentEvent::CloseInspector);
                }
                DataGridEvent::ChartThisQuery { .. } => {
                    // Result tabs carry their `original_query`, so the menu offers
                    // Chart this query, but the code document does not act on
                    // this event; it charts from its own toolbar.
                }
                DataGridEvent::RefreshPolicyReset(_) => {
                    // ResultPanel for result tabs has no refresh dropdown
                    // (query-result grids emit this only when auto-refresh is
                    // reset; the outer CodeDocument toolbar owns the refresh
                    // controls). Ignored.
                }
                DataGridEvent::RowActionRequested { .. } => {
                    // Row actions are only emitted from InspectorPanel grids.
                    // CodeDocument result grids never set a row_action_provider.
                }
                DataGridEvent::MutationFinished { .. } | DataGridEvent::RequestClose => {
                    // A result grid has no primary key, so it is never editable
                    // and never runs a staged mutation; neither event can come
                    // from it. A code document's own close flow decides when its
                    // result tab goes, so `RequestClose` is not forwarded here.
                }
                DataGridEvent::CountRowsRequested => {
                    this.count_result_rows(grid, cx);
                }
                DataGridEvent::LoadAllRowsRequested => {
                    this.pending.load_all_rows = Some(grid.entity_id());
                    cx.notify();
                }
                DataGridEvent::NextRowsRequested => {
                    this.fetch_next_rows(grid, cx);
                }
                DataGridEvent::ApplyVisualQuery(_)
                | DataGridEvent::ClearVisualQuery
                | DataGridEvent::OpenEditorWithContent { .. } => {
                    // Builder events are only emitted from table-browsing grids.
                    // CodeDocument result grids never have a builder panel.
                }
                DataGridEvent::OpenReferencedRow { .. } => {
                    // FK navigation needs a DataSource::Table with FK metadata;
                    // CodeDocument result grids browse query results.
                }
            });

        let view_handle = DataGridPanel::into_view_handle(grid.clone(), cx);
        let result_panel = cx.new(|cx| ResultPanel::new(view_handle, cx));

        let tab = ResultTab {
            id: tab_id,
            title,
            grid,
            result_panel,
            origin,
            _subscription: subscription,
        };

        self.result_tabs.result_tabs.push(tab);
        self.result_tabs.active_result_index = Some(self.result_tabs.result_tabs.len() - 1);
    }

    /// What a result of `query` may offer when the row limit cuts it short.
    ///
    /// Both actions run the query again, so they are offered only for one
    /// statement that reads. Counting wraps the statement in `COUNT(*)`, which
    /// only SQL can express.
    fn limited_row_actions(
        &self,
        query: &str,
        connection_id: Option<Uuid>,
        cx: &App,
    ) -> LimitedRowActions {
        if self.read_only {
            return LimitedRowActions::default();
        }

        let language = self.effective_language();
        let Some(connected) =
            connection_id.and_then(|id| self.app_state.read(cx).connections().get(&id))
        else {
            return LimitedRowActions::default();
        };

        let options = dbflux_core::SqlSplitOptions::for_dialect(connected.connection.dialect());
        if statements::script_statement_count(language, options, query) != 1 {
            return LimitedRowActions::default();
        }

        let classification = dbflux_core::classify_user_query(
            language,
            query,
            Some(connected.connection.language_service()),
        );
        let reads = classification == dbflux_core::ExecutionClassification::Read;

        LimitedRowActions {
            count: reads && *language == QueryLanguage::Sql,
            load_all: reads,
            next_rows: reads,
        }
    }

    fn fetch_next_rows(&mut self, grid: Entity<DataGridPanel>, cx: &mut Context<Self>) {
        let Some((query, origin)) = self.result_tab_query(&grid, cx) else {
            grid.update(cx, |grid, cx| grid.next_rows_failed(cx));
            return;
        };

        let generation = grid.read(cx).result_generation();
        let page = self.app_state.read(cx).general_settings().editor_row_limit;
        let limit = grid.read(cx).loaded_row_count().saturating_add(page);
        let row_limit = enforces_request_row_limit(origin.context.root.as_ref()).then_some(limit);
        let request = query_request_for_execution(
            query,
            origin.context.database.clone(),
            &origin.exec_ctx,
            origin.language.clone(),
            row_limit,
        );
        let task = self.execute_in_result_context(origin.context, request, cx);

        cx.spawn(async move |_this, cx| {
            let result = task.await;

            cx.update(|cx| {
                grid.update(cx, |grid, cx| {
                    if grid.result_generation() != generation {
                        return;
                    }
                    match result {
                        Ok(result) => grid.append_next_rows(result, cx),
                        Err(error) => {
                            grid.next_rows_failed(cx);
                            dbflux_ui_base::user_error::report_error(
                                dbflux_ui_base::user_error::UserFacingError::new(
                                    dbflux_ui_base::user_error::ErrorKind::Driver,
                                    dbflux_i18n::t!("document.code.execution.next_rows_failed"),
                                )
                                .with_cause(error.to_string()),
                                cx,
                            );
                        }
                    }
                });
            });
        })
        .detach();
    }

    /// The query behind a result tab and where it ran.
    fn result_tab_query(
        &self,
        grid: &Entity<DataGridPanel>,
        cx: &App,
    ) -> Option<(String, ResultOrigin)> {
        let tab = self
            .result_tabs
            .result_tabs
            .iter()
            .find(|tab| tab.grid.entity_id() == grid.entity_id())?;
        let query = tab.grid.read(cx).result_query()?.to_string();
        Some((query, tab.origin.clone()?))
    }

    /// Runs `request` where a result tab's query ran: on the editor session
    /// while the document is still bound to that context, else on the
    /// context's own connection, so the session is not reopened elsewhere.
    fn execute_in_result_context(
        &self,
        context: ExecutionSessionContext,
        request: QueryRequest,
        cx: &App,
    ) -> Task<Result<QueryResult, DbError>> {
        let on_session = self
            .execution_session_context
            .as_ref()
            .is_some_and(|current| current.same_as(&context));
        let session = self.execution_session.clone();

        cx.background_executor().spawn(async move {
            if on_session {
                session
                    .execute(context.root, context.database, &request)
                    .result
            } else {
                context.root.execute(&request)
            }
        })
    }

    /// Counts the rows of the query behind a result tab, without fetching
    /// them, where the query ran.
    fn count_result_rows(&mut self, grid: Entity<DataGridPanel>, cx: &mut Context<Self>) {
        let Some((query, origin)) = self.result_tab_query(&grid, cx) else {
            grid.update(cx, |grid, cx| {
                grid.set_limited_row_total(LimitedRowTotal::Unknown, cx);
            });
            return;
        };

        let generation = grid.read(cx).result_generation();
        // The count query returns one row; the cap keeps a driver from
        // collecting more, but only a connection that enforces one may be sent
        // it (see `enforces_request_row_limit`).
        let count_row_limit = enforces_request_row_limit(origin.context.root.as_ref()).then_some(1);
        let request = query_request_for_execution(
            dbflux_core::count_query_from_sql(&query),
            origin.context.database.clone(),
            &origin.exec_ctx,
            // The count query is SQL by construction, whatever language the
            // editor has been retargeted to since the result was produced.
            dbflux_core::QueryLanguage::Sql,
            count_row_limit,
        );
        let task = self.execute_in_result_context(origin.context, request, cx);

        cx.spawn(async move |_this, cx| {
            let total = match task.await {
                Ok(result) => result
                    .rows
                    .first()
                    .and_then(|row| row.first())
                    .and_then(count_value)
                    .ok_or_else(|| "the count query returned no number".to_string()),
                Err(error) => Err(error.to_string()),
            };

            cx.update(|cx| {
                grid.update(cx, |grid, cx| {
                    if grid.result_generation() != generation {
                        return;
                    }
                    match total {
                        Ok(total) => grid.set_limited_row_total(LimitedRowTotal::Known(total), cx),
                        Err(error) => {
                            grid.set_limited_row_total(LimitedRowTotal::Unknown, cx);
                            dbflux_ui_base::user_error::report_error(
                                dbflux_ui_base::user_error::UserFacingError::new(
                                    dbflux_ui_base::user_error::ErrorKind::Driver,
                                    dbflux_i18n::t!("document.code.execution.count_rows_failed"),
                                )
                                .with_cause(error),
                                cx,
                            );
                        }
                    }
                });
            });
        })
        .detach();
    }

    /// Runs the query behind a result tab again without the editor row limit,
    /// on the connection and database it came from, replacing that tab's rows.
    ///
    /// The statement was validated and classified as a read when it first ran,
    /// so the rerun skips the dangerous-query and drift checks of a run the
    /// user starts, and goes straight to execution, which records the task,
    /// history and audit as usual.
    pub(super) fn process_pending_load_all_rows(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(grid_id) = self.pending.load_all_rows.take() else {
            return;
        };

        let Some(grid) = self
            .result_tabs
            .result_tabs
            .iter()
            .find(|tab| tab.grid.entity_id() == grid_id)
            .map(|tab| tab.grid.clone())
        else {
            return;
        };
        let Some((query, origin)) = self.result_tab_query(&grid, cx) else {
            return;
        };

        self.execution.query_origin = None;
        self.execution.load_all_rows = Some(LoadAllRows {
            query: query.clone(),
            grid: grid_id,
            origin,
        });
        let usage_ticket = self.capture_usage_ticket(ExecutionOrigin::User, cx);
        self.execute_query_internal(
            usage_ticket,
            query,
            false,
            ReadOnlyEnforcement::None,
            window,
            cx,
        );
    }

    /// Releases the editor when its running query task was cancelled outside
    /// it, from the Background tasks panel. The driver call keeps running
    /// until the database answers the cancel, and its completion still records
    /// the cancellation; without this the editor kept showing a run the user
    /// had already cancelled for as long as that call blocked.
    pub(super) fn sync_external_query_cancellation(&mut self, cx: &mut Context<Self>) {
        if self.state != DocumentState::Executing {
            return;
        }

        let Some(task) = self.execution.active_query_task.as_ref() else {
            return;
        };

        let cancelled = self
            .app_state
            .read(cx)
            .tasks()
            .get(task.task_id)
            .is_some_and(|task| {
                matches!(
                    task.status,
                    dbflux_core::TaskStatus::Cancelled | dbflux_core::TaskStatus::Cancelling
                )
            });

        if cancelled {
            self.plan_cancelled(cx);
            self.release_cancelled_execution(cx);
        }
    }

    fn release_cancelled_execution(&mut self, cx: &mut Context<Self>) {
        if let Some(index) = self.execution.active_execution_index
            && let Some(record) = self.execution.execution_history.get_mut(index)
            && record.finished_at.is_none()
        {
            record.finished_at = Some(Instant::now());
        }

        self.state = DocumentState::Clean;
        cx.emit(DocumentEvent::MetaChanged);
        cx.notify();
    }

    pub fn cancel_query(&mut self, cx: &mut Context<Self>) {
        if self.runner.request_cancel_primary(cx).is_none() {
            return;
        }

        self.plan_cancelled(cx);
        self.release_cancelled_execution(cx);
    }

    pub fn hide_results(&mut self, cx: &mut Context<Self>) {
        self.layout = SqlQueryLayout::EditorOnly;
        self.focus_mode = SqlQueryFocus::Editor;
        self.results_maximized = false;
        cx.notify();
    }

    /// Maximizes the results over the editor, or restores the split when
    /// they already fill the document. Hidden results come back maximized.
    pub fn toggle_maximize_results(&mut self, cx: &mut Context<Self>) {
        if self.layout == SqlQueryLayout::ResultsOnly {
            self.layout = SqlQueryLayout::Split;
            self.results_maximized = false;
        } else {
            self.layout = SqlQueryLayout::ResultsOnly;
            self.results_maximized = true;
        }

        if let Some(grid) = self.active_result_grid() {
            grid.update(cx, |g, cx| g.set_maximized(self.results_maximized, cx));
        }

        cx.notify();
    }

    /// Moves the results between below and beside the editor, and keeps the
    /// choice for the query tabs opened after it.
    pub fn toggle_results_position(&mut self, cx: &mut Context<Self>) {
        self.results_position = self.results_position.toggled();
        self.results_position.save(self.app_state.read(cx));
        cx.notify();
    }

    /// Restores the split when maximized results hide the editor, so moving
    /// the keyboard to the query text never focuses an input that is not shown.
    pub(super) fn reveal_editor(&mut self, cx: &mut Context<Self>) {
        if self.layout == SqlQueryLayout::ResultsOnly {
            self.toggle_maximize_results(cx);
        }
    }

    pub fn run_query_in_new_tab(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.read_only {
            return;
        }
        if !self.supports_connection_context() {
            self.run_script(ExecutionOrigin::User, window, cx);
            return;
        }
        self.run_query_impl(ExecutionOrigin::User, true, window, cx);
    }

    pub fn close_result_tab(&mut self, tab_id: Uuid, cx: &mut Context<Self>) {
        let Some(index) = self
            .result_tabs
            .result_tabs
            .iter()
            .position(|t| t.id == tab_id)
        else {
            return;
        };

        self.result_tabs.result_tabs.remove(index);

        if self.result_tabs.result_tabs.is_empty() {
            self.result_tabs.active_result_index = None;
            if self.plan.tab.is_some() {
                self.activate_plan_tab(cx);
            } else {
                self.layout = SqlQueryLayout::EditorOnly;
                self.focus_mode = SqlQueryFocus::Editor;
            }
        } else if let Some(active) = self.result_tabs.active_result_index {
            if active >= self.result_tabs.result_tabs.len() {
                self.result_tabs.active_result_index = Some(self.result_tabs.result_tabs.len() - 1);
            } else if active > index {
                self.result_tabs.active_result_index = Some(active - 1);
            }
        }

        cx.notify();
    }

    pub fn activate_result_tab(&mut self, index: usize, cx: &mut Context<Self>) {
        if index < self.result_tabs.result_tabs.len() {
            self.leave_plan_tab(cx);
            self.result_tabs.active_result_index = Some(index);
            cx.notify();
        }
    }

    /// Shows the next result tab (`forward`) or the previous one, wrapping
    /// at either end, and keeps the keyboard on the results when they had
    /// it. Returns false when there is no result tab.
    pub(super) fn step_result_tab(
        &mut self,
        forward: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        // The Plan tab, when there is one, comes after the result tabs.
        let count = self.result_tab_total();
        if count == 0 {
            return false;
        }

        let results = self.result_tabs.result_tabs.len();
        let current = if self.plan_shown() {
            results
        } else {
            self.result_tabs.active_result_index.unwrap_or(0)
        };
        let next = if forward {
            (current + 1) % count
        } else {
            (current + count - 1) % count
        };

        if next == results {
            self.activate_plan_tab(cx);
        } else {
            self.activate_result_tab(next, cx);
        }
        self.focus_results_if_they_had_it(window, cx);
        true
    }

    /// Closes the result tab shown, as its close button does, and moves the
    /// keyboard to the tab shown next, or to the editor when none is left.
    /// Returns false when there is no result tab.
    pub(super) fn close_active_result_tab(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        if self.plan_shown() {
            self.close_plan_tab(cx);
            if !self.has_result_content() {
                self.focus_editor_input(window, cx);
            } else {
                self.focus_results_if_they_had_it(window, cx);
            }
            return true;
        }

        let Some(tab_id) = self
            .result_tabs
            .active_result_index
            .and_then(|index| self.result_tabs.result_tabs.get(index))
            .map(|tab| tab.id)
        else {
            return false;
        };

        self.close_result_tab(tab_id, cx);

        if !self.has_result_content() {
            self.focus_editor_input(window, cx);
        } else {
            self.focus_results_if_they_had_it(window, cx);
        }

        true
    }

    /// Hides the results, as the header's hide button does, and gives the
    /// keyboard to the editor, since the results it may have had are gone.
    pub(super) fn hide_results_from_keyboard(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.hide_results(cx);
        self.focus_editor_input(window, cx);
    }

    fn focus_results_if_they_had_it(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.focus_mode != SqlQueryFocus::Results {
            return;
        }

        if self.plan_shown() {
            self.focus_plan(window, cx);
        } else if let Some(grid) = self.active_result_grid() {
            grid.update(cx, |grid, cx| grid.focus_active_view(window, cx));
        }
    }

    fn focus_editor_input(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.focus_mode = SqlQueryFocus::Editor;
        self.editor
            .input_state
            .update(cx, |state, cx| state.focus(window, cx));
        cx.notify();
    }

    pub(super) fn active_result_grid(&self) -> Option<Entity<DataGridPanel>> {
        self.result_tabs
            .active_result_index
            .and_then(|i| self.result_tabs.result_tabs.get(i))
            .map(|tab| tab.grid.clone())
    }

    /// Returns the `ResultPanel` wrapping the active result tab's grid.
    ///
    /// Used by `render_results` to render through `ResultPanel` rather than
    /// directly rendering the bare `DataGridPanel` entity.
    pub(super) fn active_result_panel(&self) -> Option<Entity<ResultPanel>> {
        self.result_tabs
            .active_result_index
            .and_then(|i| self.result_tabs.result_tabs.get(i))
            .map(|tab| tab.result_panel.clone())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn run_script(
        &mut self,
        _origin: ExecutionOrigin,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        use dbflux_app::hook_executor::CompositeExecutor;
        use dbflux_core::{
            CancelToken, ConnectionHook, HookContext, HookExecutionMode, HookExecutor,
            HookFailureMode, HookKind, LuaCapabilities, ScriptLanguage, ScriptSource,
        };

        let content = self.editor.input_state.read(cx).value().to_string();
        if content.trim().is_empty() {
            Toast::warning(dbflux_i18n::t!(
                "document.code.execution.toast.enter_script_content"
            ))
            .meta_right(now_hms())
            .push(cx);
            return;
        }

        let kind = match self.effective_language() {
            QueryLanguage::Lua => HookKind::Lua {
                source: ScriptSource::Inline {
                    content: content.clone(),
                },
                capabilities: LuaCapabilities::all_enabled(),
            },
            QueryLanguage::Python => HookKind::Script {
                language: ScriptLanguage::Python,
                source: ScriptSource::Inline {
                    content: content.clone(),
                },
                interpreter: None,
            },
            QueryLanguage::Bash => HookKind::Script {
                language: ScriptLanguage::Bash,
                source: ScriptSource::Inline {
                    content: content.clone(),
                },
                interpreter: None,
            },
            _ => return,
        };

        let hook = ConnectionHook {
            enabled: true,
            kind,
            cwd: None,
            env: std::collections::HashMap::new(),
            inherit_env: true,
            env_denylist: Vec::new(),
            timeout_ms: Some(30_000),
            execution_mode: HookExecutionMode::Blocking,
            ready_signal: None,
            on_failure: HookFailureMode::Warn,
        };

        let context = HookContext {
            profile_id: Uuid::nil(),
            profile_name: "script-runner".to_string(),
            db_kind: "none".to_string(),
            host: None,
            port: None,
            database: None,
            phase: None,
            dials_configured_endpoint: false,
        };

        let description =
            crate::labels::run_script_task_label(self.effective_language().display_name());
        let (output_sender, output_receiver) = dbflux_core::output_channel();
        let (task_id, cancel_token) = self.runner.start_primary_worker_acknowledged(
            dbflux_core::TaskKind::Query,
            description,
            cx,
        );

        let exec_id = Uuid::new_v4();
        let record = ExecutionRecord {
            id: exec_id,
            started_at: Instant::now(),
            finished_at: None,
            result: None,
            error: None,
            rows_affected: None,
            is_script: true,
        };
        self.execution.execution_history.push(record);
        self.execution.active_execution_index = Some(self.execution.execution_history.len() - 1);

        self.clear_live_output();
        self.start_live_output(output_receiver, cx);
        self.state = DocumentState::Executing;
        self.result_tabs.run_in_new_tab = false;
        if self.layout == SqlQueryLayout::EditorOnly {
            self.layout = SqlQueryLayout::Split;
        }
        cx.emit(DocumentEvent::ExecutionStarted);
        cx.notify();

        // Capture script start time before spawning so we can compute duration for
        // cancellation fallback even if the document is gone when cancellation is detected.
        let script_started_at = Instant::now();

        #[cfg(feature = "telemetry")]
        let usage_ticket = self.capture_usage_ticket(_origin, cx);
        let executor = CompositeExecutor::new();
        #[cfg(all(test, feature = "telemetry"))]
        let executor: Arc<dyn HookExecutor> = self
            .script_executor
            .clone()
            .unwrap_or_else(|| Arc::new(executor));
        let bg_cancel = cancel_token.clone();

        let task = cx.background_executor().spawn(async move {
            let started_at = Instant::now();
            let result = executor.execute_hook(
                &hook,
                &context,
                &bg_cancel,
                None,
                Some(&output_sender),
                None,
            );

            match result {
                Ok(hook_result) => {
                    #[cfg(feature = "telemetry")]
                    let usage_success = hook_result.is_success();
                    let mut output = String::new();

                    if !hook_result.stdout.is_empty() {
                        output.push_str(&hook_result.stdout);
                    }

                    if !hook_result.stderr.is_empty() {
                        if !output.is_empty() {
                            output.push_str("\n--- stderr ---\n");
                        }
                        output.push_str(&hook_result.stderr);
                    }

                    if hook_result.timed_out {
                        output.push_str("\n[Script timed out]");
                    }

                    let exit_info = match hook_result.exit_code {
                        Some(0) => None,
                        Some(code) => Some(format!("Process exited with code {}", code)),
                        None if hook_result.timed_out => None,
                        None => Some("Process exited without status code".to_string()),
                    };

                    if let Some(info) = exit_info {
                        if !output.is_empty() {
                            output.push('\n');
                        }
                        output.push_str(&info);
                    }

                    if output.is_empty() {
                        output = "(no output)".to_string();
                    }

                    let elapsed = started_at.elapsed();
                    let query_result = Ok(QueryResult {
                        shape: dbflux_core::QueryResultShape::Text,
                        columns: Vec::new(),
                        rows: Vec::new(),
                        affected_rows: None,
                        execution_time: elapsed,
                        text_body: Some(output),
                        raw_bytes: None,
                        next_page_token: None,
                        resolved_window: None,
                        metadata_extra: None,
                        additional_results: Vec::new(),
                    });
                    #[cfg(feature = "telemetry")]
                    {
                        (query_result, usage_success)
                    }
                    #[cfg(not(feature = "telemetry"))]
                    {
                        query_result
                    }
                }
                Err(error) => {
                    let query_result = Err(DbError::query_failed(error));
                    #[cfg(feature = "telemetry")]
                    {
                        (query_result, false)
                    }
                    #[cfg(not(feature = "telemetry"))]
                    {
                        query_result
                    }
                }
            }
        });

        // Capture audit_service and script_started_at before spawning the deferred task so we can emit
        // audit events even if the document is closed before the task runs.
        let audit_service = self.app_state.read(cx).audit_service().clone();
        let content_for_cancel = content.clone();
        let app_state = self.app_state.clone();

        cx.spawn(async move |this, cx| {
            #[cfg(feature = "telemetry")]
            let (result, usage_success) = task.await;
            #[cfg(not(feature = "telemetry"))]
            let result = task.await;

            if cancel_token.is_cancelled() {
                // The executor returned, so the process or runner is stopped.
                cx.update(|cx| {
                    app_state.update(cx, |state, cx| {
                        state.acknowledge_task_cancelled(task_id);
                        cx.emit(AppStateChanged);
                    });
                });

                // Emit cancellation audit event for script (which has no connection context)
                let dummy_target = TaskTarget {
                    profile_id: Uuid::nil(),
                    database: None,
                };
                // A script run is cancelled by dropping it, so the log says
                // cancelled whatever the discarded script produced.
                let cancelled: Result<QueryResult, DbError> = Err(DbError::Cancelled);
                let inner_result = this.update(cx, |doc, cx| {
                    doc.complete_cancelled_query(
                        task_id,
                        exec_id,
                        &dummy_target,
                        Some(content_for_cancel),
                        &cancelled,
                        cx,
                    );
                });
                cx.update(|_| ());
                if inner_result.is_err() {
                    // Entity is gone (outer fails) or inner update failed; emit audit event directly
                    // so it is not silently dropped.
                    let ts_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as i64)
                        .unwrap_or(0);
                    let duration_ms = script_started_at.elapsed().as_millis() as i64;
                    let details_json = serde_json::json!({ "query": content }).to_string();
                    let event = EventRecord::new(
                        ts_ms,
                        EventSeverity::Warn,
                        EventCategory::Script,
                        EventOutcome::Cancelled,
                    )
                    .with_typed_action(audit_actions::QUERY_CANCEL)
                    .with_summary("Script cancelled")
                    .with_origin(EventOrigin::script())
                    .with_details_json(details_json)
                    .with_duration_ms(duration_ms);
                    if let Err(e) = audit_service.record(event) {
                        log::warn!(
                            "Failed to emit cancelled script audit event via fallback: {}",
                            e
                        );
                    }
                }
                return;
            }

            // Emit fallback when entity is gone AND result delivery fails.
            // When entity is gone, process_pending_result never runs → emit directly.
            //
            // Extract outcome details and duration BEFORE moving result into the closure so we can
            // emit the correct success/failure event when the entity is already gone.
            let (outcome, severity, summary, error_detail, duration_ms, action) = match &result {
                Ok(qr) => {
                    // Script succeeded (output is in the QueryResult text_body)
                    let summary = "Script executed successfully".to_string();
                    let duration_ms = Some(qr.execution_time.as_millis() as i64);
                    (
                        EventOutcome::Success,
                        EventSeverity::Info,
                        summary,
                        None,
                        duration_ms,
                        audit_actions::SCRIPT_EXECUTE,
                    )
                }
                Err(e) => {
                    let summary = format!("Script failed: {}", e);
                    let duration_ms = Some(script_started_at.elapsed().as_millis() as i64);
                    (
                        EventOutcome::Failure,
                        EventSeverity::Error,
                        summary,
                        Some(e.to_string()),
                        duration_ms,
                        audit_actions::SCRIPT_EXECUTE_FAILED,
                    )
                }
            };

            // Capture script content before it gets moved into PendingQueryResult so we can
            // use it in the fallback event if needed.
            let script_content = content.clone();

            let inner_result = this.update(cx, |doc, cx| {
                doc.pending.result = Some(PendingQueryResult {
                    task_id,
                    exec_id,
                    query: content,
                    result,
                    sent_buffer_start: None,
                    is_script: true,
                    read_only: ReadOnlyEnforcement::None,
                    result_grid: None,
                    origin: None,
                    #[cfg(feature = "telemetry")]
                    usage_ticket,
                    #[cfg(feature = "telemetry")]
                    usage_success,
                    #[cfg(feature = "telemetry")]
                    usage_cancel: cancel_token,
                    #[cfg(feature = "telemetry")]
                    usage_session_generation: None,
                });
                cx.notify();
            });

            // Fallback fires if the entity is gone (inner update failed). We do NOT probe
            // with a second synthetic cx.update call — we use the actual inner update result.
            if inner_result.is_err() {
                // Entity is gone; process_pending_result won't run. Emit via fallback so the event
                // is not silently dropped.
                let ts_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);

                let details_json = serde_json::json!({ "query": script_content }).to_string();

                // Scripts have no connection context; use nil profile_id.
                let mut event = EventRecord::new(ts_ms, severity, EventCategory::Script, outcome)
                    .with_typed_action(action)
                    .with_summary(&summary)
                    .with_origin(EventOrigin::script())
                    .with_details_json(details_json)
                    .with_duration_ms(duration_ms.unwrap_or(0));
                if let Some(err) = error_detail {
                    event.error_message = Some(err);
                }
                if let Err(e) = audit_service.record(event) {
                    log::warn!("Failed to emit script audit event via fallback: {}", e);
                }
            }
        })
        .detach();
    }
}

/// Reads the single value a `COUNT(*)` query returns as a row count.
fn count_value(value: &dbflux_core::Value) -> Option<u64> {
    use dbflux_core::Value;
    match value {
        Value::Int(count) => u64::try_from(*count).ok(),
        Value::Text(count) | Value::Decimal(count) => count.trim().parse().ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{query_request_for_execution, resolve_source_context};
    use crate::code::{apply_editor_row_limit, build_source_window_context};
    use dbflux_core::{
        ExecutionContext, ExecutionSourceContext, GeneralSettings, QueryLanguage, QueryRequest,
    };
    use uuid::Uuid;

    #[test]
    fn editor_query_request_uses_default_editor_row_limit() {
        let request = query_request_for_execution(
            "SELECT 1".into(),
            None,
            &ExecutionContext::default(),
            QueryLanguage::Sql,
            Some(GeneralSettings::default().editor_row_limit),
        );

        assert_eq!(request.limit, Some(10_000));
        assert_eq!(request.statement_timeout, None);
    }

    #[test]
    fn editor_query_request_uses_configured_editor_row_limit_for_every_language() {
        let languages = [
            QueryLanguage::Sql,
            QueryLanguage::MongoQuery,
            QueryLanguage::RedisCommands,
            QueryLanguage::InfluxQuery,
            QueryLanguage::Flux,
            QueryLanguage::CloudWatchLogsInsightsQl,
            QueryLanguage::Cql,
        ];

        for language in languages {
            let request = query_request_for_execution(
                "query".into(),
                None,
                &ExecutionContext::default(),
                language.clone(),
                Some(5_000),
            );

            assert_eq!(request.limit, Some(5_000), "{language:?}");
            assert_eq!(request.statement_timeout, None, "{language:?}");
        }
    }

    /// A connection that cannot enforce a row budget is never sent one: the
    /// driver would refuse the request instead of running it, so the editor
    /// query would never reach it. This is the external RPC driver case, where
    /// the adapter clears [`DriverCapabilities::REQUEST_ROW_LIMIT`].
    #[test]
    fn editor_query_request_carries_no_limit_without_an_enforcing_driver() {
        let request = query_request_for_execution(
            "SELECT 1".into(),
            None,
            &ExecutionContext::default(),
            QueryLanguage::MongoQuery,
            None,
        );

        assert_eq!(request.limit, None);
        assert_eq!(request.statement_timeout, None);
    }

    #[test]
    fn editor_row_limit_preserves_an_explicit_request_limit() {
        for editor_row_limit in [Some(5_000), None] {
            for explicit_limit in [0, 25] {
                let request = apply_editor_row_limit(
                    QueryRequest::new("SELECT 1").with_limit(explicit_limit),
                    editor_row_limit,
                );

                assert_eq!(request.limit, Some(explicit_limit));
                assert_eq!(request.statement_timeout, None);
            }
        }
    }

    /// No cap leaves a request that has no limit of its own untouched, rather
    /// than filling one in.
    #[test]
    fn editor_row_limit_adds_nothing_without_a_cap() {
        let request = apply_editor_row_limit(QueryRequest::new("SELECT 1"), None);

        assert_eq!(request.limit, None);
        assert_eq!(request.statement_timeout, None);
    }

    #[test]
    fn count_value_reads_the_count_drivers_return() {
        use dbflux_core::Value;

        assert_eq!(super::count_value(&Value::Int(52_310)), Some(52_310));
        assert_eq!(super::count_value(&Value::Text(" 7 ".into())), Some(7));
        assert_eq!(super::count_value(&Value::Decimal("12".into())), Some(12));
        assert_eq!(super::count_value(&Value::Int(-1)), None);
        assert_eq!(super::count_value(&Value::Null), None);
    }

    #[test]
    fn editor_row_limit_above_u32_range_saturates() {
        let request = apply_editor_row_limit(QueryRequest::new("SELECT 1"), Some(usize::MAX));

        assert_eq!(request.limit, Some(u32::MAX));
    }

    /// A panel-emitted override window wins over the input-field fallback,
    /// even when the fallback would have returned a different valid window.
    /// This guards the chart-toolbar regression where stale input text
    /// silently clobbered the panel's preset selection.
    #[test]
    fn override_window_wins_over_fallback_collection_window() {
        let fallback = build_source_window_context(
            Some("cwli".to_string()),
            &["/aws/lambda/app".to_string()],
            Some(1_000),
            Some(2_000),
        );

        let resolved = resolve_source_context(
            Some((5_000, 6_000)),
            vec!["/aws/lambda/app".to_string()],
            Some("cwli".to_string()),
            fallback,
        )
        .expect("override path must succeed");

        match resolved {
            ExecutionSourceContext::CollectionWindow {
                start_ms, end_ms, ..
            } => {
                assert_eq!(start_ms, 5_000);
                assert_eq!(end_ms, 6_000);
            }
            other => panic!("expected CollectionWindow, got {other:?}"),
        }
    }

    /// The override path also wins when the fallback errored (e.g. inputs are
    /// blank or invalid). A panel selection has authoritative bounds and must
    /// not be blocked by input-validation failures from a control the user
    /// did not interact with.
    #[test]
    fn override_window_wins_when_fallback_errors() {
        let resolved = resolve_source_context(
            Some((100, 200)),
            vec!["bucket".to_string()],
            None,
            Err("Start time is required"),
        )
        .expect("override path must succeed despite fallback Err");

        match resolved {
            ExecutionSourceContext::CollectionWindow {
                targets,
                start_ms,
                end_ms,
                query_mode,
            } => {
                assert_eq!(targets, vec!["bucket".to_string()]);
                assert_eq!(start_ms, 100);
                assert_eq!(end_ms, 200);
                assert!(query_mode.is_none());
            }
            other => panic!("expected CollectionWindow, got {other:?}"),
        }
    }

    /// Without an override, the input-driven fallback is returned verbatim.
    #[test]
    fn fallback_passes_through_when_no_override() {
        let fallback =
            build_source_window_context(None, &["telegraf".to_string()], Some(10), Some(20));

        let resolved = resolve_source_context(None, vec!["telegraf".to_string()], None, fallback)
            .expect("fallback must succeed");

        match resolved {
            ExecutionSourceContext::CollectionWindow {
                start_ms, end_ms, ..
            } => {
                assert_eq!(start_ms, 10);
                assert_eq!(end_ms, 20);
            }
            other => panic!("expected CollectionWindow, got {other:?}"),
        }
    }

    /// Without an override, a fallback error propagates unchanged.
    #[test]
    fn fallback_error_propagates_when_no_override() {
        let err = resolve_source_context(None, vec![], None, Err("Select at least one source"))
            .unwrap_err();
        assert_eq!(err, "Select at least one source");
    }

    #[test]
    fn source_window_execution_request_uses_latest_editor_context() {
        let exec_ctx = ExecutionContext {
            connection_id: Some(Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap()),
            database: Some("logs".into()),
            schema: None,
            container: None,
            source: Some(
                build_source_window_context(
                    Some("cwli".to_string()),
                    &["/aws/lambda/app".to_string(), "/aws/ecs/api".to_string()],
                    Some(10),
                    Some(20),
                )
                .expect("valid source"),
            ),
        };

        // "fields @message" contains no macros; CloudWatchLogsInsightsQl passes through unchanged.
        let request = query_request_for_execution(
            "fields @message".into(),
            Some("logs".into()),
            &exec_ctx,
            QueryLanguage::CloudWatchLogsInsightsQl,
            Some(10_000),
        );

        assert_eq!(request.database.as_deref(), Some("logs"));

        match request.execution_context.and_then(|ctx| ctx.source) {
            Some(ExecutionSourceContext::CollectionWindow {
                targets,
                start_ms,
                end_ms,
                query_mode,
            }) => {
                assert_eq!(targets, vec!["/aws/lambda/app", "/aws/ecs/api"]);
                assert_eq!(start_ms, 10);
                assert_eq!(end_ms, 20);
                assert_eq!(query_mode.as_deref(), Some("cwli"));
            }
            other => panic!("unexpected execution source: {other:?}"),
        }
    }

    #[test]
    fn source_window_execution_blocks_when_targets_are_missing() {
        assert_eq!(
            build_source_window_context(Some("cwli".to_string()), &[], Some(10), Some(20))
                .unwrap_err(),
            "Select at least one source"
        );
    }

    #[test]
    fn source_window_execution_blocks_when_bounds_are_missing() {
        assert_eq!(
            build_source_window_context(
                Some("cwli".to_string()),
                &["/aws/lambda/app".to_string()],
                None,
                Some(20),
            )
            .unwrap_err(),
            "Start time is required"
        );
        assert_eq!(
            build_source_window_context(
                Some("cwli".to_string()),
                &["/aws/lambda/app".to_string()],
                Some(10),
                None,
            )
            .unwrap_err(),
            "End time is required"
        );
    }

    #[test]
    fn source_window_execution_blocks_when_range_is_inverted() {
        assert_eq!(
            build_source_window_context(
                Some("cwli".to_string()),
                &["/aws/lambda/app".to_string()],
                Some(20),
                Some(10),
            )
            .unwrap_err(),
            "Start time must be earlier than end time"
        );
    }

    /// REQ-4: macro substitution fires when source is CollectionWindow + InfluxQL.
    #[test]
    fn influxql_macro_substituted_when_collection_window() {
        let exec_ctx = ExecutionContext {
            connection_id: None,
            database: None,
            schema: None,
            container: None,
            source: Some(
                build_source_window_context(
                    None,
                    &["cpu".to_string()],
                    Some(1_710_000_000_000),
                    Some(1_710_003_600_000),
                )
                .expect("valid source"),
            ),
        };

        let request = query_request_for_execution(
            "SELECT mean(usage_user) FROM cpu WHERE $timeFilter GROUP BY time(1m)".into(),
            None,
            &exec_ctx,
            QueryLanguage::InfluxQuery,
            Some(10_000),
        );

        assert!(
            request.sql.contains("time >="),
            "time >= expected in: {}",
            request.sql
        );
        assert!(
            request.sql.contains("time <="),
            "time <= expected in: {}",
            request.sql
        );
        assert!(
            !request.sql.contains("$timeFilter"),
            "macro must be replaced, got: {}",
            request.sql
        );
    }

    /// REQ-4: Flux macro substitution fires when source is CollectionWindow + Flux.
    #[test]
    fn flux_macro_substituted_when_collection_window() {
        let exec_ctx = ExecutionContext {
            connection_id: None,
            database: None,
            schema: None,
            container: None,
            source: Some(
                build_source_window_context(
                    None,
                    &["telegraf".to_string()],
                    Some(1_710_000_000_000),
                    Some(1_710_003_600_000),
                )
                .expect("valid source"),
            ),
        };

        let request = query_request_for_execution(
            "from(bucket: \"telegraf\") |> range(start: v.timeRangeStart, stop: v.timeRangeStop)"
                .into(),
            None,
            &exec_ctx,
            QueryLanguage::Flux,
            Some(10_000),
        );

        assert!(
            !request.sql.contains("v.timeRangeStart"),
            "v.timeRangeStart macro must be replaced, got: {}",
            request.sql
        );
        assert!(
            !request.sql.contains("v.timeRangeStop"),
            "v.timeRangeStop macro must be replaced, got: {}",
            request.sql
        );
        assert!(
            request.sql.contains("'2024-03-09T16:00:00Z'"),
            "start RFC3339 expected in: {}",
            request.sql
        );
        assert!(
            request.sql.contains("'2024-03-09T17:00:00Z'"),
            "stop RFC3339 expected in: {}",
            request.sql
        );
    }

    /// REQ-6: macros are NOT substituted when no window is bound (source is None).
    #[test]
    fn macro_passthrough_when_no_window() {
        let exec_ctx = ExecutionContext {
            connection_id: None,
            database: None,
            schema: None,
            container: None,
            source: None,
        };

        let query = "SELECT * FROM cpu WHERE time >= $__from";
        let request = query_request_for_execution(
            query.into(),
            None,
            &exec_ctx,
            QueryLanguage::InfluxQuery,
            Some(10_000),
        );

        assert_eq!(
            request.sql, query,
            "query must pass through unchanged when no window"
        );
    }

    /// REQ-4: non-InfluxDB language passes through even with a CollectionWindow present.
    #[test]
    fn macro_passthrough_for_non_influx_language() {
        let exec_ctx = ExecutionContext {
            connection_id: None,
            database: None,
            schema: None,
            container: None,
            source: Some(
                build_source_window_context(
                    Some("sql".to_string()),
                    &[],
                    Some(1_710_000_000_000),
                    Some(1_710_003_600_000),
                )
                .expect("valid source"),
            ),
        };

        let query = "SELECT $__from FROM table";
        let request = query_request_for_execution(
            query.into(),
            None,
            &exec_ctx,
            QueryLanguage::Sql,
            Some(10_000),
        );

        assert_eq!(
            request.sql, query,
            "SQL language must pass through unchanged"
        );
    }

    #[test]
    fn execution_toast_keys_resolve_in_both_locales() {
        let keys = [
            "document.code.execution.toast.enter_query",
            "document.code.execution.toast.no_active_connection",
            "document.code.execution.toast.connection_not_found",
            "document.code.execution.toast.auto_refresh_blocked",
            "document.code.execution.toast.explain_unavailable",
            "document.code.execution.toast.enter_query_to_explain",
            "document.code.execution.toast.enter_script_content",
            "document.code.execution.toast.write_query_first",
            "document.code.execution.toast.connecting",
            "document.code.execution.toast.redis_flush_disabled",
            "document.code.execution.result_title.query_failed",
            "document.code.execution.result_title.script_failed",
            "document.code.execution.copy_error",
        ];

        for key in keys {
            for locale in ["en", "es"] {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(!value.is_empty(), "{key} resolved empty in {locale}");
                assert_ne!(value, key, "{key} resolved to its own key in {locale}");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "{key} missing from {locale} catalog"
                );
            }
        }
    }

    #[test]
    fn execution_connecting_toast_interpolates_database_name() {
        let en = dbflux_i18n::t!(
            "document.code.execution.toast.connecting",
            locale = "en",
            database = "logs"
        );

        assert_eq!(en, "Connecting to database 'logs', please wait…");
    }

    #[test]
    fn execution_result_tab_title_interpolates_index() {
        let en = dbflux_i18n::t!(
            "document.code.execution.result_tab_title",
            locale = "en",
            index = 3
        );

        assert_eq!(en, "Result 3");
    }

    #[test]
    fn execution_result_titles_differ_between_locales() {
        let en = dbflux_i18n::t!(
            "document.code.execution.result_title.query_failed",
            locale = "en"
        );
        let es = dbflux_i18n::t!(
            "document.code.execution.result_title.query_failed",
            locale = "es"
        );

        assert_ne!(en, es);
    }

    #[test]
    fn admin_script_ceiling_and_always_prompt() {
        use super::{confirmed_ceiling_for_dangerous, evaluate_dangerous_with_effective_settings};
        use dbflux_core::{
            DangerousAction, DangerousQueryKind, EffectiveSettings, ExecutionClassification,
            GeneralSettings,
        };
        use std::collections::HashMap;

        assert_eq!(
            confirmed_ceiling_for_dangerous(DangerousQueryKind::AdminScript),
            ExecutionClassification::AdminDestructive
        );
        assert_eq!(
            confirmed_ceiling_for_dangerous(DangerousQueryKind::Script),
            ExecutionClassification::Destructive
        );

        let global = GeneralSettings {
            confirm_dangerous_queries: false,
            ..Default::default()
        };
        let effective = EffectiveSettings::resolve(&global, None, &HashMap::new(), None, None);
        assert!(matches!(
            evaluate_dangerous_with_effective_settings(
                DangerousQueryKind::AdminScript,
                true,
                &effective,
                true,
            ),
            DangerousAction::Confirm(DangerousQueryKind::AdminScript)
        ));
    }
}

#[cfg(test)]
mod rail_tests {
    use crate::code::CodeDocument;
    use crate::handle::DocumentEvent;
    use dbflux_components::theme;
    use dbflux_core::{ColumnKind, ColumnMeta, QueryLanguage, QueryResult, Value};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
    use std::cell::Cell;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::Duration;

    fn init_test_runtime(cx: &mut TestAppContext) -> Entity<AppStateEntity> {
        cx.update(gpui_component::init);
        cx.update(theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host });
        });

        cx.update(|cx| {
            cx.new(|_| {
                let storage_runtime =
                    StorageRuntime::in_memory().expect("isolated storage runtime");
                AppStateEntity::new_with_storage_runtime(storage_runtime)
                    .expect("test storage setup")
            })
        })
    }

    fn two_row_result() -> Arc<QueryResult> {
        let columns = ["id", "name"]
            .iter()
            .map(|name| ColumnMeta {
                name: (*name).to_string(),
                type_name: "text".to_string(),
                kind: ColumnKind::Text,
                nullable: true,
                is_primary_key: false,
            })
            .collect();
        let rows = (0..2)
            .map(|_| vec![Value::Text("v".to_string()), Value::Text("w".to_string())])
            .collect();

        Arc::new(QueryResult::table(columns, rows, None, Duration::ZERO))
    }

    fn columnless_result(affected_rows: Option<u64>) -> QueryResult {
        QueryResult::table(Vec::new(), Vec::new(), affected_rows, Duration::ZERO)
    }

    /// A batch's primary set is its first statement. Suppressing on the primary
    /// alone would throw away the result set that follows a statement, which is
    /// what `UPDATE widgets SET value = 2; SELECT 1` returns on PostgreSQL.
    #[test]
    fn a_batch_whose_primary_is_a_statement_still_shows_its_result_set() {
        let mut batch = columnless_result(Some(1));
        batch.push_additional_result((*two_row_result()).clone());

        assert!(
            crate::code::CodeDocument::shows_a_result(&batch, false),
            "the SELECT after the UPDATE keeps its tab"
        );
    }

    #[test]
    fn a_batch_of_statements_only_shows_no_result() {
        let mut batch = columnless_result(Some(1));
        batch.push_additional_result(columnless_result(Some(2)));

        assert!(!crate::code::CodeDocument::shows_a_result(&batch, false));
    }

    /// The grid was the only surface a server notice had. A statement that
    /// carries one keeps it rather than losing the warning to suppression.
    #[test]
    fn a_statement_the_server_warned_about_keeps_a_surface() {
        let mut warning = columnless_result(None);
        warning.set_server_notices([dbflux_core::ServerNotice {
            severity: "WARNING".to_string(),
            message: "there is no transaction in progress".to_string(),
        }]);

        assert!(crate::code::CodeDocument::shows_a_result(&warning, false));
    }

    #[test]
    fn a_statement_a_machine_did_not_audit_keeps_a_surface() {
        let mut unaudited = columnless_result(Some(1));
        unaudited.set_audit_gap(Some(dbflux_core::AuditGap {
            machine: "vps-agents".to_string(),
            detail: "not written".to_string(),
        }));

        assert!(crate::code::CodeDocument::shows_a_result(&unaudited, false));
    }

    #[test]
    fn a_silent_statement_without_a_result_set_shows_nothing() {
        let silent = columnless_result(Some(1));

        assert!(!crate::code::CodeDocument::shows_a_result(&silent, false));
        assert!(
            crate::code::CodeDocument::shows_a_result(&silent, true),
            "a script keeps its surface"
        );
    }

    /// Builds a code tab whose result grid shows the row inspector that follows
    /// the cursor, the way it is after the user opened it on a result.
    fn code_tab_with_row_inspector(
        window: &mut VisualTestContext,
        app_state: Entity<AppStateEntity>,
    ) -> Entity<CodeDocument> {
        let document = window.update(|window, cx| {
            cx.new(|cx| {
                CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx)
            })
        });

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.setup_data_grid(
                    two_row_result(),
                    "SELECT 1".to_string(),
                    None,
                    None,
                    window,
                    cx,
                );
            });

            let grid = document
                .read(cx)
                .active_result_grid()
                .expect("the result opens a grid");
            grid.update(cx, |grid, cx| {
                grid.set_row_inspector_tracking(true, cx);
                grid.select_first(cx);
            });
        });
        window.run_until_parked();

        document
    }

    /// Counts the `OpenInspector` events `document` emits from now on.
    fn count_inspector_opens(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
    ) -> Rc<Cell<usize>> {
        let opens = Rc::new(Cell::new(0));
        let sink = opens.clone();

        window.update(|_, cx| {
            cx.subscribe(document, move |_, event: &DocumentEvent, _| {
                if matches!(event, DocumentEvent::OpenInspector { .. }) {
                    sink.set(sink.get() + 1);
                }
            })
            .detach();
        });

        opens
    }

    fn activate(window: &mut VisualTestContext, document: &Entity<CodeDocument>) {
        window.update(|_, cx| {
            document.update(cx, |document, cx| document.set_active_tab(true, cx));
        });
        window.run_until_parked();
    }

    /// Returning to a code tab re-mounts the inspector its visible result grid
    /// owns, since the workspace hid the rail when the tab became active.
    #[gpui::test]
    fn activating_a_code_tab_remounts_its_result_inspector(cx: &mut TestAppContext) {
        let app_state = init_test_runtime(cx);
        let window = cx.add_empty_window();
        let document = code_tab_with_row_inspector(window, app_state);
        let opens = count_inspector_opens(window, &document);

        activate(window, &document);

        assert_eq!(
            opens.get(),
            1,
            "the visible result grid must re-mount its inspector"
        );
    }

    /// A rail the user dismissed stays closed when the tab becomes active again.
    #[gpui::test]
    fn activating_after_the_user_closed_the_rail_does_not_remount_it(cx: &mut TestAppContext) {
        let app_state = init_test_runtime(cx);
        let window = cx.add_empty_window();
        let document = code_tab_with_row_inspector(window, app_state);

        window.update(|_, cx| {
            document.update(cx, |document, cx| document.mark_inspector_closed(cx));
        });
        let opens = count_inspector_opens(window, &document);

        activate(window, &document);

        assert_eq!(opens.get(), 0, "a dismissed rail must not come back");
    }

    /// A code tab without results owns nothing in the rail.
    #[gpui::test]
    fn activating_a_code_tab_without_results_mounts_nothing(cx: &mut TestAppContext) {
        let app_state = init_test_runtime(cx);
        let window = cx.add_empty_window();
        let document = window.update(|window, cx| {
            cx.new(|cx| {
                CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx)
            })
        });
        let opens = count_inspector_opens(window, &document);

        activate(window, &document);

        assert_eq!(opens.get(), 0, "a tab without results has no inspector");
    }
}

#[cfg(test)]
mod confirm_keyboard_tests {
    // Explicit imports rather than the parent glob: combining `use super::*`
    // with `#[gpui::test]` sends the gpui_macros expansion into unbounded
    // recursion.
    use crate::code::{CodeDocument, PendingDangerousQuery, PendingScriptConfirm};
    use dbflux_components::theme;
    use dbflux_core::{DangerousQueryKind, QueryLanguage};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::modals::test_host::{click_backdrop, host_modal};
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{
        AccessibilityFrame, AppContext as _, Bounds, Entity, Focusable as _, FrameObserver,
        Modifiers, Pixels, TestAppContext, VisualTestContext,
    };
    use std::cell::Cell;
    use std::rc::Rc;
    use std::sync::{Arc, Mutex};

    /// Which confirmation a test opens.
    #[derive(Clone, Copy)]
    enum Confirmation {
        Script,
        DangerousQuery,
    }

    /// Opens `confirmation` over a code document whose editor had focus. The
    /// document has no connection, so running the query ends in a "no active
    /// connection" toast, which tells a confirmed run from a cancelled one.
    fn open_confirmation(
        cx: &mut TestAppContext,
        confirmation: Confirmation,
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &mut VisualTestContext,
    ) {
        cx.update(theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let toasts = cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host: host.clone() });
            host
        });
        let app_state = cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("in-memory storage"),
            )
            .expect("app state")
        });

        let (document, _outside, window) = host_modal(cx, move |window, cx| {
            CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx)
        });

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.focus(window, cx);

                let query = "DELETE FROM orders; DELETE FROM items".to_string();
                match confirmation {
                    Confirmation::Script => document.ask_script_confirm(
                        PendingScriptConfirm {
                            origin: super::ExecutionOrigin::User,
                            query,
                            in_new_tab: false,
                            statement_count: 2,
                            cursor_statement: None,
                        },
                        window,
                        cx,
                    ),
                    Confirmation::DangerousQuery => document.ask_dangerous_query_confirm(
                        PendingDangerousQuery {
                            origin: super::ExecutionOrigin::User,
                            query,
                            kind: Some(DangerousQueryKind::DeleteNoWhere),
                            in_new_tab: false,
                            suppress: false,
                            typed: None,
                        },
                        window,
                        cx,
                    ),
                }
            });
        });
        window.run_until_parked();

        (document, toasts, window)
    }

    fn is_open(window: &mut VisualTestContext, document: &Entity<CodeDocument>) -> bool {
        window.update(|_, cx| {
            let pending = &document.read(cx).pending;
            pending.script_confirm.is_some() || pending.dangerous_query.is_some()
        })
    }

    fn ran_the_query(window: &mut VisualTestContext, toasts: &Entity<ToastHost>) -> bool {
        let expected = dbflux_i18n::t!("document.code.execution.toast.no_active_connection");
        window.update(|_, cx| toasts.read(cx).last_toast_title()) == Some(expected)
    }

    fn editor_has_focus(window: &mut VisualTestContext, document: &Entity<CodeDocument>) -> bool {
        window.update(|window, cx| {
            let editor = document.read(cx).editor.input_state.clone();
            editor.read(cx).focus_handle(cx).is_focused(window)
        })
    }

    #[gpui::test]
    fn enter_runs_the_confirmed_script(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_confirmation(cx, Confirmation::Script);

        window.simulate_keystrokes("enter");

        assert!(!is_open(window, &document));
        assert!(ran_the_query(window, &toasts));
    }

    #[gpui::test]
    fn escape_cancels_the_script_and_returns_to_the_editor(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_confirmation(cx, Confirmation::Script);

        window.simulate_keystrokes("escape");

        assert!(!is_open(window, &document));
        assert!(!ran_the_query(window, &toasts));
        assert!(editor_has_focus(window, &document));
    }

    #[gpui::test]
    fn a_backdrop_click_cancels_the_script(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_confirmation(cx, Confirmation::Script);

        click_backdrop(window);

        assert!(!is_open(window, &document));
        assert!(!ran_the_query(window, &toasts));
    }

    #[gpui::test]
    fn enter_runs_the_dangerous_query(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_confirmation(cx, Confirmation::DangerousQuery);

        window.simulate_keystrokes("enter");

        assert!(!is_open(window, &document));
        assert!(ran_the_query(window, &toasts));
    }

    #[gpui::test]
    fn escape_cancels_the_dangerous_query_and_returns_to_the_editor(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_confirmation(cx, Confirmation::DangerousQuery);

        window.simulate_keystrokes("escape");

        assert!(!is_open(window, &document));
        assert!(!ran_the_query(window, &toasts));
        assert!(editor_has_focus(window, &document));
    }

    #[gpui::test]
    fn a_backdrop_click_cancels_the_dangerous_query(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_confirmation(cx, Confirmation::DangerousQuery);

        click_backdrop(window);

        assert!(!is_open(window, &document));
        assert!(!ran_the_query(window, &toasts));
    }

    /// Keeps the latest frame drawn in the window it observes.
    #[derive(Default)]
    struct FrameCapture(Mutex<Option<AccessibilityFrame>>);

    impl FrameObserver for FrameCapture {
        fn accessibility_updated(&self, frame: &AccessibilityFrame) {
            *self.0.lock().expect("frame capture lock") = Some(frame.clone());
        }
    }

    impl FrameCapture {
        fn bounds_of(&self, id: &str) -> Option<Bounds<Pixels>> {
            let frame = self.0.lock().expect("frame capture lock").clone()?;
            frame
                .nodes()
                .find(|(_, node)| node.id() == id)
                .map(|(_, node)| node.bounds())
        }
    }

    /// What a dismissal left behind: how often the document asked to be
    /// redrawn, and the last frame the window drew.
    struct Redraws {
        notifications: Rc<Cell<usize>>,
        frame: Arc<FrameCapture>,
    }

    /// Starts watching `document` for redraw requests and the window for drawn
    /// frames, once the open confirmation is on screen.
    fn watch_redraws(window: &mut VisualTestContext, document: &Entity<CodeDocument>) -> Redraws {
        let notifications = Rc::new(Cell::new(0));
        let frame = Arc::new(FrameCapture::default());

        window.update(|window, cx| {
            window.observe_frames(&frame);
            window.refresh();

            let counter = notifications.clone();
            cx.observe(document, move |_, _| counter.set(counter.get() + 1))
                .detach();
        });
        window.run_until_parked();
        notifications.set(0);

        Redraws {
            notifications,
            frame,
        }
    }

    fn click_element(window: &mut VisualTestContext, redraws: &Redraws, id: &str) {
        let bounds = redraws
            .frame
            .bounds_of(id)
            .unwrap_or_else(|| panic!("`{id}` is drawn"));
        window.simulate_click(bounds.center(), Modifiers::default());
        window.run_until_parked();
    }

    /// The document asked for a redraw and the next frame no longer draws the
    /// confirmation, so the dialog does not linger on screen after it closed.
    fn assert_repainted_without(redraws: &Redraws, confirm_button: &str) {
        assert!(
            redraws.notifications.get() > 0,
            "closing the confirmation must notify the document that draws it"
        );
        assert!(
            redraws.frame.bounds_of(confirm_button).is_none(),
            "the frame drawn after closing must not contain the confirmation"
        );
    }

    #[gpui::test]
    fn escape_redraws_without_the_dangerous_query_confirmation(cx: &mut TestAppContext) {
        let (document, _toasts, window) = open_confirmation(cx, Confirmation::DangerousQuery);
        let redraws = watch_redraws(window, &document);
        assert!(redraws.frame.bounds_of("dangerous-confirm-btn").is_some());

        window.simulate_keystrokes("escape");

        assert!(!is_open(window, &document));
        assert_repainted_without(&redraws, "dangerous-confirm-btn");
    }

    #[gpui::test]
    fn cancel_button_redraws_without_the_dangerous_query_confirmation(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_confirmation(cx, Confirmation::DangerousQuery);
        let redraws = watch_redraws(window, &document);

        click_element(window, &redraws, "dangerous-cancel-btn");

        assert!(!is_open(window, &document));
        assert!(!ran_the_query(window, &toasts));
        assert_repainted_without(&redraws, "dangerous-confirm-btn");
    }

    #[gpui::test]
    fn run_anyway_redraws_without_the_dangerous_query_confirmation(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_confirmation(cx, Confirmation::DangerousQuery);
        let redraws = watch_redraws(window, &document);

        click_element(window, &redraws, "dangerous-confirm-btn");

        assert!(!is_open(window, &document));
        assert!(ran_the_query(window, &toasts));
        assert_repainted_without(&redraws, "dangerous-confirm-btn");
    }

    #[gpui::test]
    fn escape_redraws_without_the_script_confirmation(cx: &mut TestAppContext) {
        let (document, _toasts, window) = open_confirmation(cx, Confirmation::Script);
        let redraws = watch_redraws(window, &document);
        assert!(
            redraws
                .frame
                .bounds_of("script-confirm-cancel-btn")
                .is_some()
        );

        window.simulate_keystrokes("escape");

        assert!(!is_open(window, &document));
        assert_repainted_without(&redraws, "script-confirm-cancel-btn");
    }

    #[gpui::test]
    fn cancel_button_redraws_without_the_script_confirmation(cx: &mut TestAppContext) {
        let (document, toasts, window) = open_confirmation(cx, Confirmation::Script);
        let redraws = watch_redraws(window, &document);

        click_element(window, &redraws, "script-confirm-cancel-btn");

        assert!(!is_open(window, &document));
        assert!(!ran_the_query(window, &toasts));
        assert_repainted_without(&redraws, "script-confirm-cancel-btn");
    }
}

#[cfg(test)]
mod result_tab_keyboard_tests {
    // Explicit imports rather than the parent glob: combining `use super::*`
    // with `#[gpui::test]` sends the gpui_macros expansion into unbounded
    // recursion.
    use crate::code::{CodeDocument, SqlQueryFocus, SqlQueryLayout};
    use crate::pane::PaneActionRun;
    use dbflux_app::keymap::Command;
    use dbflux_components::theme;
    use dbflux_core::{ColumnKind, ColumnMeta, QueryLanguage, QueryResult, Value};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{AppContext as _, Entity, Focusable as _, TestAppContext, VisualTestContext};
    use std::sync::Arc;
    use std::time::Duration;

    fn one_row_result() -> Arc<QueryResult> {
        let columns = vec![ColumnMeta {
            name: "id".to_string(),
            type_name: "text".to_string(),
            kind: ColumnKind::Text,
            nullable: true,
            is_primary_key: false,
        }];
        let rows = vec![vec![Value::Text("v".to_string())]];

        Arc::new(QueryResult::table(columns, rows, None, Duration::ZERO))
    }

    /// A SQL document with `tab_count` result tabs, the last one shown, and
    /// the editor and results split, as after running a query that many
    /// times with Run in new tab.
    fn document_with_result_tabs(
        cx: &mut TestAppContext,
        tab_count: usize,
    ) -> (Entity<CodeDocument>, &mut VisualTestContext) {
        cx.update(gpui_component::init);
        cx.update(theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host });
        });

        let app_state = cx.update(|cx| {
            cx.new(|_| {
                let storage_runtime =
                    StorageRuntime::in_memory().expect("isolated storage runtime");
                AppStateEntity::new_with_storage_runtime(storage_runtime)
                    .expect("test storage setup")
            })
        });

        let window = cx.add_empty_window();
        let document = window.update(|window, cx| {
            cx.new(|cx| {
                CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx)
            })
        });

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                for _ in 0..tab_count {
                    document.result_tabs.run_in_new_tab = true;
                    document.setup_data_grid(
                        one_row_result(),
                        "SELECT 1".to_string(),
                        None,
                        None,
                        window,
                        cx,
                    );
                }
                document.layout = SqlQueryLayout::Split;
            });
        });
        window.run_until_parked();

        (document, window)
    }

    fn dispatch(window: &mut VisualTestContext, document: &Entity<CodeDocument>, command: Command) {
        let handled = window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.dispatch_command(command, window, cx)
            })
        });
        assert!(handled, "{command:?} must be handled");
        window.run_until_parked();
    }

    fn shown_tab(window: &mut VisualTestContext, document: &Entity<CodeDocument>) -> Option<usize> {
        window.update(|_, cx| document.read(cx).result_tabs.active_result_index)
    }

    /// From the results, the result view command switches the shown result
    /// between the views of the results' mode bar (Data, then JSON).
    #[gpui::test]
    fn the_result_view_command_switches_the_shown_result(cx: &mut TestAppContext) {
        use crate::code::SqlQueryFocus;
        use crate::result_view::ResultViewMode;

        let (document, window) = document_with_result_tabs(cx, 1);
        window.update(|_, cx| {
            document.update(cx, |document, _| {
                document.focus_mode = SqlQueryFocus::Results
            })
        });

        let mode = |window: &mut VisualTestContext| {
            window.update(|_, cx| {
                document
                    .read(cx)
                    .active_result_grid()
                    .map(|grid| grid.read(cx).result_view_mode())
            })
        };
        assert_eq!(mode(window), Some(ResultViewMode::Table));

        dispatch(window, &document, Command::CycleResultView);
        assert_eq!(mode(window), Some(ResultViewMode::Json));

        dispatch(window, &document, Command::CycleResultView);
        assert_eq!(mode(window), Some(ResultViewMode::Table));
    }

    fn clipboard_text(window: &mut VisualTestContext) -> String {
        window.update(|_, cx| {
            cx.read_from_clipboard()
                .and_then(|item| item.text())
                .unwrap_or_default()
        })
    }

    /// The palette runs Copy as Markdown while the query text has the
    /// keyboard; it still copies from the shown result grid.
    #[gpui::test]
    fn copy_as_markdown_copies_the_shown_result_with_the_editor_focused(cx: &mut TestAppContext) {
        use crate::code::SqlQueryFocus;

        let (document, window) = document_with_result_tabs(cx, 1);
        window.update(|_, cx| {
            document.update(cx, |document, _| {
                document.focus_mode = SqlQueryFocus::Editor
            })
        });

        dispatch(window, &document, Command::ResultsCopyAsMarkdown);

        assert_eq!(clipboard_text(window), "| id |\n| --- |\n| v |\n");
    }

    #[gpui::test]
    fn copy_as_markdown_is_not_handled_without_a_result_grid(cx: &mut TestAppContext) {
        let (document, window) = document_with_result_tabs(cx, 0);

        let handled = window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.dispatch_command(Command::ResultsCopyAsMarkdown, window, cx)
            })
        });

        assert!(!handled);
    }

    #[gpui::test]
    fn result_tab_commands_switch_and_close_the_shown_tab(cx: &mut TestAppContext) {
        let (document, window) = document_with_result_tabs(cx, 3);
        assert_eq!(shown_tab(window, &document), Some(2));

        dispatch(window, &document, Command::NextResultTab);
        assert_eq!(
            shown_tab(window, &document),
            Some(0),
            "next wraps to the first"
        );

        dispatch(window, &document, Command::PrevResultTab);
        assert_eq!(
            shown_tab(window, &document),
            Some(2),
            "previous wraps to the last"
        );

        dispatch(window, &document, Command::PrevResultTab);
        assert_eq!(shown_tab(window, &document), Some(1));

        let closed_id = window.update(|_, cx| document.read(cx).result_tabs.result_tabs[1].id);
        dispatch(window, &document, Command::CloseResultTab);

        let ids: Vec<_> = window.update(|_, cx| {
            document
                .read(cx)
                .result_tabs
                .result_tabs
                .iter()
                .map(|tab| tab.id)
                .collect()
        });
        assert_eq!(ids.len(), 2);
        assert!(!ids.contains(&closed_id), "the shown tab is the one closed");
        assert_eq!(shown_tab(window, &document), Some(1));
    }

    #[gpui::test]
    fn a_failed_run_replaces_the_row_count_of_the_tab_that_shows_its_error(
        cx: &mut TestAppContext,
    ) {
        let (document, window) = document_with_result_tabs(cx, 2);
        let metas = |window: &mut VisualTestContext| -> Vec<String> {
            window.update(|_, cx| document.read(cx).result_tab_metas(cx))
        };
        assert_eq!(metas(window), ["1 row", "1 row"]);

        window.update(|_, cx| {
            document.update(cx, |document, _| {
                document
                    .execution
                    .execution_history
                    .push(crate::code::ExecutionRecord {
                        id: uuid::Uuid::new_v4(),
                        started_at: std::time::Instant::now(),
                        finished_at: None,
                        result: None,
                        error: Some("relation \"nope\" does not exist".to_string()),
                        rows_affected: None,
                        is_script: false,
                    });
                document.execution.active_execution_index =
                    Some(document.execution.execution_history.len() - 1);
            });
        });

        let failed = dbflux_i18n::t!("document.code.execution.result_tab_failed");
        assert_eq!(
            metas(window),
            ["1 row".to_string(), failed],
            "the tab whose panel shows the error says so; the other keeps its count"
        );
    }

    #[gpui::test]
    fn closing_the_last_result_tab_returns_the_keyboard_to_the_editor(cx: &mut TestAppContext) {
        let (document, window) = document_with_result_tabs(cx, 1);

        dispatch(window, &document, Command::FocusDown);
        dispatch(window, &document, Command::CloseResultTab);

        let editor_focused = window.update(|window, cx| {
            let document = document.read(cx);
            document
                .editor
                .input_state
                .read(cx)
                .focus_handle(cx)
                .is_focused(window)
        });
        assert!(
            editor_focused,
            "with no result left, the editor has the keys"
        );
    }

    #[gpui::test]
    fn toggle_results_maximizes_and_restores_like_the_header_button(cx: &mut TestAppContext) {
        let (document, window) = document_with_result_tabs(cx, 1);
        let state = |window: &mut VisualTestContext| {
            window.update(|_, cx| {
                let document = document.read(cx);
                (document.layout, document.results_maximized)
            })
        };

        dispatch(window, &document, Command::ToggleResults);
        assert!(state(window) == (SqlQueryLayout::ResultsOnly, true));

        dispatch(window, &document, Command::TogglePanel);
        assert!(state(window) == (SqlQueryLayout::Split, false));

        dispatch(window, &document, Command::ToggleEditor);
        assert!(
            state(window) == (SqlQueryLayout::EditorOnly, false),
            "Toggle editor hides the results"
        );

        dispatch(window, &document, Command::ToggleEditor);
        assert!(state(window) == (SqlQueryLayout::Split, false));
    }

    /// Moving the keyboard to the query text while the results fill the
    /// document brings the editor back into view instead of focusing it
    /// hidden.
    #[gpui::test]
    fn focusing_the_text_restores_the_editor_hidden_by_maximized_results(cx: &mut TestAppContext) {
        let (document, window) = document_with_result_tabs(cx, 1);
        let state = |window: &mut VisualTestContext| {
            window.update(|window, cx| {
                let document = document.read(cx);
                let editor_focused = document
                    .editor
                    .input_state
                    .read(cx)
                    .focus_handle(cx)
                    .is_focused(window);

                (
                    document.layout,
                    document.results_maximized,
                    document.focus_mode,
                    editor_focused,
                )
            })
        };

        dispatch(window, &document, Command::ToggleResults);
        dispatch(window, &document, Command::FocusEditor);
        assert!(
            state(window) == (SqlQueryLayout::Split, false, SqlQueryFocus::Editor, true),
            "Focus editor shows the text it focuses"
        );

        dispatch(window, &document, Command::FocusDown);
        dispatch(window, &document, Command::ToggleResults);
        dispatch(window, &document, Command::FocusUp);
        assert!(
            state(window) == (SqlQueryLayout::Split, false, SqlQueryFocus::Editor, true),
            "stepping up out of maximized results shows the text"
        );
    }

    #[gpui::test]
    fn the_pane_actions_list_the_result_tabs_and_the_results_area(cx: &mut TestAppContext) {
        let (document, window) = document_with_result_tabs(cx, 2);
        let actions = window.update(|_, cx| document.read(cx).pane_actions(&document, cx));

        let entries: Vec<(&str, Option<Command>)> = actions
            .iter()
            .map(|action| {
                let command = match action.run {
                    PaneActionRun::Command(command) => Some(command),
                    PaneActionRun::Callback(_) => None,
                };
                (action.id.as_ref(), command)
            })
            .skip_while(|(id, _)| *id != "next-result-tab")
            .collect();

        assert_eq!(
            entries,
            [
                ("next-result-tab", Some(Command::NextResultTab)),
                ("previous-result-tab", Some(Command::PrevResultTab)),
                ("close-result-tab", Some(Command::CloseResultTab)),
                ("maximize-results", Some(Command::ToggleResults)),
                ("hide-results", Some(Command::ToggleEditor)),
                ("results-position", Some(Command::ToggleResultsPosition)),
            ]
        );

        let next = actions.iter().find(|action| action.id == "next-result-tab");
        assert!(
            next.is_some_and(|action| action.shortcut.is_some()),
            "the result tab entries show their Results keys"
        );
    }

    /// The results area of the editor: its result tabs and the header
    /// buttons. The grid inside is covered by the data grid's own test.
    #[gpui::test]
    fn the_results_chrome_is_covered(cx: &mut TestAppContext) {
        use crate::keyboard_coverage::{CODE_EDITOR_CHROME, DATA_GRID};
        use crate::keyboard_test_support::{host_document, init_keyboard_runtime};
        use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

        init_keyboard_runtime(cx);
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                let storage_runtime =
                    StorageRuntime::in_memory().expect("isolated storage runtime");
                AppStateEntity::new_with_storage_runtime(storage_runtime)
                    .expect("test storage setup")
            })
        });

        let (host, window) = host_document(
            cx,
            move |window, cx| {
                let document = cx.new(|cx| {
                    CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx)
                });
                document.update(cx, |document, cx| {
                    for _ in 0..2 {
                        document.result_tabs.run_in_new_tab = true;
                        document.setup_data_grid(
                            one_row_result(),
                            "SELECT 1".to_string(),
                            None,
                            None,
                            window,
                            cx,
                        );
                    }
                    document.layout = SqlQueryLayout::Split;
                });
                document
            },
            |document, cx| document.active_context(cx),
            |document, command, window, cx| document.dispatch_command(command, window, cx),
        );
        let document = window.update(|_, cx| host.read(cx).document.clone());
        let menu: Vec<String> = window.update(|_, cx| {
            document
                .read(cx)
                .pane_actions(&document, cx)
                .iter()
                .map(|action| action.id.to_string())
                .collect()
        });

        let capture = FrameCapture::observe(window);
        let frame = capture.frame(window);

        let checked = Coverage::new(CODE_EDITOR_CHROME)
            .with_menu_entries(menu)
            .with_surface(DATA_GRID)
            .assert_covered(&frame);
        assert!(
            checked.iter().any(|id| id.starts_with("result-tab-")),
            "{checked:?}"
        );
        assert!(
            checked.iter().any(|id| id == "sql-refresh-action"),
            "Refresh sits in the results header: {checked:?}"
        );
    }

    /// Refresh and its interval sit in the results header, so the pane
    /// actions list them while the header is drawn, and the interval entry
    /// opens the header's dropdown with keyboard focus.
    #[gpui::test]
    fn the_auto_refresh_entry_hands_the_keyboard_to_its_dropdown(cx: &mut TestAppContext) {
        use crate::keyboard_test_support::{host_document, init_keyboard_runtime};

        init_keyboard_runtime(cx);
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                let storage_runtime =
                    StorageRuntime::in_memory().expect("isolated storage runtime");
                AppStateEntity::new_with_storage_runtime(storage_runtime)
                    .expect("test storage setup")
            })
        });

        let (host, window) = host_document(
            cx,
            move |window, cx| {
                let document = cx.new(|cx| {
                    CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx)
                });
                document.update(cx, |document, cx| {
                    document.setup_data_grid(
                        one_row_result(),
                        "SELECT 1".to_string(),
                        None,
                        None,
                        window,
                        cx,
                    );
                    document.layout = SqlQueryLayout::Split;
                });
                document
            },
            |document, cx| document.active_context(cx),
            |document, command, window, cx| document.dispatch_command(command, window, cx),
        );
        let document = window.update(|_, cx| host.read(cx).document.clone());

        window.update(|window, cx| {
            document.update(cx, |document, cx| document.focus_handle.focus(window, cx));
        });
        window.run_until_parked();

        let actions = window.update(|_, cx| document.read(cx).pane_actions(&document, cx));
        let refresh = actions
            .iter()
            .find(|action| action.id == "refresh")
            .expect("a refresh entry while the results show");
        assert!(matches!(
            refresh.run,
            PaneActionRun::Command(Command::RunQuery)
        ));

        let auto_refresh = actions
            .into_iter()
            .find(|action| action.id == "auto-refresh")
            .expect("an auto-refresh entry while the results show");
        let PaneActionRun::Callback(open_interval) = auto_refresh.run else {
            panic!("the auto-refresh entry runs a callback");
        };

        window.update(|window, cx| open_interval(window, cx));
        window.run_until_parked();

        let dropdown = window.update(|_, cx| document.read(cx).refresh.refresh_dropdown.clone());
        let (open, focused) = window.update(|window, cx| {
            let dropdown = dropdown.read(cx);
            (dropdown.is_open(), dropdown.is_focused(window))
        });
        assert!(open && focused, "the interval dropdown opens with focus");

        window.simulate_keystrokes("j escape");
        window.run_until_parked();

        let (open, document_focused) = window.update(|window, cx| {
            (
                dropdown.read(cx).is_open(),
                document.read(cx).focus_handle.is_focused(window),
            )
        });
        assert!(!open, "Escape closes the interval list");
        assert!(document_focused, "focus returns to the editor pane");
    }
}

#[cfg(test)]
mod auto_refresh_tests {
    // Explicit imports rather than the parent glob: combining `use super::*`
    // with `#[gpui::test]` sends the gpui_macros expansion into unbounded
    // recursion.
    use crate::code::CodeDocument;
    use dbflux_components::theme;
    use dbflux_core::{Connection, DangerousQueryKind, DbError, SchemaLoadingStrategy};
    use dbflux_core::{
        ConnectionEnvironment, ConnectionProfile, DbConfig, DbKind, EnvironmentCatalog,
        EnvironmentRef, EnvironmentRule, QueryLanguage, QueryResult, ReadOnlyEnforcement,
        RefreshPolicy, WritePrivilege,
    };
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_test_support::FakeDriver;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::environment_gate::TypedConfirmation;
    use dbflux_ui_base::modals::test_host::host_modal;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost, ToastKind};
    use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
    use std::ops::Range;
    use std::sync::Arc;
    use std::time::Duration;

    /// Opens a code document connected through `driver` and holding `content`.
    fn open_connected<'a>(
        cx: &'a mut TestAppContext,
        driver: &FakeDriver,
        content: &str,
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &'a mut VisualTestContext,
    ) {
        open_connected_with_profile(cx, driver, content, false)
    }

    /// Opens a code document like [`open_connected`], on a profile whose
    /// read-only setting is `read_only_flag`.
    fn open_connected_with_profile<'a>(
        cx: &'a mut TestAppContext,
        driver: &FakeDriver,
        content: &str,
        read_only_flag: bool,
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &'a mut VisualTestContext,
    ) {
        open_connected_configured(cx, driver, content, |profile, _| {
            profile.read_only_flag = read_only_flag;
        })
    }

    /// Opens a code document on a production connection whose environment
    /// carries `rule`.
    fn open_connected_in_environment<'a>(
        cx: &'a mut TestAppContext,
        driver: &FakeDriver,
        content: &str,
        rule: EnvironmentRule,
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &'a mut VisualTestContext,
    ) {
        open_connected_configured(cx, driver, content, move |profile, app| {
            profile.environment = Some(ConnectionEnvironment::Production);
            let mut catalog = EnvironmentCatalog::default();
            catalog.set_rule(
                EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                rule,
            );
            app.set_environment_catalog(catalog);
        })
    }

    /// Opens a code document like [`open_connected`], after `configure` has
    /// adjusted the profile and the app state.
    fn open_connected_configured<'a>(
        cx: &'a mut TestAppContext,
        driver: &FakeDriver,
        content: &str,
        configure: impl FnOnce(&mut ConnectionProfile, &mut AppStateEntity),
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &'a mut VisualTestContext,
    ) {
        open_connected_wrapped(cx, driver, content, configure, |connection| connection)
    }

    /// Like [`open_connected_configured`], with the connection replaced by
    /// what `wrap` makes of it.
    fn open_connected_wrapped<'a>(
        cx: &'a mut TestAppContext,
        driver: &FakeDriver,
        content: &str,
        configure: impl FnOnce(&mut ConnectionProfile, &mut AppStateEntity),
        wrap: impl FnOnce(Arc<dyn Connection>) -> Arc<dyn Connection>,
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &'a mut VisualTestContext,
    ) {
        cx.update(theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let toasts = cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host: host.clone() });
            host
        });
        let app_state = cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("in-memory storage"),
            )
            .expect("app state")
        });

        let mut profile = ConnectionProfile::new(
            "fake",
            DbConfig::SQLite {
                path: ":memory:".into(),
                connection_id: None,
            },
        );
        cx.update(|cx| app_state.update(cx, |app, _| configure(&mut profile, app)));
        let connection = wrap(driver.connect_arc(&profile).expect("fake connection"));
        let profile_id = profile.id;
        cx.update(|cx| {
            app_state.update(cx, |app, _| {
                app.apply_connect_profile(
                    profile,
                    connection,
                    None,
                    None,
                    false,
                    WritePrivilege::Unknown,
                );
            });
        });

        let content = content.to_string();
        let (document, _outside, window) = host_modal(cx, move |window, cx| {
            let mut document =
                CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx);
            document.connection_id = Some(profile_id);
            document.set_content(&content, window, cx);
            document
        });
        window.run_until_parked();

        (document, toasts, window)
    }

    fn select(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
        range: Range<usize>,
    ) {
        window.update(|_, cx| {
            document.update(cx, |document, cx| {
                document
                    .editor
                    .input_state
                    .update(cx, |state, cx| state.set_selected_range(range, cx));
            });
        });
    }

    fn can_auto_refresh(window: &mut VisualTestContext, document: &Entity<CodeDocument>) -> bool {
        window.update(|_, cx| document.read(cx).can_auto_refresh(cx))
    }

    fn settle(window: &mut VisualTestContext) {
        for _ in 0..3 {
            window.run_until_parked();
            window.update(|window, _| window.refresh());
        }
        window.run_until_parked();
    }

    /// Fires one auto-refresh tick on a document whose refresh policy is
    /// automatic, the way the refresh timer does.
    fn auto_refresh_tick(window: &mut VisualTestContext, document: &Entity<CodeDocument>) {
        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.refresh.refresh_policy = RefreshPolicy::Interval { every_secs: 5 };
                document.pending.auto_refresh = true;
                document.process_pending_auto_refresh(window, cx);
            });
        });
        settle(window);
    }

    fn refresh_policy(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
    ) -> RefreshPolicy {
        window.update(|_, cx| document.read(cx).refresh.refresh_policy)
    }

    fn showed_blocked_toast(window: &mut VisualTestContext, toasts: &Entity<ToastHost>) -> bool {
        let expected = dbflux_i18n::t!("document.code.execution.toast.auto_refresh_blocked");
        window.update(|_, cx| toasts.read(cx).last_toast_title()) == Some(expected)
    }

    fn executed(driver: &FakeDriver) -> Vec<(String, ReadOnlyEnforcement)> {
        driver
            .stats()
            .executed_requests
            .iter()
            .map(|request| (request.sql.clone(), request.read_only))
            .collect()
    }

    #[gpui::test]
    fn auto_refresh_runs_the_query_with_read_only_enforcement(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite).with_read_only_enforcement();
        let (document, _toasts, window) = open_connected(cx, &driver, "SELECT 1");

        auto_refresh_tick(window, &document);

        assert_eq!(
            executed(&driver),
            vec![("SELECT 1".to_string(), ReadOnlyEnforcement::Required)]
        );
        assert!(refresh_policy(window, &document).is_auto());
    }

    fn run_query(window: &mut VisualTestContext, document: &Entity<CodeDocument>) {
        window.update(|window, cx| {
            document.update(cx, |document, cx| document.run_query(window, cx));
        });
        settle(window);
    }

    fn toast_summary(
        window: &mut VisualTestContext,
        toasts: &Entity<ToastHost>,
    ) -> (usize, Option<ToastKind>, Option<String>) {
        window.update(|_, cx| {
            let toasts = toasts.read(cx);
            (
                toasts.toast_count(),
                toasts.last_toast_kind(),
                toasts.last_toast_title(),
            )
        })
    }

    fn statement_result(affected_rows: Option<u64>) -> QueryResult {
        QueryResult::table(Vec::new(), Vec::new(), affected_rows, Duration::ZERO)
    }

    /// A statement that opens no result tab confirms it ran with one success
    /// toast, and leaves the count out when the driver reports none.
    #[gpui::test]
    fn a_statement_without_a_result_set_confirms_with_a_success_toast(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite)
            .with_query_result(UPDATE_USERS, statement_result(Some(3)))
            .with_query_result("CREATE TABLE t (a INT)", statement_result(None));
        let (document, toasts, window) = open_connected(cx, &driver, "CREATE TABLE t (a INT)");

        run_query(window, &document);

        assert_eq!(
            toast_summary(window, &toasts),
            (
                1,
                Some(ToastKind::Success),
                Some("Statement executed".to_string())
            )
        );

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.set_content(UPDATE_USERS, window, cx);
            });
        });
        run_query(window, &document);

        assert_eq!(
            toast_summary(window, &toasts),
            (
                2,
                Some(ToastKind::Success),
                Some("Statement executed \u{b7} 3 rows affected".to_string())
            )
        );
        assert!(window.update(|_, cx| document.read(cx).result_tabs.result_tabs.is_empty()));
    }

    /// A result set opens a tab even with no rows, so it needs no toast.
    #[gpui::test]
    fn an_empty_result_set_opens_a_tab_without_a_toast(cx: &mut TestAppContext) {
        let column = dbflux_core::ColumnMeta {
            name: "id".to_string(),
            type_name: "INTEGER".to_string(),
            kind: dbflux_core::ColumnKind::Integer,
            nullable: false,
            is_primary_key: true,
        };
        let driver = FakeDriver::new(DbKind::SQLite).with_default_result(QueryResult::table(
            vec![column],
            Vec::new(),
            None,
            Duration::ZERO,
        ));
        let (document, toasts, window) = open_connected(cx, &driver, "SELECT 1");

        run_query(window, &document);

        assert_eq!(toast_summary(window, &toasts), (0, None, None));
        assert_eq!(
            window.update(|_, cx| document.read(cx).result_tabs.result_tabs.len()),
            1
        );
    }

    /// An auto-refresh repeats unattended, so it must not toast on every tick.
    #[gpui::test]
    fn an_auto_refresh_without_a_result_set_stays_silent(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite)
            .with_read_only_enforcement()
            .with_default_result(statement_result(None));
        let (document, toasts, window) = open_connected(cx, &driver, "SELECT 1");

        auto_refresh_tick(window, &document);

        assert_eq!(executed(&driver).len(), 1);
        assert_eq!(toast_summary(window, &toasts), (0, None, None));
    }

    /// A script that failed midway reports its error, not a success.
    #[gpui::test]
    fn a_failed_script_ledger_shows_no_success_toast(cx: &mut TestAppContext) {
        let mut result = statement_result(None);
        result.metadata_extra = Some(
            [(
                "script_failure".to_string(),
                serde_json::json!({ "message": "boom" }),
            )]
            .into(),
        );
        let driver = FakeDriver::new(DbKind::SQLite).with_default_result(result);
        let (document, toasts, window) = open_connected(cx, &driver, "SELECT 1");

        run_query(window, &document);

        let (count, kind, _) = toast_summary(window, &toasts);
        assert_eq!((count, kind), (1, Some(ToastKind::Error)));
    }

    fn showed_read_only_profile_toast(
        window: &mut VisualTestContext,
        toasts: &Entity<ToastHost>,
    ) -> bool {
        let expected = dbflux_i18n::t!("document.code.execution.toast.read_only_profile");
        window.update(|_, cx| toasts.read(cx).last_toast_title()) == Some(expected)
    }

    fn has_pending_dangerous_query(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
    ) -> bool {
        window.update(|_, cx| document.read(cx).pending.dangerous_query.is_some())
    }

    fn seed_table_details(window: &mut VisualTestContext, document: &Entity<CodeDocument>) {
        window.update(|_, cx| {
            let app_state = document.read(cx).app_state.clone();
            let profile_id = document.read(cx).connection_id.expect("connected");
            app_state.update(cx, |app, _| {
                app.set_table_details(
                    profile_id,
                    "main".to_string(),
                    None,
                    "users".to_string(),
                    dbflux_core::TableInfo {
                        name: "users".to_string(),
                        schema: None,
                        columns: Some(Vec::new()),
                        indexes: None,
                        foreign_keys: None,
                        constraints: None,
                        sample_fields: None,
                        presentation: Default::default(),
                        child_items: None,
                        storage_hints: None,
                        pseudo_columns: Box::default(),
                    },
                );
            });
        });
    }

    fn has_cached_table_details(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
    ) -> bool {
        window.update(|_, cx| {
            let profile_id = document.read(cx).connection_id.expect("connected");
            document
                .read(cx)
                .app_state
                .read(cx)
                .get_table_details(profile_id, "main", None, "users")
                .is_some()
        })
    }

    #[gpui::test]
    fn a_ddl_run_from_the_editor_drops_the_connections_cached_table_details(
        cx: &mut TestAppContext,
    ) {
        for ddl in [
            "CREATE TABLE t (id INTEGER)",
            "CREATE INDEX users_name ON users (name)",
        ] {
            let driver = FakeDriver::new(DbKind::SQLite);
            let (document, _toasts, window) = open_connected(cx, &driver, ddl);
            seed_table_details(window, &document);
            assert!(has_cached_table_details(window, &document));

            run_query(window, &document);

            assert!(!executed(&driver).is_empty(), "{ddl} must have run");
            assert!(
                !has_cached_table_details(window, &document),
                "{ddl} must drop the cached details"
            );
        }
    }

    #[gpui::test]
    fn an_alter_or_drop_run_from_the_editor_drops_the_connections_cached_table_details(
        cx: &mut TestAppContext,
    ) {
        for ddl in [
            "ALTER TABLE users ADD COLUMN nickname TEXT",
            "DROP TABLE users",
        ] {
            let driver = FakeDriver::new(DbKind::SQLite);
            let (document, _toasts, window) = open_connected(cx, &driver, ddl);
            seed_table_details(window, &document);

            run_query(window, &document);
            if has_pending_dangerous_query(window, &document) {
                window.update(|window, cx| {
                    document.update(cx, |document, cx| {
                        document.confirm_dangerous_query(false, window, cx);
                    });
                });
                settle(window);
            }

            assert!(!executed(&driver).is_empty(), "{ddl} must have run");
            assert!(
                !has_cached_table_details(window, &document),
                "{ddl} must drop the cached details"
            );
        }
    }

    #[gpui::test]
    fn a_ddl_run_whose_result_the_editor_discards_still_drops_the_cached_table_details(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_connected(cx, &driver, "CREATE INDEX users_name ON users (name)");
        seed_table_details(window, &document);

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.run_query(window, cx);
                // The editor's context changes while the statement runs.
                document.execution_session.invalidate();
            });
        });
        settle(window);

        assert!(!executed(&driver).is_empty(), "the statement ran");
        let discarded = window.update(|_, cx| {
            document
                .read(cx)
                .execution
                .execution_history
                .iter()
                .any(|record| {
                    record
                        .error
                        .as_deref()
                        .is_some_and(|e| e.contains("discarded"))
                })
        });
        assert!(discarded, "the editor discarded the result");
        assert!(!has_cached_table_details(window, &document));
    }

    #[gpui::test]
    fn a_failing_ddl_run_from_the_editor_still_drops_the_cached_table_details(
        cx: &mut TestAppContext,
    ) {
        let ddl = "CREATE INDEX users_name ON users (name)";
        let driver =
            FakeDriver::new(DbKind::SQLite).with_query_error(ddl, "later statement failed");
        let (document, _toasts, window) = open_connected(cx, &driver, ddl);
        seed_table_details(window, &document);

        run_query(window, &document);

        assert!(!executed(&driver).is_empty(), "the statement ran");
        assert!(!has_cached_table_details(window, &document));
    }

    #[gpui::test]
    fn a_select_run_from_the_editor_keeps_the_cached_table_details(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_connected(cx, &driver, "SELECT 1");
        seed_table_details(window, &document);

        run_query(window, &document);

        assert_eq!(executed(&driver).len(), 1);
        assert!(has_cached_table_details(window, &document));
    }

    #[gpui::test]
    fn a_read_only_profile_refuses_a_write_from_the_editor(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_connected_with_profile(
            cx,
            &driver,
            "UPDATE users SET name = 'a' WHERE id = 1",
            true,
        );

        run_query(window, &document);

        assert!(executed(&driver).is_empty(), "a write must not run");
        assert!(showed_read_only_profile_toast(window, &toasts));
    }

    #[gpui::test]
    fn a_read_only_profile_refuses_ddl_from_the_editor(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) =
            open_connected_with_profile(cx, &driver, "CREATE TABLE t (id INTEGER)", true);

        run_query(window, &document);

        assert!(executed(&driver).is_empty(), "DDL must not run");
        assert!(showed_read_only_profile_toast(window, &toasts));
    }

    #[gpui::test]
    fn a_read_only_profile_still_runs_a_read_from_the_editor(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_connected_with_profile(cx, &driver, "SELECT 1", true);

        run_query(window, &document);

        assert_eq!(
            executed(&driver),
            vec![("SELECT 1".to_string(), ReadOnlyEnforcement::None)]
        );
        assert!(!showed_read_only_profile_toast(window, &toasts));
    }

    #[gpui::test]
    fn a_read_only_profile_refuses_before_asking_to_confirm_a_dangerous_query(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) =
            open_connected_with_profile(cx, &driver, "DELETE FROM users", true);

        run_query(window, &document);

        assert!(!has_pending_dangerous_query(window, &document));
        assert!(executed(&driver).is_empty());
        assert!(showed_read_only_profile_toast(window, &toasts));
    }

    #[gpui::test]
    fn a_read_only_profile_refuses_a_confirmed_dangerous_query(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) =
            open_connected_with_profile(cx, &driver, "DELETE FROM users", true);

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.pending.dangerous_query = Some(super::super::PendingDangerousQuery {
                    origin: super::super::ExecutionOrigin::User,
                    query: "DELETE FROM users".to_string(),
                    kind: Some(dbflux_core::DangerousQueryKind::DeleteNoWhere),
                    in_new_tab: false,
                    suppress: false,
                    typed: None,
                });
                document.confirm_dangerous_query(false, window, cx);
            });
        });
        settle(window);

        assert!(
            executed(&driver).is_empty(),
            "a confirmed write must not run"
        );
        assert!(showed_read_only_profile_toast(window, &toasts));
    }

    #[gpui::test]
    fn a_writable_profile_still_runs_a_write_from_the_editor(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) =
            open_connected(cx, &driver, "UPDATE users SET name = 'a' WHERE id = 1");

        run_query(window, &document);

        assert_eq!(
            executed(&driver),
            vec![(
                "UPDATE users SET name = 'a' WHERE id = 1".to_string(),
                ReadOnlyEnforcement::None
            )]
        );
        assert!(!showed_read_only_profile_toast(window, &toasts));
    }

    fn showed_environment_toast(
        window: &mut VisualTestContext,
        toasts: &Entity<ToastHost>,
        key: &str,
    ) -> bool {
        let expected = environment_toast_title(key);
        window.update(|_, cx| toasts.read(cx).has_toast_titled(&expected))
    }

    /// The title of the toast an `environment_safety` message is shown under.
    fn environment_toast_title(key: &str) -> String {
        match key {
            "environment_safety.queued" => dbflux_i18n::t!("environment_safety.queued_title"),
            "environment_safety.warning" => dbflux_i18n::t!(
                "environment_safety.warning_title",
                rule = dbflux_ui_base::environment_gate::rule_label(EnvironmentRule::WarnOnly)
            ),
            _ => dbflux_i18n::t!("environment_safety.not_run_title"),
        }
    }

    const UPDATE_USERS: &str = "UPDATE users SET name = 'a' WHERE id = 1";

    #[gpui::test]
    fn a_read_only_environment_refuses_a_write_from_the_editor(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) =
            open_connected_in_environment(cx, &driver, UPDATE_USERS, EnvironmentRule::ReadOnly);

        run_query(window, &document);

        assert!(executed(&driver).is_empty(), "a write must not run");
        assert!(showed_environment_toast(
            window,
            &toasts,
            "environment_safety.refused_read_only"
        ));
    }

    #[gpui::test]
    fn a_read_only_environment_still_runs_a_read_from_the_editor(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_connected_in_environment(cx, &driver, "SELECT 1", EnvironmentRule::ReadOnly);

        run_query(window, &document);

        assert_eq!(executed(&driver).len(), 1);
    }

    #[gpui::test]
    fn a_destructive_block_refuses_before_asking_to_confirm_a_dangerous_query(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            "DROP TABLE users",
            EnvironmentRule::BlockDestructive,
        );

        run_query(window, &document);

        assert!(!has_pending_dangerous_query(window, &document));
        assert!(executed(&driver).is_empty());
        assert!(showed_environment_toast(
            window,
            &toasts,
            "environment_safety.refused_destructive"
        ));
    }

    #[gpui::test]
    fn a_destructive_block_lets_a_plain_write_run_from_the_editor(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::BlockDestructive,
        );

        run_query(window, &document);

        assert_eq!(executed(&driver).len(), 1);
    }

    #[gpui::test]
    fn an_environment_refuses_a_confirmed_dangerous_query(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            "DELETE FROM users",
            EnvironmentRule::ReadOnly,
        );

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.pending.dangerous_query = Some(super::super::PendingDangerousQuery {
                    origin: super::super::ExecutionOrigin::User,
                    query: "DELETE FROM users".to_string(),
                    kind: Some(dbflux_core::DangerousQueryKind::DeleteNoWhere),
                    in_new_tab: false,
                    suppress: false,
                    typed: None,
                });
                document.confirm_dangerous_query(false, window, cx);
            });
        });
        settle(window);

        assert!(
            executed(&driver).is_empty(),
            "a confirmed write must not run"
        );
        assert!(showed_environment_toast(
            window,
            &toasts,
            "environment_safety.refused_read_only"
        ));
    }

    /// Opens a code document on a connection named `shop-prod` in a
    /// production environment whose rule is `rule`.
    fn open_typed<'a>(
        cx: &'a mut TestAppContext,
        driver: &FakeDriver,
        content: &str,
        rule: EnvironmentRule,
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &'a mut VisualTestContext,
    ) {
        open_connected_configured(cx, driver, content, move |profile, app| {
            profile.name = "shop-prod".to_string();
            profile.environment = Some(ConnectionEnvironment::Production);
            let mut catalog = EnvironmentCatalog::default();
            catalog.set_rule(
                EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                rule,
            );
            app.set_environment_catalog(catalog);
        })
    }

    fn typed_prompt_is_open(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
    ) -> bool {
        window.update(|_, cx| {
            document
                .read(cx)
                .pending
                .dangerous_query
                .as_ref()
                .is_some_and(|pending| pending.typed.is_some())
        })
    }

    fn type_name(window: &mut VisualTestContext, document: &Entity<CodeDocument>, text: &str) {
        window.update(|window, cx| {
            let input = document
                .read(cx)
                .pending
                .dangerous_query
                .as_ref()
                .and_then(|pending| pending.typed.as_ref())
                .map(|typed| typed.input.clone())
                .expect("a typed prompt is open");
            input.update(cx, |input, cx| {
                input.set_value(text.to_string(), window, cx)
            });
        });
        settle(window);
    }

    fn press_run_anyway(window: &mut VisualTestContext, document: &Entity<CodeDocument>) {
        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.confirm_dangerous_query(false, window, cx)
            });
        });
        settle(window);
    }

    #[gpui::test]
    fn a_typed_confirmation_environment_asks_for_the_connection_name_before_a_write(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );

        run_query(window, &document);

        assert!(typed_prompt_is_open(window, &document));
        assert!(executed(&driver).is_empty(), "nothing runs before the name");
    }

    #[gpui::test]
    fn a_mismatched_name_keeps_run_anyway_from_running_the_write(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );
        run_query(window, &document);

        type_name(window, &document, "shop-pg");
        press_run_anyway(window, &document);

        assert!(typed_prompt_is_open(window, &document), "the dialog stays");
        assert!(executed(&driver).is_empty());

        type_name(window, &document, "shop-pro");
        press_run_anyway(window, &document);
        assert!(
            typed_prompt_is_open(window, &document),
            "a prefix is not enough"
        );
        type_name(window, &document, "SHOP-PROD");
        press_run_anyway(window, &document);
        assert!(
            typed_prompt_is_open(window, &document),
            "the match is exact"
        );
        assert!(executed(&driver).is_empty());
    }

    #[gpui::test]
    fn the_matching_name_runs_the_write_exactly_once(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );
        run_query(window, &document);

        type_name(window, &document, "shop-prod");
        press_run_anyway(window, &document);

        assert!(!has_pending_dangerous_query(window, &document));
        assert_eq!(executed(&driver).len(), 1);
        assert_eq!(executed(&driver)[0].0, UPDATE_USERS);
    }

    #[gpui::test]
    fn escape_cancels_the_typed_confirmation_and_nothing_runs(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );
        run_query(window, &document);
        type_name(window, &document, "shop-prod");

        window.simulate_keystrokes("escape");
        settle(window);

        assert!(!has_pending_dangerous_query(window, &document));
        assert!(executed(&driver).is_empty());
    }

    #[gpui::test]
    fn enter_runs_the_typed_confirmation_only_when_the_name_matches(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );
        run_query(window, &document);

        window.simulate_keystrokes("enter");
        settle(window);
        assert!(
            typed_prompt_is_open(window, &document),
            "empty name: Enter does nothing"
        );
        assert!(executed(&driver).is_empty());

        type_name(window, &document, "shop-prod");
        window.simulate_keystrokes("enter");
        settle(window);
        assert!(!has_pending_dangerous_query(window, &document));
        assert_eq!(executed(&driver).len(), 1);
    }

    #[gpui::test]
    fn a_dangerous_statement_under_a_typed_rule_shows_one_dialog_without_dont_ask_again(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            "DELETE FROM users",
            EnvironmentRule::TypedConfirmation,
        );
        run_query(window, &document);

        assert!(typed_prompt_is_open(window, &document));
        let dangerous = window.update(|_, cx| {
            document
                .read(cx)
                .pending
                .dangerous_query
                .as_ref()
                .and_then(|pending| pending.kind)
        });
        assert!(dangerous.is_some(), "the dangerous pattern is still named");

        type_name(window, &document, "shop-prod");
        press_run_anyway(window, &document);

        assert_eq!(executed(&driver).len(), 1, "one dialog, one run");
        assert!(!has_pending_dangerous_query(window, &document));
    }

    #[gpui::test]
    fn a_read_in_a_typed_confirmation_environment_runs_without_asking(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_typed(cx, &driver, "SELECT 1", EnvironmentRule::TypedConfirmation);

        run_query(window, &document);

        assert!(!has_pending_dangerous_query(window, &document));
        assert_eq!(executed(&driver).len(), 1);
    }

    #[gpui::test]
    fn a_different_statement_asks_again_after_a_confirmed_run(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );
        run_query(window, &document);
        type_name(window, &document, "shop-prod");
        press_run_anyway(window, &document);
        assert_eq!(executed(&driver).len(), 1);

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.set_content("UPDATE users SET name = 'b' WHERE id = 2", window, cx);
            });
        });
        run_query(window, &document);

        assert!(
            typed_prompt_is_open(window, &document),
            "the new statement asks"
        );
        assert_eq!(executed(&driver).len(), 1);
    }

    /// The confirmation a dialog gives for `subject` once "shop-prod" was typed.
    fn typed_for(subject: &str) -> TypedConfirmation {
        TypedConfirmation::from_dialog(
            "shop-prod",
            &dbflux_components::modals::TypedEntry::for_test("shop-prod"),
            subject,
        )
        .expect("matching name")
    }

    fn run_last_gate(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
        token: Option<TypedConfirmation>,
        query: &str,
    ) {
        let query = query.to_string();
        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.execution.typed_confirmation = token;
                document.execute_query_internal(
                    None,
                    query,
                    false,
                    ReadOnlyEnforcement::None,
                    window,
                    cx,
                );
            });
        });
        settle(window);
    }

    #[gpui::test]
    fn the_last_gate_refuses_a_typed_confirmation_environment_without_a_token(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );

        run_last_gate(window, &document, None, UPDATE_USERS);

        assert!(executed(&driver).is_empty());
        assert!(showed_environment_toast(
            window,
            &toasts,
            "environment_safety.confirmation_missing"
        ));
    }

    #[gpui::test]
    fn the_last_gate_refuses_a_token_for_another_statement(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );
        let other = typed_for("UPDATE users SET x = 1");

        run_last_gate(window, &document, Some(other), UPDATE_USERS);

        assert!(executed(&driver).is_empty());
    }

    #[gpui::test]
    fn the_last_gate_accepts_a_token_for_the_exact_statement(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );
        let token = typed_for(UPDATE_USERS);

        run_last_gate(window, &document, Some(token), UPDATE_USERS);

        assert_eq!(executed(&driver).len(), 1);
    }

    #[gpui::test]
    fn a_token_is_used_up_by_the_run_it_confirmed(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );
        let token = typed_for(UPDATE_USERS);
        run_last_gate(window, &document, Some(token), UPDATE_USERS);
        assert_eq!(executed(&driver).len(), 1);

        run_last_gate(window, &document, None, UPDATE_USERS);

        assert_eq!(executed(&driver).len(), 1, "the second run is refused");
    }

    fn dialog_title(window: &mut VisualTestContext, document: &Entity<CodeDocument>) -> String {
        window.update(|_, cx| {
            document.update(cx, |document, cx| {
                let pending = document.pending.dangerous_query.as_ref().expect("a dialog");
                document.typed_dialog_title(pending, cx)
            })
        })
    }

    #[gpui::test]
    fn a_typed_statement_that_changes_the_data_is_titled_as_a_data_change(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );

        run_query(window, &document);

        assert_eq!(dialog_title(window, &document), "Confirm data change");
    }

    #[gpui::test]
    fn a_typed_statement_that_changes_the_schema_is_titled_as_a_schema_change(
        cx: &mut TestAppContext,
    ) {
        for statement in [
            "CREATE TABLE t (id integer)",
            "CREATE INDEX i ON users (id)",
        ] {
            let driver = FakeDriver::new(DbKind::SQLite);
            let (document, _toasts, window) =
                open_typed(cx, &driver, statement, EnvironmentRule::TypedConfirmation);

            run_query(window, &document);

            assert!(typed_prompt_is_open(window, &document), "{statement}");
            assert_eq!(
                dialog_title(window, &document),
                "Confirm schema change",
                "{statement}"
            );
        }
    }

    #[gpui::test]
    fn changing_the_connection_closes_the_typed_dialog_and_drops_its_confirmation(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );
        run_query(window, &document);
        assert!(typed_prompt_is_open(window, &document));
        window.update(|_, cx| {
            document.update(cx, |document, _| {
                document.execution.typed_confirmation = Some(typed_for(UPDATE_USERS));
            })
        });

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                let other = dbflux_components::controls::DropdownItem::new(
                    uuid::Uuid::new_v4().to_string(),
                );
                document.on_connection_changed(&other, window, cx);
            })
        });

        assert!(!has_pending_dangerous_query(window, &document));
        assert!(window.update(|_, cx| document.read(cx).execution.typed_confirmation.is_none()));
    }

    fn dialog_notice(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
    ) -> Option<(String, String)> {
        window.update(|_, cx| {
            document
                .read(cx)
                .confirmation_environment(cx)
                .map(|notice| {
                    (
                        dbflux_components::primitives::environment_definition_tag_text(
                            &notice.definition,
                        ),
                        notice.rule_line,
                    )
                })
        })
    }

    #[gpui::test]
    fn the_dangerous_dialog_shows_the_environment_tag_and_its_rule(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_typed(cx, &driver, "DELETE FROM users", EnvironmentRule::WarnOnly);

        run_query(window, &document);

        assert!(has_pending_dangerous_query(window, &document));
        assert_eq!(
            dialog_notice(window, &document),
            Some(("Prod".to_string(), "Production rule: Warn only".to_string()))
        );
        assert!(
            window.debug_bounds("dangerous-environment-tag").is_some(),
            "the tag is drawn in the dialog"
        );
    }

    #[gpui::test]
    fn the_dangerous_dialog_of_an_environment_without_a_rule_says_so(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_connected_configured(cx, &driver, "DELETE FROM users", |profile, _| {
                profile.environment = Some(ConnectionEnvironment::Staging)
            });

        run_query(window, &document);

        assert_eq!(
            dialog_notice(window, &document),
            Some((
                "Staging".to_string(),
                "Staging has no safety rule.".to_string()
            ))
        );
    }

    #[gpui::test]
    fn the_dangerous_dialog_names_a_custom_environment_and_its_rule(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let id = uuid::Uuid::from_u128(11);
        let (document, _toasts, window) =
            open_connected_configured(cx, &driver, "DELETE FROM users", move |profile, app| {
                profile.custom_environment_id = Some(id);
                let mut catalog = EnvironmentCatalog::default();
                catalog.upsert_custom(
                    id,
                    "QA".to_string(),
                    dbflux_core::EnvironmentTone::Success,
                    EnvironmentRule::WarnOnly,
                );
                app.set_environment_catalog(catalog);
            });

        run_query(window, &document);

        assert_eq!(
            dialog_notice(window, &document),
            Some(("QA".to_string(), "QA rule: Warn only".to_string()))
        );
    }

    #[gpui::test]
    fn the_dangerous_dialog_of_a_connection_without_an_environment_shows_no_tag(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_connected(cx, &driver, "DELETE FROM users");

        run_query(window, &document);

        assert!(has_pending_dangerous_query(window, &document));
        assert_eq!(dialog_notice(window, &document), None);
        assert!(window.debug_bounds("dangerous-environment-tag").is_none());
    }

    #[gpui::test]
    fn the_connection_selector_shows_the_tag_of_a_custom_environment(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let id = uuid::Uuid::from_u128(12);
        let (document, _toasts, window) =
            open_connected_configured(cx, &driver, "SELECT 1", move |profile, app| {
                profile.custom_environment_id = Some(id);
                let mut catalog = EnvironmentCatalog::default();
                catalog.upsert_custom(
                    id,
                    "qa-eu".to_string(),
                    dbflux_core::EnvironmentTone::Success,
                    EnvironmentRule::None,
                );
                app.set_environment_catalog(catalog);
            });
        window.update(|_, cx| {
            document.update(cx, |document, cx| document.sync_context_dropdowns(cx))
        });

        let badge = window.update(|_, cx| {
            document
                .read(cx)
                .source
                .connection_dropdown
                .read(cx)
                .label_badge()
                .cloned()
        });
        let badge = badge.expect("a custom environment has a tag");
        assert_eq!(badge.label.as_ref(), "qa-eu");
        assert_eq!(
            badge.tone,
            dbflux_components::primitives::environment_tone_badge(
                dbflux_core::EnvironmentTone::Success
            )
        );
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn an_approval_environment_queues_a_write_from_the_editor(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::RequireApproval,
        );

        run_query(window, &document);

        assert!(executed(&driver).is_empty(), "a queued write must not run");
        assert!(showed_environment_toast(
            window,
            &toasts,
            "environment_safety.queued"
        ));
        let pending = window.update(|_, cx| {
            document
                .read(cx)
                .app_state
                .read(cx)
                .list_mcp_pending_executions()
                .expect("pending executions")
        });
        assert_eq!(pending.len(), 1);
    }

    #[cfg(feature = "mcp")]
    fn approve_pending(window: &mut VisualTestContext, document: &Entity<CodeDocument>) {
        window.update(|_, cx| {
            let app_state = document.read(cx).app_state.clone();
            app_state.update(cx, |app, _| {
                for item in app.list_mcp_pending_executions().expect("pending") {
                    app.approve_mcp_pending_execution(&item.id)
                        .expect("approve");
                }
            });
        });
    }

    #[cfg(feature = "mcp")]
    fn pending_count(window: &mut VisualTestContext, document: &Entity<CodeDocument>) -> usize {
        window.update(|_, cx| {
            document
                .read(cx)
                .app_state
                .read(cx)
                .list_mcp_pending_executions()
                .expect("pending")
                .iter()
                .filter(|item| item.status == "pending")
                .count()
        })
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn an_approved_editor_write_runs_once_then_queues_again(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::RequireApproval,
        );

        run_query(window, &document);
        assert!(executed(&driver).is_empty());
        approve_pending(window, &document);

        run_query(window, &document);
        assert_eq!(executed(&driver).len(), 1, "the approved write runs once");

        run_query(window, &document);
        assert_eq!(executed(&driver).len(), 1, "the approval was consumed");
        assert_eq!(pending_count(window, &document), 1, "queued again");
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn an_approval_does_not_outlive_a_rule_tightened_to_read_only(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::RequireApproval,
        );

        run_query(window, &document);
        approve_pending(window, &document);
        window.update(|_, cx| {
            let app_state = document.read(cx).app_state.clone();
            app_state.update(cx, |app, _| {
                let mut catalog = EnvironmentCatalog::default();
                catalog.set_rule(
                    EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                    EnvironmentRule::ReadOnly,
                );
                app.set_environment_catalog(catalog);
            });
        });

        run_query(window, &document);

        assert!(executed(&driver).is_empty(), "the refusal wins");
        assert!(showed_environment_toast(
            window,
            &toasts,
            "environment_safety.refused_read_only"
        ));
    }

    #[cfg(feature = "mcp")]
    fn approved_count(window: &mut VisualTestContext, document: &Entity<CodeDocument>) -> usize {
        window.update(|_, cx| {
            document
                .read(cx)
                .app_state
                .read(cx)
                .unused_environment_approvals()
        })
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn dangerous_statement_under_approval_confirms_queues_then_runs_once(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            "DELETE FROM users",
            EnvironmentRule::RequireApproval,
        );
        let confirm = |window: &mut VisualTestContext| {
            run_query(window, &document);
            assert!(has_pending_dangerous_query(window, &document));
            window.update(|window, cx| {
                document.update(cx, |document, cx| {
                    document.confirm_dangerous_query(false, window, cx);
                });
            });
            settle(window);
        };

        confirm(window);
        assert!(executed(&driver).is_empty());
        assert_eq!(pending_count(window, &document), 1);
        approve_pending(window, &document);

        confirm(window);
        assert_eq!(executed(&driver).len(), 1);
        assert_eq!(approved_count(window, &document), 0);
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn new_tab_run_under_approval_queues_and_runs_once(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::RequireApproval,
        );
        let run_in_new_tab = |window: &mut VisualTestContext| {
            window.update(|window, cx| {
                document.update(cx, |document, cx| {
                    document.run_query_text(
                        super::super::ExecutionOrigin::User,
                        UPDATE_USERS.to_string(),
                        true,
                        window,
                        cx,
                    );
                });
            });
            settle(window);
        };

        run_in_new_tab(window);
        assert!(executed(&driver).is_empty());
        approve_pending(window, &document);
        run_in_new_tab(window);
        assert_eq!(executed(&driver).len(), 1);
        run_in_new_tab(window);
        assert_eq!(executed(&driver).len(), 1);
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn approval_for_one_database_does_not_run_on_another(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::RequireApproval,
        );
        let set_database = |window: &mut VisualTestContext, database: &str| {
            window.update(|_, cx| {
                document.update(cx, |document, _| {
                    document.source.exec_ctx.database = Some(database.to_string());
                });
            });
        };

        set_database(window, "x");
        run_query(window, &document);
        approve_pending(window, &document);

        set_database(window, "y");
        run_query(window, &document);

        assert!(
            executed(&driver).is_empty(),
            "the approval was for database x"
        );
        assert_eq!(approved_count(window, &document), 1);
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn read_only_profile_set_after_approval_keeps_the_approval(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::RequireApproval,
        );
        run_query(window, &document);
        approve_pending(window, &document);
        save_profile_read_only_flag(window, &document, true);

        run_query(window, &document);

        assert!(executed(&driver).is_empty());
        assert!(showed_read_only_profile_toast(window, &toasts));
        assert_eq!(approved_count(window, &document), 1);
    }

    #[cfg(not(feature = "mcp"))]
    #[gpui::test]
    fn an_approval_environment_refuses_a_write_from_the_editor_without_mcp(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_connected_in_environment(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::RequireApproval,
        );

        run_query(window, &document);

        assert!(executed(&driver).is_empty(), "a write must not run");
        assert!(showed_environment_toast(
            window,
            &toasts,
            "environment_safety.approval_requires_mcp"
        ));
    }

    #[gpui::test]
    fn a_warn_only_environment_warns_and_runs_a_write_from_the_editor(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) =
            open_connected_in_environment(cx, &driver, UPDATE_USERS, EnvironmentRule::WarnOnly);

        run_query(window, &document);

        assert_eq!(
            executed(&driver).len(),
            1,
            "the write runs after the warning"
        );
        assert!(showed_environment_toast(
            window,
            &toasts,
            "environment_safety.warning"
        ));
    }

    #[gpui::test]
    fn an_environment_without_a_rule_runs_a_write_from_the_editor_as_before(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) =
            open_connected_in_environment(cx, &driver, UPDATE_USERS, EnvironmentRule::None);

        run_query(window, &document);

        assert_eq!(
            executed(&driver),
            vec![(UPDATE_USERS.to_string(), ReadOnlyEnforcement::None)]
        );
        for key in [
            "environment_safety.refused_read_only",
            "environment_safety.warning",
        ] {
            assert!(!showed_environment_toast(window, &toasts, key));
        }
    }

    #[gpui::test]
    fn a_profile_saved_as_read_only_while_connecting_opens_read_only(cx: &mut TestAppContext) {
        cx.update(theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let toasts = cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host: host.clone() });
            host
        });
        let app_state = cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("in-memory storage"),
            )
            .expect("app state")
        });

        let driver = FakeDriver::new(DbKind::SQLite);
        let profile_at_connect_start = ConnectionProfile::new(
            "fake",
            DbConfig::SQLite {
                path: ":memory:".into(),
                connection_id: None,
            },
        );
        let profile_id = profile_at_connect_start.id;
        let connection = driver
            .connect_arc(&profile_at_connect_start)
            .expect("fake connection");

        cx.update(|cx| {
            app_state.update(cx, |app, _| {
                app.profiles_mut().push(profile_at_connect_start.clone());

                let mut saved = profile_at_connect_start.clone();
                saved.read_only_flag = true;
                app.update_profile(saved);

                app.apply_connect_profile(
                    profile_at_connect_start,
                    connection,
                    None,
                    None,
                    false,
                    WritePrivilege::Unknown,
                );
            });
        });

        let (document, _outside, window) = host_modal(cx, move |window, cx| {
            let mut document =
                CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx);
            document.connection_id = Some(profile_id);
            document.set_content("UPDATE users SET name = 'a' WHERE id = 1", window, cx);
            document
        });
        window.run_until_parked();

        run_query(window, &document);

        assert!(executed(&driver).is_empty());
        assert!(showed_read_only_profile_toast(window, &toasts));
    }

    /// Saves the document's connected profile with `read_only_flag`, as the
    /// connection manager does when the user edits an open connection.
    fn save_profile_read_only_flag(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
        read_only_flag: bool,
    ) {
        window.update(|_, cx| {
            let app_state = document.read(cx).app_state.clone();
            let profile_id = document.read(cx).connection_id.expect("connected");

            app_state.update(cx, |app, _| {
                let mut profile = app
                    .connections()
                    .get(&profile_id)
                    .expect("profile is connected")
                    .profile
                    .clone();
                profile.read_only_flag = read_only_flag;
                app.update_profile(profile);
            });
        });
    }

    #[gpui::test]
    fn saving_an_open_profile_as_read_only_refuses_the_next_write(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) =
            open_connected(cx, &driver, "UPDATE users SET name = 'a' WHERE id = 1");

        save_profile_read_only_flag(window, &document, true);
        run_query(window, &document);

        assert!(executed(&driver).is_empty());
        assert!(showed_read_only_profile_toast(window, &toasts));
    }

    #[gpui::test]
    fn saving_an_open_profile_as_writable_keeps_it_read_only_until_reconnect(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_connected_with_profile(
            cx,
            &driver,
            "UPDATE users SET name = 'a' WHERE id = 1",
            true,
        );

        save_profile_read_only_flag(window, &document, false);
        run_query(window, &document);

        assert!(executed(&driver).is_empty());
        assert!(showed_read_only_profile_toast(window, &toasts));
    }

    #[gpui::test]
    fn a_manual_run_requests_no_read_only_enforcement(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite).with_read_only_enforcement();
        let (document, _toasts, window) = open_connected(cx, &driver, "SELECT 1");

        window.update(|window, cx| {
            document.update(cx, |document, cx| document.run_query(window, cx));
        });
        settle(window);

        assert_eq!(
            executed(&driver),
            vec![("SELECT 1".to_string(), ReadOnlyEnforcement::None)]
        );
    }

    #[gpui::test]
    fn auto_refresh_falls_back_to_manual_when_the_driver_cannot_enforce_read_only(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, toasts, window) = open_connected(cx, &driver, "SELECT 1");

        assert!(!can_auto_refresh(window, &document));

        auto_refresh_tick(window, &document);

        assert!(executed(&driver).is_empty(), "nothing may run unenforced");
        assert_eq!(refresh_policy(window, &document), RefreshPolicy::Manual);
        assert!(showed_blocked_toast(window, &toasts));
    }

    #[gpui::test]
    fn auto_refresh_falls_back_to_manual_when_the_driver_refuses_at_execution(
        cx: &mut TestAppContext,
    ) {
        let driver = FakeDriver::new(DbKind::SQLite).with_read_only_refusal();
        let (document, toasts, window) = open_connected(cx, &driver, "SELECT 1");

        auto_refresh_tick(window, &document);

        assert_eq!(
            executed(&driver),
            vec![("SELECT 1".to_string(), ReadOnlyEnforcement::Required)]
        );
        assert_eq!(refresh_policy(window, &document), RefreshPolicy::Manual);
        assert!(showed_blocked_toast(window, &toasts));
        assert_eq!(
            window.update(|_, cx| toasts.read(cx).toast_count()),
            1,
            "a refusal shows only the blocked warning, not a query failure"
        );
    }

    #[gpui::test]
    fn a_selection_holding_a_write_is_not_auto_refreshable(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite).with_read_only_enforcement();
        let content = "SELECT 'DELETE FROM items'";
        let (document, _toasts, window) = open_connected(cx, &driver, content);

        assert!(
            can_auto_refresh(window, &document),
            "the whole buffer is a read"
        );

        let start = content.find("DELETE").expect("write inside the literal");
        select(window, &document, start..start + "DELETE FROM items".len());

        assert!(!can_auto_refresh(window, &document));
    }

    #[gpui::test]
    fn a_read_selection_is_auto_refreshable_and_is_what_runs(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite).with_read_only_enforcement();
        let content = "SELECT 1;\nDELETE FROM items";
        let (document, _toasts, window) = open_connected(cx, &driver, content);

        assert!(
            !can_auto_refresh(window, &document),
            "the whole buffer holds a write"
        );

        select(window, &document, 0.."SELECT 1".len());
        assert!(can_auto_refresh(window, &document));

        auto_refresh_tick(window, &document);

        assert_eq!(
            executed(&driver),
            vec![("SELECT 1".to_string(), ReadOnlyEnforcement::Required)]
        );
    }

    /// The audit events of `category` the app has recorded, oldest first.
    fn audit_details(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
        action: &str,
    ) -> Vec<serde_json::Value> {
        window.update(|_, cx| {
            let app_state = document.read(cx).app_state.clone();
            let mut events = app_state
                .read(cx)
                .storage_runtime()
                .audit()
                .expect("audit repository")
                .query(&dbflux_storage::repositories::audit::AuditQueryFilter::default())
                .expect("query audit")
                .into_iter()
                .filter(|event| event.action.as_deref() == Some(action))
                .collect::<Vec<_>>();
            events.sort_by_key(|event| event.id);
            events
                .into_iter()
                .map(|event| {
                    serde_json::from_str(event.details_json.as_deref().unwrap_or("{}"))
                        .expect("details are json")
                })
                .collect()
        })
    }

    fn enable_audit(window: &mut VisualTestContext, document: &Entity<CodeDocument>) {
        window.update(|_, cx| {
            document
                .read(cx)
                .app_state
                .read(cx)
                .audit_service()
                .set_enabled(true)
        });
    }

    fn environment_keys(details: &serde_json::Value) -> Vec<String> {
        details
            .as_object()
            .expect("object")
            .keys()
            .filter(|key| key.starts_with("environment"))
            .cloned()
            .collect()
    }

    #[gpui::test]
    fn a_query_event_records_the_built_in_environment(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_connected_in_environment(cx, &driver, "SELECT 1", EnvironmentRule::None);
        enable_audit(window, &document);

        run_query(window, &document);

        let events = audit_details(window, &document, "query_execute");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["environment"], "production");
        assert_eq!(events[0]["environment_name"], "Production");
        assert!(events[0].get("environment_rule").is_none());
    }

    #[gpui::test]
    fn a_query_event_records_a_custom_environment(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let custom = uuid::Uuid::new_v4();
        let (document, _toasts, window) =
            open_connected_configured(cx, &driver, "SELECT 1", move |profile, app| {
                profile.custom_environment_id = Some(custom);
                let mut catalog = EnvironmentCatalog::default();
                catalog.upsert_custom(
                    custom,
                    "QA".to_string(),
                    dbflux_core::EnvironmentTone::Neutral,
                    EnvironmentRule::None,
                );
                app.set_environment_catalog(catalog);
            });
        enable_audit(window, &document);

        run_query(window, &document);

        let events = audit_details(window, &document, "query_execute");
        assert_eq!(events[0]["environment"], format!("custom:{custom}"));
        assert_eq!(events[0]["environment_name"], "QA");
    }

    #[gpui::test]
    fn a_warned_write_records_the_rule_and_the_warning(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_connected_in_environment(cx, &driver, UPDATE_USERS, EnvironmentRule::WarnOnly);
        enable_audit(window, &document);

        run_query(window, &document);

        let events = audit_details(window, &document, "query_execute");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["environment_rule"], "warn_only");
        assert_eq!(events[0]["environment_decision"], "warn");
    }

    #[gpui::test]
    fn a_connection_without_an_environment_records_no_environment_keys(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_connected(cx, &driver, UPDATE_USERS);
        enable_audit(window, &document);

        run_query(window, &document);

        let events = audit_details(window, &document, "query_execute");
        assert_eq!(events.len(), 1);
        assert!(environment_keys(&events[0]).is_empty(), "{:?}", events[0]);
    }

    #[gpui::test]
    fn a_confirmed_dangerous_query_event_records_the_environment(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_connected_in_environment(cx, &driver, "DELETE FROM users", EnvironmentRule::None);
        enable_audit(window, &document);

        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.pending.dangerous_query = Some(super::super::PendingDangerousQuery {
                    origin: super::super::ExecutionOrigin::User,
                    query: "DELETE FROM users".to_string(),
                    kind: Some(dbflux_core::DangerousQueryKind::DeleteNoWhere),
                    in_new_tab: false,
                    suppress: false,
                    typed: None,
                });
                document.confirm_dangerous_query(false, window, cx);
            });
        });
        settle(window);

        let events = audit_details(window, &document, "dangerous_query_confirmed");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["environment"], "production");
    }

    #[gpui::test]
    fn an_environment_refusal_is_audited_with_the_rule_and_the_refusal(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_connected_in_environment(cx, &driver, UPDATE_USERS, EnvironmentRule::ReadOnly);

        let ((), events) = dbflux_ui_base::user_error::capture::capture_user_error_events(|| {
            run_query(window, &document);
        });

        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].get("environment").map(String::as_str),
            Some("production")
        );
        assert_eq!(
            events[0].get("environment_name").map(String::as_str),
            Some("Production")
        );
        assert_eq!(
            events[0].get("environment_rule").map(String::as_str),
            Some("read_only")
        );
        assert_eq!(
            events[0].get("environment_decision").map(String::as_str),
            Some("refuse")
        );
    }

    #[gpui::test]
    fn a_missing_typed_confirmation_is_audited_with_the_rule(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_typed(
            cx,
            &driver,
            UPDATE_USERS,
            EnvironmentRule::TypedConfirmation,
        );

        let ((), events) = dbflux_ui_base::user_error::capture::capture_user_error_events(|| {
            run_last_gate(window, &document, None, UPDATE_USERS);
        });

        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].get("environment").map(String::as_str),
            Some("production")
        );
        assert_eq!(
            events[0].get("environment_rule").map(String::as_str),
            Some("typed_confirmation")
        );
        assert_eq!(
            events[0].get("environment_decision").map(String::as_str),
            Some("confirm_typed")
        );
    }

    /// A script the desktop cannot tell is a read without the driver.
    const UNRATED_READ: &str = "db.users.distinctNames()";
    const UNRATED_WRITE: &str = "db.users.renameAll()";

    /// Rates nothing and flags nothing, as a linked connection's service does
    /// for a language it has no rules for.
    struct UnratedService;

    impl dbflux_core::LanguageService for UnratedService {
        fn validate(&self, _query: &str) -> dbflux_core::ValidationResult {
            dbflux_core::ValidationResult::Valid
        }

        fn detect_dangerous(&self, _query: &str) -> Option<DangerousQueryKind> {
            None
        }
    }

    fn open_read_only_unrated<'a>(
        cx: &'a mut TestAppContext,
        driver: &FakeDriver,
        remote: bool,
    ) -> (
        Entity<CodeDocument>,
        Entity<ToastHost>,
        &'a mut VisualTestContext,
    ) {
        open_connected_wrapped(
            cx,
            driver,
            UNRATED_READ,
            move |profile, app| {
                profile.read_only_flag = true;
                if remote {
                    on_vps_agents(profile, app);
                }
            },
            |connection| Arc::new(ServedBy(connection, &UnratedService)),
        )
    }

    #[gpui::test]
    fn a_linked_read_only_connection_leaves_the_rating_to_the_machine(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::MongoDB);
        let (document, _toasts, window) = open_read_only_unrated(cx, &driver, true);

        run_query(window, &document);

        assert_eq!(
            executed(&driver),
            vec![(UNRATED_READ.to_string(), ReadOnlyEnforcement::None)]
        );
    }

    #[gpui::test]
    fn a_linked_read_only_connection_shows_the_machines_refusal(cx: &mut TestAppContext) {
        const REFUSAL: &str = "vps-agents refused the statement: the profile is read-only.";
        let driver = FakeDriver::new(DbKind::MongoDB).with_query_error(UNRATED_WRITE, REFUSAL);
        let (document, toasts, window) = open_read_only_unrated(cx, &driver, true);
        window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.set_content(UNRATED_WRITE, window, cx)
            });
        });
        enable_audit(window, &document);

        run_query(window, &document);

        assert_eq!(executed(&driver).len(), 1, "the machine decides");
        let title = dbflux_i18n::t!("document.code.execution.result_title.query_failed");
        assert_eq!(toast_summary(window, &toasts).2, Some(title.to_string()));

        // The toast's body is that same error text.
        let errors: Vec<String> = window.update(|_, cx| {
            let app_state = document.read(cx).app_state.clone();
            app_state
                .read(cx)
                .storage_runtime()
                .audit()
                .expect("audit repository")
                .query(&dbflux_storage::repositories::audit::AuditQueryFilter::default())
                .expect("query audit")
                .into_iter()
                .filter_map(|event| event.error_message)
                .collect()
        });
        assert!(
            errors.iter().any(|error| error.contains(REFUSAL)),
            "{errors:?}"
        );
    }

    #[gpui::test]
    fn a_local_read_only_connection_still_refuses_before_it_sends(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::MongoDB);
        let (document, toasts, window) = open_read_only_unrated(cx, &driver, false);

        run_query(window, &document);

        assert!(executed(&driver).is_empty());
        let expected = dbflux_i18n::t!("document.code.execution.toast.read_only_profile");
        assert_eq!(toast_summary(window, &toasts).2, Some(expected));
    }

    /// CloudWatch's shape: a SQL driver whose editor also takes log pipelines.
    struct LogPipelineService;

    impl dbflux_core::LanguageService for LogPipelineService {
        fn validate(&self, _query: &str) -> dbflux_core::ValidationResult {
            dbflux_core::ValidationResult::Valid
        }

        fn detect_dangerous(&self, _query: &str) -> Option<DangerousQueryKind> {
            None
        }

        fn classify_non_sql_text(
            &self,
            query: &str,
        ) -> Option<dbflux_core::ExecutionClassification> {
            dbflux_core::classify_log_pipeline(query)
        }
    }

    /// InfluxDB's two dialects, as its driver rates them.
    struct InfluxService;

    impl dbflux_core::LanguageService for InfluxService {
        fn validate(&self, _query: &str) -> dbflux_core::ValidationResult {
            dbflux_core::ValidationResult::Valid
        }

        fn detect_dangerous(&self, _query: &str) -> Option<DangerousQueryKind> {
            None
        }

        fn classify_execution(&self, query: &str) -> Option<dbflux_core::ExecutionClassification> {
            Some(dbflux_core::classify_influx_query(query))
        }

        fn classify_in_mode(
            &self,
            query: &str,
            mode: &str,
        ) -> Option<dbflux_core::ExecutionClassification> {
            dbflux_core::classify_influx_query_in_mode(query, mode)
        }
    }

    #[gpui::test]
    fn a_local_read_only_connection_rates_by_the_selected_query_mode(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::InfluxDB);
        let (document, toasts, window) = open_connected_wrapped(
            cx,
            &driver,
            r#"--1 to(tables: range(tables: from(bucket: "a"), start: -1h), bucket: "b")"#,
            |profile, _| profile.read_only_flag = true,
            |connection| Arc::new(ServedBy(connection, &InfluxService)),
        );
        run_query(window, &document);

        assert!(executed(&driver).is_empty());
        let expected = dbflux_i18n::t!("document.code.execution.toast.read_only_profile");
        assert_eq!(toast_summary(window, &toasts).2, Some(expected));
    }

    /// A connection with another language service.
    struct ServedBy(
        Arc<dyn Connection>,
        &'static dyn dbflux_core::LanguageService,
    );

    impl Connection for ServedBy {
        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            self.0.metadata()
        }

        fn ping(&self) -> Result<(), DbError> {
            self.0.ping()
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        fn execute(&self, request: &dbflux_core::QueryRequest) -> Result<QueryResult, DbError> {
            self.0.execute(request)
        }

        fn cancel(&self, handle: &dbflux_core::QueryHandle) -> Result<(), DbError> {
            self.0.cancel(handle)
        }

        fn schema(&self) -> Result<dbflux_core::SchemaSnapshot, DbError> {
            self.0.schema()
        }

        fn kind(&self) -> DbKind {
            self.0.kind()
        }

        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            self.0.schema_loading_strategy()
        }

        fn dialect(&self) -> &dyn dbflux_core::SqlDialect {
            self.0.dialect()
        }

        fn language_service(&self) -> &dyn dbflux_core::LanguageService {
            self.1
        }

        fn source_context_spec(&self) -> Option<dbflux_core::SourceContextSpec> {
            (self.0.kind() == DbKind::InfluxDB).then(|| {
                let mode = |value: &str, query_language| dbflux_core::SourceQueryMode {
                    value: value.to_string(),
                    label: value.to_string(),
                    query_language,
                };
                dbflux_core::SourceContextSpec {
                    targets_label: "Bucket".to_string(),
                    targets_placeholder: "Bucket".to_string(),
                    default_target: None,
                    start_label: "Start".to_string(),
                    end_label: "End".to_string(),
                    query_mode_label: Some("Language".to_string()),
                    query_modes: vec![
                        mode("influxql", QueryLanguage::InfluxQuery),
                        mode("flux", QueryLanguage::Flux),
                    ],
                    default_query_mode: Some("flux".to_string()),
                }
            })
        }
    }

    #[gpui::test]
    fn a_log_read_that_asked_nothing_records_no_confirmation(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) = open_connected_wrapped(
            cx,
            &driver,
            "fields @timestamp",
            |profile, app| {
                profile.environment = Some(ConnectionEnvironment::Production);
                let mut catalog = EnvironmentCatalog::default();
                catalog.set_rule(
                    EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                    EnvironmentRule::TypedConfirmation,
                );
                app.set_environment_catalog(catalog);
            },
            |connection| Arc::new(ServedBy(connection, &LogPipelineService)),
        );
        enable_audit(window, &document);

        run_query(window, &document);

        assert_eq!(executed(&driver).len(), 1, "nothing was asked");
        let events = audit_details(window, &document, "query_execute");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["environment"], "production");
        assert!(
            events[0].get("environment_decision").is_none(),
            "{events:?}"
        );
    }

    fn on_machine(profile: &mut ConnectionProfile) {
        profile.runtime.origin = Some(dbflux_core::ConnectionOrigin {
            machine_id: "m1".to_string(),
            machine_name: "vps-agents".to_string(),
            profile_id: "remote-1".to_string(),
        });
    }

    fn on_vps_agents(profile: &mut ConnectionProfile, app: &mut AppStateEntity) {
        on_machine(profile);
        app.pin_machine_link_state("m1", connected_link());
    }

    fn connected_link() -> dbflux_app::machine_links::LinkState {
        dbflux_app::machine_links::LinkState::Connected {
            server_version: "0.13".to_string(),
            capabilities: Vec::new(),
            server_id: None,
            egress_mode: None,
        }
    }

    fn unreachable_link() -> dbflux_app::machine_links::LinkState {
        dbflux_app::machine_links::LinkState::Unreachable {
            reason: dbflux_app::machine_links::UnreachableReason::ConnectionLost(
                "gone".to_string(),
            ),
            attempt: 1,
            retry_in: std::time::Duration::from_secs(5),
        }
    }

    /// The segment the connection chip draws for the machine, if any.
    fn chip_segment(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
    ) -> Option<bolt::controls::LabelSegment> {
        window.update(|_, cx| {
            document
                .read(cx)
                .source
                .connection_dropdown
                .read(cx)
                .label_segment()
                .cloned()
        })
    }

    fn chip_name(
        window: &mut VisualTestContext,
        document: &Entity<CodeDocument>,
    ) -> Option<String> {
        window.update(|_, cx| {
            document
                .read(cx)
                .source
                .connection_dropdown
                .read(cx)
                .aria_label_text()
                .map(|name| name.to_string())
        })
    }

    fn open_prod(
        cx: &mut TestAppContext,
        remote: bool,
    ) -> (Entity<CodeDocument>, &mut VisualTestContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_connected_configured(cx, &driver, "SELECT 1", move |profile, app| {
                profile.name = "shop-prod".to_string();
                profile.environment = Some(ConnectionEnvironment::Production);
                if remote {
                    on_vps_agents(profile, app);
                }
            });
        (document, window)
    }

    #[gpui::test]
    fn a_connection_that_runs_on_a_machine_carries_it_as_a_muted_segment_of_its_chip(
        cx: &mut TestAppContext,
    ) {
        let (document, window) = open_prod(cx, true);

        let segment = chip_segment(window, &document).expect("a remote connection has a segment");
        assert_eq!(segment.text, "vps-agents");
        assert_eq!(segment.tone, bolt::primitives::BadgeTone::Neutral);
        assert!(window.debug_bounds("dropdown-label-segment").is_some());
        assert!(
            window.debug_bounds("exec-machine-chip").is_none(),
            "the accent-filled machine chip is gone"
        );
    }

    #[gpui::test]
    fn a_local_connection_has_no_machine_segment(cx: &mut TestAppContext) {
        let (document, window) = open_prod(cx, false);

        assert!(chip_segment(window, &document).is_none());
        assert!(window.debug_bounds("dropdown-label-segment").is_none());
    }

    #[gpui::test]
    fn no_banner_is_drawn_above_the_editor_for_a_remote_or_a_production_connection(
        cx: &mut TestAppContext,
    ) {
        for remote in [true, false] {
            let (_document, window) = open_prod(cx, remote);

            assert!(window.debug_bounds("origin-banner").is_none());
            assert!(window.debug_bounds("production-banner").is_none());
        }
    }

    #[gpui::test]
    fn a_production_connection_chip_has_the_ring_and_a_development_one_does_not(
        cx: &mut TestAppContext,
    ) {
        let (_document, window) = open_prod(cx, true);
        assert!(
            window
                .debug_bounds("exec-connection-production-ring")
                .is_some()
        );

        let (_document, window) = open_prod(cx, false);
        assert!(
            window
                .debug_bounds("exec-connection-production-ring")
                .is_some()
        );

        let driver = FakeDriver::new(DbKind::SQLite);
        let (_document, _toasts, window) =
            open_connected_configured(cx, &driver, "SELECT 1", |profile, _| {
                profile.environment = Some(ConnectionEnvironment::Development);
            });
        assert!(
            window
                .debug_bounds("exec-connection-production-ring")
                .is_none()
        );
    }

    #[gpui::test]
    fn the_chip_is_one_control_named_by_connection_environment_and_machine(
        cx: &mut TestAppContext,
    ) {
        let (document, window) = open_prod(cx, true);
        assert_eq!(
            chip_name(window, &document).as_deref(),
            Some("shop-prod, Production, on vps-agents")
        );

        let (document, window) = open_prod(cx, false);
        assert_eq!(
            chip_name(window, &document).as_deref(),
            Some("shop-prod, Production")
        );
    }

    #[gpui::test]
    fn the_badge_and_the_segment_carry_the_old_banner_texts_as_tooltips(cx: &mut TestAppContext) {
        let (document, window) = open_prod(cx, true);

        let (badge, segment) = window.update(|_, cx| {
            let dropdown = document.read(cx).source.connection_dropdown.read(cx);
            (
                dropdown
                    .label_badge()
                    .and_then(|badge| badge.tooltip.clone()),
                dropdown
                    .label_segment()
                    .and_then(|segment| segment.tooltip.clone()),
            )
        });

        assert_eq!(
            badge.as_deref(),
            Some(
                "Production connection. Dangerous statements ask for confirmation before they run."
            )
        );
        assert_eq!(segment.as_deref(), Some("Runs on vps-agents."));
    }

    #[gpui::test]
    fn an_unreachable_machine_turns_the_segment_red_and_it_recovers(cx: &mut TestAppContext) {
        let (document, window) = open_prod(cx, true);
        let app_state = window.update(|_, cx| document.read(cx).app_state.clone());

        window.update(|_, cx| {
            app_state.update(cx, |app, _| {
                app.pin_machine_link_state("m1", unreachable_link())
            });
        });
        window.run_until_parked();

        let segment = chip_segment(window, &document).expect("segment");
        assert_eq!(segment.text, "vps-agents · unreachable");
        assert_eq!(segment.tone, bolt::primitives::BadgeTone::Danger);

        window.update(|_, cx| {
            app_state.update(cx, |app, _| {
                app.pin_machine_link_state("m1", connected_link())
            });
        });
        window.run_until_parked();

        let segment = chip_segment(window, &document).expect("segment");
        assert_eq!(segment.text, "vps-agents");
        assert_eq!(segment.tone, bolt::primitives::BadgeTone::Neutral);
    }

    #[gpui::test]
    fn a_machine_waiting_on_the_keyring_turns_the_segment_amber(cx: &mut TestAppContext) {
        let driver = FakeDriver::new(DbKind::SQLite);
        let (document, _toasts, window) =
            open_connected_configured(cx, &driver, "SELECT 1", |profile, app| {
                on_machine(profile);
                app.pin_machine_link_state(
                    "m1",
                    dbflux_app::machine_links::LinkState::PinMismatch(
                        dbflux_app::machine_links::PinProblem::KeyringUnavailable,
                    ),
                );
            });

        let segment = chip_segment(window, &document).expect("segment");
        assert_eq!(segment.text, "vps-agents · locked");
        assert_eq!(segment.tone, bolt::primitives::BadgeTone::Warning);
    }
}
