use super::*;
use crate::result_view::ResultViewMode;
use dbflux_components::composites::control_shell;
use dbflux_components::controls::{BadgeLabel, Button};
use dbflux_components::icons::DriverIconTone;
use dbflux_components::primitives::Chamfer;
use dbflux_components::primitives::{
    FocusShape, Icon, Text, environment_definition_tag_text, environment_tone_badge, focus_ring,
};
use dbflux_components::tokens::{ChamferCut, ChromeColors, EditorMetrics, Fields};
use dbflux_components::typography::AppFonts;
use dbflux_core::{ConnectionEnvironment, EnvironmentDefinition, EnvironmentRef};
use dbflux_ui_base::AsyncUpdateResultExt;
use dbflux_ui_base::keymap::{RunCommand, shortcut_label};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};

/// `path` with a leading `home` directory written as `~`, the way the board
/// shows a script location (`~/.local/share/dbflux/scripts/Query 7.sql`).
fn home_relative_path(path: &std::path::Path, home: Option<&std::path::Path>) -> String {
    let Some(relative) = home.and_then(|home| path.strip_prefix(home).ok()) else {
        return path.display().to_string();
    };

    if relative.as_os_str().is_empty() {
        return "~".to_string();
    }

    format!("~{}{}", std::path::MAIN_SEPARATOR, relative.display())
}

fn context_dropdown_min_width(index: usize) -> Pixels {
    match index {
        0 => px(140.0),
        1 => px(120.0),
        _ => px(100.0),
    }
}

/// The inside of a context selector (AppByzEditor): a leading icon, then the
/// dropdown with its value and chevron. The caller wraps it in the select
/// field shape.
fn context_selector(icon: Icon, dropdown: Entity<Dropdown>) -> gpui::Div {
    div()
        .flex()
        .items_center()
        .gap(Fields::GAP)
        .w_full()
        .child(icon)
        .child(div().flex_1().min_w_0().child(dropdown))
}

/// The chevron between two context selectors.
fn context_separator(theme: &gpui_component::theme::Theme) -> impl IntoElement {
    Icon::new(AppIcon::ChevronRight)
        .size(EditorMetrics::SEPARATOR_ICON)
        .color(theme.input)
}

/// Asks the workspace for the pane-actions menu, as `m` in the bar does: the
/// command travels from the focused element up to the root that runs keymap
/// commands.
fn open_pane_actions(window: &mut Window, cx: &mut App) {
    window.dispatch_action(
        Box::new(RunCommand::new(Command::OpenPaneActions.action_id())),
        cx,
    );
}

fn context_slot_is_keyboard_focused(
    focus_mode: SqlQueryFocus,
    active_slot: ContextBarSlot,
    slot: ContextBarSlot,
) -> bool {
    focus_mode == SqlQueryFocus::ContextBar && active_slot == slot
}

fn parse_source_datetime_input(value: &str) -> Option<i64> {
    let trimmed = value.trim();

    if trimmed.is_empty() {
        return None;
    }

    dbflux_core::chrono::DateTime::parse_from_rfc3339(trimmed)
        .ok()
        .map(|dt| dt.timestamp_millis())
}

/// Resolve which query-mode value the Syntax dropdown should show when the
/// context bar re-syncs, preserving a user's in-progress choice.
///
/// Precedence: a mode committed in the execution context, then the mode
/// currently shown in the dropdown, then the spec default. The preferred value
/// is only kept when the current spec still offers it (`available`); otherwise
/// it falls back to the spec default. This is what prevents an `AppStateChanged`
/// event from resetting a freshly-picked Flux selection back to the spec default
/// (InfluxQL on InfluxDB v2).
fn resolve_query_mode_selection(
    committed: Option<&str>,
    current_dropdown: Option<&str>,
    available: &[String],
    spec_default: Option<&str>,
) -> Option<String> {
    let preferred = committed.or(current_dropdown);

    preferred
        .filter(|mode| available.iter().any(|candidate| candidate == mode))
        .map(|mode| mode.to_string())
        .or_else(|| spec_default.map(|mode| mode.to_string()))
}

/// Resolve the language an editor presents and classifies with.
///
/// Precedence: a driver-declared query mode is the user's own explicit choice
/// inside one connection (InfluxDB's InfluxQL/Flux toggle), so it outranks
/// everything. A pinned document then keeps its own language. Otherwise the
/// bound connection decides, because that connection already decides which
/// driver executes the text — `document` is only the fallback for a tab with
/// nothing bound yet.
fn resolve_effective_language(
    binding: LanguageBinding,
    document: &QueryLanguage,
    connection: Option<&QueryLanguage>,
    source_mode: Option<&QueryLanguage>,
) -> QueryLanguage {
    if let Some(mode) = source_mode {
        return mode.clone();
    }

    match binding {
        LanguageBinding::Pinned => document.clone(),
        LanguageBinding::FollowsConnection => {
            connection.cloned().unwrap_or_else(|| document.clone())
        }
    }
}

/// The tag the connection selector draws for an environment: its short label
/// or custom name, in the environment's tone.
fn environment_badge(definition: &EnvironmentDefinition) -> BadgeLabel {
    BadgeLabel {
        label: environment_definition_tag_text(definition).into(),
        tone: environment_tone_badge(definition.tone),
    }
}

impl CodeDocument {
    // === Context dropdown creation ===

    pub(super) fn create_connection_dropdown(
        app_state: &Entity<AppStateEntity>,
        exec_ctx: &ExecutionContext,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> (Entity<Dropdown>, Subscription) {
        let items = Self::connection_items(app_state, cx);

        let selected_index = exec_ctx.connection_id.and_then(|id| {
            let id = id.to_string();
            items.iter().position(|item| item.value.as_ref() == id)
        });

        let dropdown = cx.new(|_cx| {
            Dropdown::new("ctx-connection")
                .items(items)
                .selected_index(selected_index)
                .placeholder(dbflux_i18n::t!(
                    "document.code.context_bar.placeholder.connection"
                ))
                .toolbar_style(true)
                .mono_label(true)
        });

        let sub = cx.subscribe_in(
            &dropdown,
            window,
            |this, _, event: &DropdownSelectionChanged, window, cx| {
                this.on_connection_changed(&event.item, window, cx);
            },
        );

        (dropdown, sub)
    }

    fn connection_items(app_state: &Entity<AppStateEntity>, cx: &App) -> Vec<DropdownItem> {
        let state = app_state.read(cx);

        let mut items: Vec<_> = state
            .connections()
            .values()
            .map(|connected| {
                let item = DropdownItem::with_value(
                    &connected.profile.name,
                    connected.profile.id.to_string(),
                );

                // Each row carries its driver's logo, so the list says which
                // engine a profile talks to before the name is read.
                let Some(driver) = state.drivers().get(&connected.profile.driver_id()) else {
                    return item;
                };

                let metadata = driver.metadata();
                item.icon(AppIcon::for_driver(metadata.icon, metadata.category))
                    .icon_tone(
                        DriverIconTone::for_driver(metadata.icon, metadata.category).badge_tone(),
                    )
            })
            .collect();

        items.sort_by(|left, right| left.label.as_ref().cmp(right.label.as_ref()));
        items
    }

    fn default_database_for_connection(
        app_state: &Entity<AppStateEntity>,
        connection_id: Uuid,
        cx: &App,
    ) -> Option<String> {
        let connected = app_state.read(cx).connections().get(&connection_id)?;

        connected.active_database.clone().or_else(|| {
            connected
                .schema
                .as_ref()
                .and_then(|schema| schema.current_database().map(String::from))
        })
    }

    /// Re-bind the editor to the effective query language: completion provider
    /// and syntax highlighter. Called whenever the language can change (Syntax
    /// dropdown, connection change), so switching to e.g. Flux drops the SQL
    /// grammar (and, via run_diagnostics, the SQL squiggles) instead of keeping
    /// the document's initial language.
    fn sync_editor_language(&mut self, cx: &mut Context<Self>) {
        let connection_id = self
            .connection_id
            .filter(|id| self.app_state.read(cx).connections().contains_key(id));

        let query_language = self.effective_query_language(cx);
        let editor_profile =
            Self::resolve_editor_profile(&self.app_state, connection_id, &query_language, cx);
        let editor_mode = editor_profile.editor_mode;

        self.editor.cached_supports_connection_context = editor_profile.supports_connection_context;
        self.editor.cached_comment_prefix = editor_profile.comment_prefix;
        self.editor.cached_effective_language = query_language.clone();

        // `AppStateChanged` reaches here often. A new provider means a new
        // tree-sitter parser, empty prefetch sets and a cold catalog cache, so
        // keep the current one while its inputs match; its catalog cache
        // notices schema changes by itself. The session generation, assigned
        // afresh on every connect, tells a reconnect apart from the same
        // session.
        let session_generation =
            connection_id.and_then(|id| self.app_state.read(cx).profile_session_generation(id));
        let provider_key = CompletionProviderKey {
            query_language: query_language.clone(),
            connection_id,
            session_generation,
            database: self.source.exec_ctx.database.clone(),
            schema: self.source.exec_ctx.schema.clone(),
        };
        let query_completion = match &self.editor.completion_provider {
            Some((key, provider)) if *key == provider_key => provider.clone(),
            _ => {
                let provider = Rc::new(
                    QueryCompletionProvider::new(
                        query_language,
                        self.app_state.clone(),
                        connection_id,
                        self.source.exec_ctx.database.clone(),
                        self.source.exec_ctx.schema.clone(),
                        self.editor.completion_query_generation.clone(),
                    )
                    .with_snippets(self.editor.snippet_offers.clone()),
                );
                self.editor.completion_provider = Some((provider_key, provider.clone()));
                provider
            }
        };
        let completion_provider: Rc<dyn CompletionProvider> = query_completion;
        let code_action_provider: Rc<dyn CodeActionProvider> = Rc::new(SqlCodeActionProvider::new(
            self.app_state.clone(),
            connection_id,
            self.source.exec_ctx.database.clone(),
        ));

        let editor_mode_changed = editor_mode != self.editor.current_editor_mode;
        self.editor.current_editor_mode = editor_mode.clone();

        self.editor.input_state.update(cx, |state, cx| {
            state.lsp_mut().completion_provider = Some(completion_provider);
            state.lsp_mut().code_action_providers = vec![code_action_provider];

            // `set_highlighter` resets the cached SyntaxHighlighter to `None`
            // and gpui-component only rebuilds it on the next text edit, so
            // re-applying the same mode on every `AppStateChanged` would strip
            // syntax colors from the buffer until the user types again.
            if editor_mode_changed {
                state.set_highlighter(editor_mode, cx);
            }
        });

        self.refresh_statements_if_context_changed(cx);
    }

    pub(super) fn current_source_context_spec(
        &self,
        cx: &App,
    ) -> Option<dbflux_core::SourceContextSpec> {
        let connection_id = self.source.exec_ctx.connection_id.or(self.connection_id)?;

        self.app_state
            .read(cx)
            .connections()
            .get(&connection_id)
            .and_then(|connected| connected.connection.source_context_spec())
    }

    pub(super) fn current_source_query_mode_value(&self, cx: &App) -> Option<String> {
        let spec = self.current_source_context_spec(cx)?;

        self.source
            .source_query_mode_dropdown
            .read(cx)
            .selected_value()
            .map(|value| value.to_string())
            .or(spec.default_query_mode)
            .or_else(|| spec.query_modes.first().map(|mode| mode.value.clone()))
    }

    pub(super) fn effective_query_language(&self, cx: &App) -> QueryLanguage {
        let source_mode = self.current_source_context_spec(cx).and_then(|spec| {
            let selected_mode = self.current_source_query_mode_value(cx);

            spec.query_modes
                .into_iter()
                .find(|mode| Some(mode.value.as_str()) == selected_mode.as_deref())
                .map(|mode| mode.query_language)
        });

        let connection_language = self
            .source
            .exec_ctx
            .connection_id
            .or(self.connection_id)
            .and_then(|id| self.app_state.read(cx).connections().get(&id))
            .map(|connected| connected.connection.metadata().query_language.clone());

        resolve_effective_language(
            self.editor.language_binding,
            &self.editor.query_language,
            connection_language.as_ref(),
            source_mode.as_ref(),
        )
    }

    pub(super) fn should_show_source_controls(&self, cx: &App) -> bool {
        self.current_source_context_spec(cx).is_some()
    }

    fn source_target_items(&self, cx: &App) -> Vec<DropdownItem> {
        let Some(connection_id) = self.source.exec_ctx.connection_id.or(self.connection_id) else {
            return Vec::new();
        };

        let Some(connected) = self.app_state.read(cx).connections().get(&connection_id) else {
            return Vec::new();
        };

        let schema = self
            .source
            .exec_ctx
            .database
            .as_deref()
            .and_then(|database| connected.schema_for_target_database(database))
            .or(connected.schema.as_ref());

        let Some(schema) = schema else {
            return Vec::new();
        };

        // For time-series databases (e.g. InfluxDB) the source-context
        // dropdown represents the top-level container (bucket for v2,
        // database for v1) rather than individual measurements.  Measurements
        // live inside a bucket and are filter predicates in the query, not
        // things a user switches between in the context bar.
        //
        // `SchemaSnapshot::databases()` returns the accessible buckets/
        // databases enumerated by the driver — no driver-id branching needed.
        let mut items: Vec<DropdownItem> = if schema.is_time_series() {
            schema
                .databases()
                .iter()
                .map(|db| DropdownItem::with_value(&db.name, &db.name))
                .collect()
        } else {
            schema
                .collections()
                .iter()
                .map(|c| DropdownItem::with_value(&c.name, &c.name))
                .collect()
        };

        items.sort_by(|left, right| left.label.as_ref().cmp(right.label.as_ref()));
        items
    }

    pub(super) fn current_source_targets(&self, cx: &App) -> Vec<String> {
        self.source
            .source_targets
            .read(cx)
            .selected_values()
            .iter()
            .map(|value| value.to_string())
            .collect()
    }

    pub(super) fn current_source_context(
        &self,
        cx: &App,
    ) -> Result<ExecutionSourceContext, &'static str> {
        let query_mode = self.current_source_query_mode_value(cx);
        let targets = self.current_source_targets(cx);
        let start_input = self.source.source_start_input.read(cx).value().to_string();
        let end_input = self.source.source_end_input.read(cx).value().to_string();

        if start_input.trim().is_empty()
            && end_input.trim().is_empty()
            && let Some(source @ ExecutionSourceContext::CollectionWindow { .. }) =
                self.source.exec_ctx.source.clone()
        {
            return Ok(source);
        }

        let start_ms = parse_source_datetime_input(&start_input);
        let end_ms = parse_source_datetime_input(&end_input);

        build_source_window_context(query_mode, &targets, start_ms, end_ms)
    }

    fn sync_source_exec_context(&mut self, cx: &mut Context<Self>) {
        if !self.should_show_source_controls(cx) {
            self.source.exec_ctx.source = None;
            return;
        }

        let start_blank = self
            .source
            .source_start_input
            .read(cx)
            .value()
            .trim()
            .is_empty();
        let end_blank = self
            .source
            .source_end_input
            .read(cx)
            .value()
            .trim()
            .is_empty();

        if start_blank && end_blank {
            // Time bounds not entered yet: keep any existing window, but sync its
            // query_mode with the dropdown so switching syntax (e.g. to Flux) is
            // not lost while waiting for a time range. Without this, the stored
            // mode stays stale and the query is routed with the old language.
            let mode = self.current_source_query_mode_value(cx);
            if let Some(ExecutionSourceContext::CollectionWindow { query_mode, .. }) =
                self.source.exec_ctx.source.as_mut()
            {
                *query_mode = mode;
            }
            return;
        }

        self.source.exec_ctx.source = self.current_source_context(cx).ok();
    }

    fn sync_source_controls(&mut self, cx: &mut Context<Self>) {
        let should_show = self.should_show_source_controls(cx);
        let items = if should_show {
            self.source_target_items(cx)
        } else {
            Vec::new()
        };

        let source_spec = self.current_source_context_spec(cx);

        // Tear down the time-range panel when the spec no longer declares
        // labelled start/end inputs.  Creation is deferred to render because
        // the DatePickerState constructor requires a Window reference.
        // B.3.1: the canonical site for SourceContextSpec start_label / end_label consumption.
        let wants_panel = source_spec
            .as_ref()
            .is_some_and(|spec| !spec.start_label.is_empty() && !spec.end_label.is_empty());

        // Only tear down when the spec is resolved AND explicitly does not want
        // a panel. A transient `source_spec = None` (e.g. mid-schema-reload on
        // an AppStateChanged) would otherwise destroy the panel and force a
        // re-seed of the default preset on the next render — clobbering any
        // custom window the user just applied via the chart toolbar.
        if !wants_panel && source_spec.is_some() {
            self.source.source_time_range_panel = None;
            self.source._source_time_range_sub = None;
        }

        let query_mode_items = source_spec
            .as_ref()
            .map(|spec| {
                spec.query_modes
                    .iter()
                    .map(|mode| DropdownItem::with_value(&mode.label, &mode.value))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        // Preserve the syntax the user already picked. An AppStateChanged event
        // (schema reload, another connection changing state, etc.) must not
        // silently reset the dropdown to the spec default — which is what
        // happened to Flux on InfluxDB v2, whose default mode is InfluxQL.
        let current_dropdown_mode = self
            .source
            .source_query_mode_dropdown
            .read(cx)
            .selected_value()
            .map(|value| value.to_string());

        let committed_mode = match self.source.exec_ctx.source.as_ref() {
            Some(ExecutionSourceContext::CollectionWindow { query_mode, .. }) => query_mode.clone(),
            None => None,
            // MetricQuery sources do not participate in the log-group source controls.
            _ => None,
        };

        let available_modes: Vec<String> = query_mode_items
            .iter()
            .map(|item| item.value.to_string())
            .collect();

        let spec_default = source_spec
            .as_ref()
            .and_then(|spec| spec.default_query_mode.clone());

        let selected_query_mode = resolve_query_mode_selection(
            committed_mode.as_deref(),
            current_dropdown_mode.as_deref(),
            &available_modes,
            spec_default.as_deref(),
        );

        let selected_query_mode_index = selected_query_mode.as_ref().and_then(|selected| {
            query_mode_items
                .iter()
                .position(|item| item.value.as_ref() == selected)
        });

        self.source
            .source_query_mode_dropdown
            .update(cx, |dropdown, cx| {
                dropdown.set_items(query_mode_items, cx);
                dropdown.set_selected_index(selected_query_mode_index, cx);
            });

        // Derive the initial selection: prefer an explicit exec_ctx source, then fall
        // back to the spec's default target so the driver's connected bucket/database
        // is pre-selected instead of showing a blank "Sources" placeholder.
        let selected_values = match self.source.exec_ctx.source.as_ref() {
            Some(ExecutionSourceContext::CollectionWindow { targets, .. }) => targets.clone(),
            None => source_spec
                .as_ref()
                .and_then(|spec| spec.default_target.clone())
                .into_iter()
                .collect(),
            // MetricQuery sources do not populate the log-group targets selector.
            _ => Vec::new(),
        };

        let targets_placeholder = source_spec
            .as_ref()
            .map(|spec| spec.targets_placeholder.clone())
            .unwrap_or_else(|| dbflux_i18n::t!("document.code.context_bar.fallback.sources"));

        self.source.source_targets.update(cx, |multi_select, cx| {
            multi_select.set_placeholder(targets_placeholder, cx);
            multi_select.set_items(items, cx);
            multi_select.set_selected_values(&selected_values, cx);
        });

        self.sync_source_exec_context(cx);
    }

    pub(super) fn on_source_query_mode_changed(
        &mut self,
        _item: &DropdownItem,
        cx: &mut Context<Self>,
    ) {
        self.sync_source_exec_context(cx);
        self.sync_editor_language(cx);
        self.schedule_diagnostic_refresh(cx);
        cx.emit(DocumentEvent::MetaChanged);
        cx.notify();
    }

    pub(super) fn on_source_targets_changed(
        &mut self,
        _selected_targets: Vec<String>,
        cx: &mut Context<Self>,
    ) {
        self.sync_source_exec_context(cx);
        cx.emit(DocumentEvent::MetaChanged);
        cx.notify();
    }

    pub(super) fn on_source_time_range_changed(&mut self, cx: &mut Context<Self>) {
        // Ignore the `Change` events produced by programmatically seeding the
        // inputs; only genuine user edits should re-derive the exec context.
        if self.source.source_seed_suppress > 0 {
            self.source.source_seed_suppress -= 1;
            return;
        }

        self.sync_source_exec_context(cx);
        cx.emit(DocumentEvent::MetaChanged);
        cx.notify();
    }

    /// Called when the embedded `TimeRangePanel` emits `TimeRangeChanged`.
    ///
    /// Updates `exec_ctx.source` with the epoch-ms bounds produced by the
    /// panel, preserving the existing targets and query-mode selections.
    /// Only a preset selection produces a valid (start, end) pair; Custom
    /// mode defers to the user pressing Apply inside the panel.
    pub(super) fn on_source_time_range_panel_changed(
        &mut self,
        start_ms: Option<i64>,
        end_ms: Option<i64>,
        cx: &mut Context<Self>,
    ) {
        let query_mode = self.current_source_query_mode_value(cx);
        let targets = self.current_source_targets(cx);

        if let (Some(start_ms), Some(end_ms)) = (start_ms, end_ms) {
            self.source.exec_ctx.source = Some(ExecutionSourceContext::CollectionWindow {
                targets,
                start_ms,
                end_ms,
                query_mode,
            });

            // Stale text in `source_start_input` / `source_end_input` would
            // otherwise clobber this window inside `run_query_text` via
            // `current_source_context`. Stash the panel bounds so the next
            // `run_query` rebuilds `exec_ctx.source` from them instead.
            self.pending.window_override = Some((start_ms, end_ms));

            if !self.result_tabs.result_tabs.is_empty() {
                self.pending.chart_reexecute = true;
            }
        }

        cx.emit(DocumentEvent::MetaChanged);
        cx.notify();
    }

    pub(super) fn sync_context_dropdowns(&mut self, cx: &mut Context<Self>) {
        let mut did_change = false;

        if self.connection_id.is_none()
            && self.source.exec_ctx.connection_id.is_none()
            && let Some(active_connection_id) = self.app_state.read(cx).active_connection_id()
            && self
                .app_state
                .read(cx)
                .connections()
                .contains_key(&active_connection_id)
        {
            self.connection_id = Some(active_connection_id);
            self.source.exec_ctx.connection_id = Some(active_connection_id);
            did_change = true;
        }

        let connection_items = Self::connection_items(&self.app_state, cx);
        let selected_connection_index = self.connection_id.and_then(|id| {
            let id = id.to_string();
            connection_items
                .iter()
                .position(|item| item.value.as_ref() == id)
        });

        let has_selected_connection = self
            .connection_id
            .is_some_and(|id| self.app_state.read(cx).connections().contains_key(&id));

        let environment = self.connection_environment(cx);

        self.source.connection_dropdown.update(cx, |dd, cx| {
            dd.set_items(connection_items, cx);
            dd.set_selected_index(selected_connection_index, cx);
            dd.set_label_badge(environment.as_ref().map(environment_badge), cx);
        });

        if has_selected_connection {
            if let Some(connection_id) = self.connection_id {
                self.runner.set_profile_id(connection_id);

                let database_items =
                    Self::database_items_for_connection(&self.app_state, Some(connection_id), cx);

                if self.source.exec_ctx.database.is_none() {
                    self.source.exec_ctx.database =
                        Self::default_database_for_connection(&self.app_state, connection_id, cx);
                    did_change = true;
                }

                if self
                    .source
                    .exec_ctx
                    .database
                    .as_ref()
                    .is_some_and(|database| {
                        !database_items
                            .iter()
                            .any(|item| item.value.as_ref() == database)
                    })
                {
                    self.source.exec_ctx.database =
                        Self::default_database_for_connection(&self.app_state, connection_id, cx);
                    did_change = true;
                }

                let selected_database_index =
                    self.source.exec_ctx.database.as_ref().and_then(|database| {
                        database_items
                            .iter()
                            .position(|item| item.value.as_ref() == database)
                    });

                self.source.database_dropdown.update(cx, |dd, cx| {
                    dd.set_items(database_items, cx);
                    dd.set_selected_index(selected_database_index, cx);
                });

                let schema_items =
                    Self::schema_items_for_connection(&self.app_state, &self.source.exec_ctx, cx);
                let selected_schema_index =
                    self.source.exec_ctx.schema.as_ref().and_then(|schema| {
                        schema_items
                            .iter()
                            .position(|item| item.value.as_ref() == schema)
                    });

                let next_schema = if selected_schema_index.is_some() {
                    self.source.exec_ctx.schema.clone()
                } else if schema_items
                    .iter()
                    .any(|item| item.value.as_ref() == "public")
                {
                    Some("public".to_string())
                } else {
                    None
                };

                if self.source.exec_ctx.schema != next_schema {
                    self.source.exec_ctx.schema = next_schema.clone();
                    did_change = true;
                }

                let selected_schema_index = next_schema.as_ref().and_then(|schema| {
                    schema_items
                        .iter()
                        .position(|item| item.value.as_ref() == schema)
                });

                self.source.schema_dropdown.update(cx, |dd, cx| {
                    dd.set_items(schema_items, cx);
                    dd.set_selected_index(selected_schema_index, cx);
                });
            }
        } else {
            self.runner.clear_profile_id();

            self.source.database_dropdown.update(cx, |dd, cx| {
                dd.set_items(Vec::new(), cx);
                dd.set_selected_index(None, cx);
            });

            self.source.schema_dropdown.update(cx, |dd, cx| {
                dd.set_items(Vec::new(), cx);
                dd.set_selected_index(None, cx);
            });
        }

        self.sync_source_controls(cx);
        self.sync_editor_language(cx);

        if did_change {
            self.invalidate_execution_session_if_context_changed(cx);
            cx.emit(DocumentEvent::MetaChanged);
        }

        cx.notify();
    }

    pub(super) fn create_database_dropdown(
        app_state: &Entity<AppStateEntity>,
        exec_ctx: &ExecutionContext,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> (Entity<Dropdown>, Subscription) {
        let items = Self::database_items_for_connection(app_state, exec_ctx.connection_id, cx);

        let selected_index = exec_ctx
            .database
            .as_ref()
            .and_then(|db| items.iter().position(|item| item.value.as_ref() == db));

        let dropdown = cx.new(|_cx| {
            Dropdown::new("ctx-database")
                .items(items)
                .selected_index(selected_index)
                .placeholder(dbflux_i18n::t!(
                    "document.code.context_bar.placeholder.database"
                ))
                .toolbar_style(true)
                .mono_label(true)
        });

        let sub = cx.subscribe_in(
            &dropdown,
            window,
            |this, _, event: &DropdownSelectionChanged, _window, cx| {
                this.on_database_changed(&event.item, cx);
            },
        );

        (dropdown, sub)
    }

    pub(super) fn create_schema_dropdown(
        app_state: &Entity<AppStateEntity>,
        exec_ctx: &ExecutionContext,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> (Entity<Dropdown>, Subscription) {
        let items = Self::schema_items_for_connection(app_state, exec_ctx, cx);

        let selected_index = exec_ctx
            .schema
            .as_ref()
            .and_then(|s| items.iter().position(|item| item.value.as_ref() == s));

        let dropdown = cx.new(|_cx| {
            Dropdown::new("ctx-schema")
                .items(items)
                .selected_index(selected_index)
                .placeholder(dbflux_i18n::t!(
                    "document.code.context_bar.placeholder.schema"
                ))
                .toolbar_style(true)
                .mono_label(true)
        });

        let sub = cx.subscribe_in(
            &dropdown,
            window,
            |this, _, event: &DropdownSelectionChanged, _window, cx| {
                this.on_schema_changed(&event.item, cx);
            },
        );

        (dropdown, sub)
    }

    // === Event handlers for context changes ===

    pub(super) fn on_connection_changed(
        &mut self,
        item: &DropdownItem,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Ok(new_conn_id) = Uuid::parse_str(item.value.as_ref()) else {
            log::warn!("Invalid connection id in dropdown: {}", item.value.as_ref());
            return;
        };

        // A confirmation was asked for the connection that was selected, and
        // its typed name is that connection's: it never carries over.
        if self.pending.dangerous_query.take().is_some() {
            self.dangerous_query_focus.restore(cx);
        }
        self.execution.typed_confirmation = None;

        self.invalidate_execution_session(cx);
        self.source.exec_ctx.connection_id = Some(new_conn_id);
        self.connection_id = Some(new_conn_id);
        self.source.exec_ctx.database =
            Self::default_database_for_connection(&self.app_state, new_conn_id, cx);
        self.source.exec_ctx.schema = None;
        self.source.exec_ctx.container = None;

        self.sync_context_dropdowns(cx);

        // Re-validate context bar index since dropdown visibility may have changed
        if self.focus_mode == SqlQueryFocus::ContextBar {
            self.revalidate_context_bar_index(window, cx);
        }
    }

    pub(super) fn on_database_changed(&mut self, item: &DropdownItem, cx: &mut Context<Self>) {
        let db_name = item.value.to_string();
        if self.source.exec_ctx.database.as_deref() == Some(db_name.as_str()) {
            return;
        }

        // Save previous state so we can revert on connection failure.
        let prev_database = self.source.exec_ctx.database.clone();
        let prev_schema = self.source.exec_ctx.schema.clone();

        self.invalidate_execution_session(cx);
        self.source.exec_ctx.database = Some(db_name.clone());
        self.source.exec_ctx.schema = None;

        if let Some(conn_id) = self.source.exec_ctx.connection_id {
            let needs_connection = self
                .app_state
                .read(cx)
                .connections()
                .get(&conn_id)
                .is_some_and(|c| {
                    let strategy = c.connection.schema_loading_strategy();
                    strategy == SchemaLoadingStrategy::ConnectionPerDatabase
                        && c.database_connection(&db_name).is_none()
                        && c.schema
                            .as_ref()
                            .and_then(|s| s.current_database())
                            .is_none_or(|current| current != db_name)
                });

            if needs_connection {
                self.connect_to_database(conn_id, db_name.clone(), prev_database, prev_schema, cx);
            }
        }

        self.refresh_schema_dropdown_with_default(cx);

        // Reattach the completion provider, which captures the selected
        // database at construction.
        self.sync_editor_language(cx);

        cx.emit(DocumentEvent::MetaChanged);
        cx.notify();
    }

    fn on_schema_changed(&mut self, item: &DropdownItem, cx: &mut Context<Self>) {
        self.source.exec_ctx.schema = Some(item.value.to_string());
        // Reattach the completion provider, which captures the selected
        // schema at construction.
        self.sync_editor_language(cx);
        cx.emit(DocumentEvent::MetaChanged);
        cx.notify();
    }

    /// Refresh the schema dropdown and pre-select the default schema ("public" for PG).
    fn refresh_schema_dropdown_with_default(&mut self, cx: &mut Context<Self>) {
        let schema_items =
            Self::schema_items_for_connection(&self.app_state, &self.source.exec_ctx, cx);

        let selected_index = self.source.exec_ctx.schema.as_ref().and_then(|schema| {
            schema_items
                .iter()
                .position(|item| item.value.as_ref() == schema)
        });

        let next_schema = if selected_index.is_some() {
            self.source.exec_ctx.schema.clone()
        } else if schema_items
            .iter()
            .any(|item| item.value.as_ref() == "public")
        {
            Some("public".to_string())
        } else {
            None
        };

        self.source.exec_ctx.schema = next_schema.clone();

        let selected_index = next_schema.as_ref().and_then(|schema| {
            schema_items
                .iter()
                .position(|item| item.value.as_ref() == schema)
        });

        self.source.schema_dropdown.update(cx, |dd, cx| {
            dd.set_items(schema_items, cx);
            dd.set_selected_index(selected_index, cx);
        });
    }

    /// Connect to a specific database. Reverts `exec_ctx` on failure.
    fn connect_to_database(
        &mut self,
        profile_id: Uuid,
        database: String,
        prev_database: Option<String>,
        prev_schema: Option<String>,
        cx: &mut Context<Self>,
    ) {
        let params = match self
            .app_state
            .read(cx)
            .prepare_database_connection(profile_id, &database)
        {
            Ok(p) => p,
            Err(e) => {
                report_error(
                    UserFacingError::new(
                        ErrorKind::Network,
                        dbflux_i18n::t!(
                            "document.code.context_bar.connect_error",
                            database = database
                        ),
                    )
                    .with_cause(e),
                    cx,
                );
                self.revert_database_selection(prev_database, prev_schema, cx);
                return;
            }
        };

        let app_state = self.app_state.clone();
        let target_db = database.clone();

        let task = cx
            .background_executor()
            .spawn(async move { params.execute() });

        cx.spawn(async move |this, cx| {
            let result = task.await;

            match result {
                Ok(switch_result) => {
                    cx.update(|cx| {
                        app_state.update(cx, |state, cx| {
                            state.add_database_connection(
                                profile_id,
                                target_db.clone(),
                                switch_result.connection,
                                switch_result.schema,
                            );
                            cx.emit(AppStateChanged);
                        });

                        this.update(cx, |doc, cx| {
                            doc.refresh_schema_dropdown_with_default(cx);
                            cx.notify();
                        })
                        .ok();
                    });
                }
                Err(e) => {
                    log::error!("Failed to connect to database {}: {}", target_db, e);
                    cx.update(|cx| {
                        this.update(cx, |doc, cx| {
                            doc.revert_database_selection(prev_database, prev_schema, cx);

                            doc.pending.error = Some(dbflux_i18n::t!(
                                "document.code.context_bar.connect_failed",
                                database = target_db,
                                error = e
                            ));
                            cx.notify();
                        })
                        .ok();
                    });
                }
            }
        })
        .detach();
    }

    /// Revert the database dropdown and exec_ctx to the previous state.
    fn revert_database_selection(
        &mut self,
        prev_database: Option<String>,
        prev_schema: Option<String>,
        cx: &mut Context<Self>,
    ) {
        self.source.exec_ctx.database = prev_database.clone();
        self.source.exec_ctx.schema = prev_schema;

        let db_items = Self::database_items_for_connection(
            &self.app_state,
            self.source.exec_ctx.connection_id,
            cx,
        );

        let db_selected = prev_database
            .as_ref()
            .and_then(|db| db_items.iter().position(|item| item.value.as_ref() == db));

        self.source.database_dropdown.update(cx, |dd, cx| {
            dd.set_items(db_items, cx);
            dd.set_selected_index(db_selected, cx);
        });

        self.refresh_schema_dropdown_with_default(cx);
        self.sync_editor_language(cx);
    }

    // === Data fetching helpers ===

    fn database_items_for_connection(
        app_state: &Entity<AppStateEntity>,
        connection_id: Option<Uuid>,
        cx: &App,
    ) -> Vec<DropdownItem> {
        let Some(conn_id) = connection_id else {
            return Vec::new();
        };

        let Some(connected) = app_state.read(cx).connections().get(&conn_id) else {
            return Vec::new();
        };

        let Some(schema) = &connected.schema else {
            return Vec::new();
        };

        schema
            .databases()
            .iter()
            .map(|db| DropdownItem::with_value(&db.name, &db.name))
            .collect()
    }

    pub(super) fn schema_items_for_connection(
        app_state: &Entity<AppStateEntity>,
        exec_ctx: &ExecutionContext,
        cx: &App,
    ) -> Vec<DropdownItem> {
        let Some(conn_id) = exec_ctx.connection_id else {
            return Vec::new();
        };

        let Some(connected) = app_state.read(cx).connections().get(&conn_id) else {
            return Vec::new();
        };

        if !connected
            .connection
            .metadata()
            .capabilities
            .contains(DriverCapabilities::SCHEMAS)
        {
            return Vec::new();
        }

        let schema = exec_ctx
            .database
            .as_deref()
            .and_then(|db| connected.schema_for_target_database(db))
            .or(connected.schema.as_ref());

        let Some(schema) = schema else {
            return Vec::new();
        };

        schema
            .schemas()
            .iter()
            .map(|s| DropdownItem::with_value(&s.name, &s.name))
            .collect()
    }

    // === Visibility helpers for render ===

    pub(super) fn should_show_database_dropdown(&self, cx: &App) -> bool {
        if self.should_show_source_controls(cx) {
            return false;
        }

        let Some(conn_id) = self.source.exec_ctx.connection_id else {
            return false;
        };

        self.app_state
            .read(cx)
            .connections()
            .get(&conn_id)
            .map(|c| {
                c.connection
                    .metadata()
                    .capabilities
                    .contains(DriverCapabilities::MULTIPLE_DATABASES)
            })
            .unwrap_or(false)
    }

    pub(super) fn should_show_schema_dropdown(&self, cx: &App) -> bool {
        if self.should_show_source_controls(cx) {
            return false;
        }

        let Some(conn_id) = self.source.exec_ctx.connection_id else {
            return false;
        };

        self.app_state
            .read(cx)
            .connections()
            .get(&conn_id)
            .map(|c| {
                c.connection
                    .metadata()
                    .capabilities
                    .contains(DriverCapabilities::SCHEMAS)
            })
            .unwrap_or(false)
    }

    // === Context bar keyboard navigation ===

    /// Returns the visible context-bar slots for the current document.
    fn visible_context_bar_slots(&self, cx: &App) -> Vec<ContextBarSlot> {
        if !self.supports_connection_context() {
            return vec![ContextBarSlot::PaneActions];
        }

        let mut slots = vec![ContextBarSlot::Connection];

        if self.should_show_source_controls(cx) {
            if self
                .current_source_context_spec(cx)
                .is_some_and(|spec| !spec.query_modes.is_empty())
            {
                slots.push(ContextBarSlot::SourceQueryMode);
            }
            slots.push(ContextBarSlot::SourceTargets);
            slots.push(ContextBarSlot::SourceStart);
            slots.push(ContextBarSlot::SourceEnd);
            return slots;
        }

        if self.should_show_database_dropdown(cx) {
            slots.push(ContextBarSlot::Database);
        }
        if self.should_show_schema_dropdown(cx) {
            slots.push(ContextBarSlot::Schema);
        }

        slots
    }

    fn dropdown_for_slot(&self, slot: ContextBarSlot) -> Option<&Entity<Dropdown>> {
        match slot {
            ContextBarSlot::Connection => Some(&self.source.connection_dropdown),
            ContextBarSlot::Database => Some(&self.source.database_dropdown),
            ContextBarSlot::Schema => Some(&self.source.schema_dropdown),
            ContextBarSlot::SourceQueryMode => Some(&self.source.source_query_mode_dropdown),
            ContextBarSlot::SourceTargets
            | ContextBarSlot::SourceStart
            | ContextBarSlot::SourceEnd
            | ContextBarSlot::PaneActions => None,
        }
    }

    // The single indexing site reads visible[0] after the is_empty() early
    // return, so the bound lives on the function.
    #[expect(
        clippy::indexing_slicing,
        reason = "visible[0] runs after the is_empty() early return, so visible has at least one slot"
    )]
    pub(super) fn enter_context_bar(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let visible = self.visible_context_bar_slots(cx);
        if visible.is_empty() {
            return;
        }

        self.focus_mode = SqlQueryFocus::ContextBar;
        self.context_bar_slot = visible[0];
        self.focus_handle.focus(window, cx);
        self.update_context_bar_focus_rings(cx);
        cx.notify();
    }

    /// Clamp `context_bar_slot` to a visible control after connection changes.
    #[expect(
        clippy::indexing_slicing,
        reason = "both sites run after the is_empty() early return, so visible has at least one slot"
    )]
    fn revalidate_context_bar_index(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let visible = self.visible_context_bar_slots(cx);

        if visible.is_empty() {
            self.exit_context_bar(window, cx);
            return;
        }

        if !visible.contains(&self.context_bar_slot) {
            self.context_bar_slot = visible[0];
        }

        self.update_context_bar_focus_rings(cx);
    }

    pub(super) fn exit_context_bar(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.clear_context_bar_focus_rings(cx);
        self.focus_mode = SqlQueryFocus::Editor;
        self.editor
            .input_state
            .update(cx, |state, cx| state.focus(window, cx));
        cx.notify();
    }

    pub(super) fn dispatch_context_bar_command(
        &mut self,
        cmd: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        let visible = self.visible_context_bar_slots(cx);
        if visible.is_empty() {
            self.exit_context_bar(window, cx);
            return true;
        }

        // If a dropdown is open, route j/k/Enter/Escape to it
        if let Some(current_dropdown) = self.dropdown_for_slot(self.context_bar_slot).cloned()
            && current_dropdown.read(cx).is_open()
        {
            match cmd {
                Command::SelectNext => {
                    current_dropdown.update(cx, |dd, cx| dd.select_next_item(cx));
                    return true;
                }
                Command::SelectPrev => {
                    current_dropdown.update(cx, |dd, cx| dd.select_prev_item(cx));
                    return true;
                }
                Command::Execute => {
                    current_dropdown.update(cx, |dd, cx| dd.accept_selection(cx));
                    return true;
                }
                Command::Cancel => {
                    current_dropdown.update(cx, |dd, cx| dd.close(cx));
                    return true;
                }
                _ => {}
            }
        }

        match cmd {
            Command::FocusRight => {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "pos comes from position() over visible and pos + 1 < visible.len() is checked before the indexing"
                )]
                if let Some(pos) = visible
                    .iter()
                    .position(|&slot| slot == self.context_bar_slot)
                    && pos + 1 < visible.len()
                {
                    self.context_bar_slot = visible[pos + 1];
                    self.update_context_bar_focus_rings(cx);
                    cx.notify();
                }
                true
            }
            Command::FocusLeft => {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "pos comes from position() over visible and pos > 0 is checked before the indexing"
                )]
                if let Some(pos) = visible
                    .iter()
                    .position(|&slot| slot == self.context_bar_slot)
                    && pos > 0
                {
                    self.context_bar_slot = visible[pos - 1];
                    self.update_context_bar_focus_rings(cx);
                    cx.notify();
                }
                true
            }

            Command::Execute => {
                match self.context_bar_slot {
                    ContextBarSlot::SourceQueryMode => {
                        self.source
                            .source_query_mode_dropdown
                            .update(cx, |dropdown, cx| dropdown.toggle_open(cx));
                    }
                    // The list takes the keyboard while open: its own keys
                    // move and toggle, and Escape returns focus to this ring.
                    ContextBarSlot::SourceTargets => {
                        self.source.source_targets.update(cx, |multi_select, cx| {
                            if !multi_select.is_open() {
                                multi_select.toggle_open(cx);
                            }

                            if multi_select.is_open() {
                                multi_select.focus(window, cx);
                            }
                        });
                    }
                    ContextBarSlot::SourceStart => {
                        self.source
                            .source_start_input
                            .update(cx, |state, cx| state.focus(window, cx));
                    }
                    ContextBarSlot::SourceEnd => {
                        self.source
                            .source_end_input
                            .update(cx, |state, cx| state.focus(window, cx));
                    }
                    ContextBarSlot::PaneActions => open_pane_actions(window, cx),
                    _ => {
                        if let Some(current_dropdown) =
                            self.dropdown_for_slot(self.context_bar_slot).cloned()
                        {
                            current_dropdown.update(cx, |dd, cx| dd.toggle_open(cx));
                        }
                    }
                }
                true
            }

            Command::FocusDown | Command::Cancel => {
                self.exit_context_bar(window, cx);
                true
            }

            Command::FocusUp => true,

            // Don't exit context bar for unrelated commands (e.g. C-b toggle sidebar)
            _ => false,
        }
    }

    fn update_context_bar_focus_rings(&self, cx: &mut Context<Self>) {
        let theme = cx.theme();
        let active_color = theme.ring;

        for slot in [
            ContextBarSlot::Connection,
            ContextBarSlot::Database,
            ContextBarSlot::Schema,
            ContextBarSlot::SourceQueryMode,
        ] {
            if let Some(dropdown) = self.dropdown_for_slot(slot) {
                let color = if slot == self.context_bar_slot {
                    Some(active_color)
                } else {
                    None
                };
                dropdown.update(cx, |dd, cx| dd.set_focus_ring(color, cx));
            }
        }
    }

    fn clear_context_bar_focus_rings(&self, cx: &mut Context<Self>) {
        for slot in [
            ContextBarSlot::Connection,
            ContextBarSlot::Database,
            ContextBarSlot::Schema,
            ContextBarSlot::SourceQueryMode,
        ] {
            if let Some(dropdown) = self.dropdown_for_slot(slot) {
                dropdown.update(cx, |dd, cx| dd.set_focus_ring(None, cx));
            }
        }
    }

    // === Render the context bar ===

    /// The profile of the connection the context bar is bound to, only while
    /// that connection is open. A tab restored with a profile that is not
    /// connected shows "No connection", so it must not carry that profile's
    /// driver logo or environment either.
    fn connected_profile<'a>(&self, cx: &'a App) -> Option<&'a dbflux_core::ConnectionProfile> {
        let connection_id = self.source.exec_ctx.connection_id.or(self.connection_id)?;

        self.app_state
            .read(cx)
            .connections()
            .get(&connection_id)
            .map(|connected| &connected.profile)
    }

    /// Driver logo and tone for the connection selector, or a muted database
    /// icon while no connection is open.
    pub(super) fn connection_driver_icon(&self, cx: &App) -> (AppIcon, Hsla) {
        let fallback = (AppIcon::Database, cx.theme().muted_foreground);

        let Some(profile) = self.connected_profile(cx) else {
            return fallback;
        };

        let Some(driver) = self.app_state.read(cx).drivers().get(&profile.driver_id()) else {
            return fallback;
        };

        let metadata = driver.metadata();
        (
            AppIcon::for_driver(metadata.icon, metadata.category),
            DriverIconTone::for_driver(metadata.icon, metadata.category).resolve(cx),
        )
    }

    /// The open connection's environment, shown as an EnvTag in the
    /// connection selector (built-in or custom); a production environment
    /// also raises the production banner. `None` while no connection is open
    /// or when it has no environment.
    pub(super) fn connection_environment(&self, cx: &App) -> Option<EnvironmentDefinition> {
        let profile_id = self.connected_profile(cx)?.id;

        dbflux_ui_base::environment_gate::environment_definition(
            self.app_state.read(cx),
            profile_id,
        )
    }

    /// The machine the open connection runs on, `None` for a connection that
    /// runs on this computer.
    pub(super) fn connection_origin(&self, cx: &App) -> Option<dbflux_core::ConnectionOrigin> {
        self.connected_profile(cx)?.runtime.origin.clone()
    }

    /// The machine chip that leads the context bar of a connection that runs
    /// on a linked machine: the machine, then the connection, database and
    /// schema it holds.
    pub(super) fn render_machine_chip(&self, cx: &App) -> Option<AnyElement> {
        let origin = self.connection_origin(cx)?;
        let theme = cx.theme();
        let tint = ChromeColors::tint(theme);

        Some(
            div()
                .id("exec-machine-chip")
                .debug_selector(|| "exec-machine-chip".to_string())
                .flex_none()
                .relative()
                .h(Fields::HEIGHT)
                .flex()
                .items_center()
                .gap(Fields::GAP)
                .px(Fields::PADDING_X)
                .child(
                    Chamfer::new(ChamferCut::CONTROL)
                        .fill(tint.opacity(EditorMetrics::BANNER_FILL_ALPHA * 2.0))
                        .border(tint.opacity(EditorMetrics::BANNER_LINE_ALPHA)),
                )
                .child(
                    Icon::new(AppIcon::Server)
                        .size(EditorMetrics::SELECTOR_ICON)
                        .color(tint),
                )
                .child(
                    div()
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(tint)
                        .child(origin.machine_name),
                )
                .into_any_element(),
        )
    }

    /// The banner under the context bar of a connection that runs on a linked
    /// machine (AppByzEditor, linked machines): where the statements run, and
    /// that nothing runs on this computer.
    pub(super) fn render_origin_banner(&self, cx: &App) -> Option<AnyElement> {
        let origin = self.connection_origin(cx)?;
        let theme = cx.theme();
        let tint = ChromeColors::tint(theme);

        Some(
            div()
                .id("origin-banner")
                .debug_selector(|| "origin-banner".to_string())
                .flex()
                .flex_shrink_0()
                .items_center()
                .gap(EditorMetrics::BANNER_GAP)
                .h(EditorMetrics::BANNER_HEIGHT)
                .px(EditorMetrics::BANNER_PADDING_X)
                .bg(tint.opacity(EditorMetrics::BANNER_FILL_ALPHA))
                .border_b_1()
                .border_color(tint.opacity(EditorMetrics::BANNER_LINE_ALPHA))
                .text_size(Fields::TEXT)
                .child(
                    Icon::new(AppIcon::Server)
                        .size(EditorMetrics::BANNER_ICON)
                        .color(tint),
                )
                .child(
                    div()
                        .flex_shrink_0()
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(tint)
                        .child(dbflux_i18n::t!(
                            "machines.editor.runs_on",
                            machine = origin.machine_name.clone()
                        )),
                )
                .child(
                    div()
                        .min_w_0()
                        .truncate()
                        .text_color(theme.foreground)
                        .child(dbflux_i18n::t!(
                            "machines.editor.runs_on_detail",
                            machine = origin.machine_name
                        )),
                )
                .into_any_element(),
        )
    }

    /// The production banner under the context bar (AppByzEditor): a danger
    /// stripe warning that dangerous statements ask for confirmation.
    pub(super) fn render_production_banner(&self, cx: &App) -> Option<AnyElement> {
        if self.connection_environment(cx)?.reference
            != EnvironmentRef::BuiltIn(ConnectionEnvironment::Production)
        {
            return None;
        }

        let theme = cx.theme();

        Some(
            div()
                .id("production-banner")
                .flex()
                .flex_shrink_0()
                .items_center()
                .gap(EditorMetrics::BANNER_GAP)
                .h(EditorMetrics::BANNER_HEIGHT)
                .px(EditorMetrics::BANNER_PADDING_X)
                .bg(theme.danger.opacity(EditorMetrics::BANNER_FILL_ALPHA))
                .border_b_1()
                .border_color(theme.danger.opacity(EditorMetrics::BANNER_LINE_ALPHA))
                .text_size(Fields::TEXT)
                .child(
                    Icon::new(AppIcon::TriangleAlert)
                        .size(EditorMetrics::BANNER_ICON)
                        .color(theme.danger),
                )
                .child(
                    div()
                        .flex_shrink_0()
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(theme.danger)
                        .child(dbflux_i18n::t!(
                            "document.code.context_bar.production.title"
                        )),
                )
                .child(
                    div()
                        .min_w_0()
                        .truncate()
                        .text_color(theme.foreground)
                        .child(dbflux_i18n::t!("document.code.context_bar.production.body")),
                )
                .into_any_element(),
        )
    }

    /// The script file readout at the end of the context bar (AppByzEditor):
    /// the file path with the home directory as `~`, then "saved" with a
    /// check while the buffer matches the file, or a muted "unsaved". `None`
    /// for a buffer with no file behind it.
    fn render_script_file_state(&self, cx: &App) -> Option<AnyElement> {
        let path = self.path()?;
        let theme = cx.theme();

        let state = if self.editor.is_dirty {
            div()
                .flex()
                .flex_shrink_0()
                .items_center()
                .child(dbflux_i18n::t!("document.code.context_bar.file.unsaved"))
        } else {
            div()
                .flex()
                .flex_shrink_0()
                .items_center()
                .gap(EditorMetrics::FILE_STATE_GAP)
                .text_color(theme.success)
                .child(
                    Icon::new(AppIcon::Check)
                        .size(EditorMetrics::FILE_ICON)
                        .color(theme.success),
                )
                .child(dbflux_i18n::t!("document.code.context_bar.file.saved"))
        };

        Some(
            div()
                .id("script-file-state")
                .flex()
                .min_w_0()
                .items_center()
                .gap(EditorMetrics::FILE_GAP)
                .font_family(dbflux_components::fonts::editor_family(cx))
                .text_size(EditorMetrics::FILE_FONT)
                .text_color(theme.muted_foreground)
                .child(
                    Icon::new(AppIcon::File)
                        .size(EditorMetrics::FILE_ICON)
                        .color(theme.muted_foreground),
                )
                .child(
                    div()
                        .min_w_0()
                        .truncate()
                        .child(home_relative_path(path, std::env::home_dir().as_deref())),
                )
                .child(state)
                .into_any_element(),
        )
    }

    /// The right end of the context bar: "Read only" on a read-only
    /// document, the run summary ("3 statements"), then the
    /// script file and its state. It takes the room the controls leave and
    /// truncates the path instead of wrapping onto a row of its own.
    fn render_context_bar_trailing(&self, cx: &App) -> AnyElement {
        let theme = cx.theme();
        let is_db_language = self.supports_connection_context();

        let run_summary =
            super::statements::run_summary_label(self.statement_count().filter(|_| is_db_language));

        let file_state = if is_db_language {
            self.render_script_file_state(cx)
        } else {
            None
        };
        let show_saved_label = self.session.show_saved_label && !is_db_language;

        div()
            .flex()
            .flex_1()
            .min_w_0()
            .items_center()
            .justify_end()
            .overflow_hidden()
            .when(self.read_only, |el| {
                el.child(
                    div()
                        .flex_shrink_0()
                        .mr(EditorMetrics::LAST_RUN_MARGIN_RIGHT)
                        .child(
                            Text::caption(dbflux_i18n::t!("document.code.toolbar.read_only"))
                                .muted_foreground(),
                        ),
                )
            })
            .when_some(run_summary, |el, summary| {
                el.child(
                    div()
                        .id("context-run-summary")
                        .debug_selector(|| "context-run-summary".to_string())
                        .flex()
                        .flex_shrink_0()
                        .items_center()
                        .gap(EditorMetrics::LAST_RUN_GAP)
                        .mr(EditorMetrics::LAST_RUN_MARGIN_RIGHT)
                        .font_family(dbflux_components::fonts::editor_family(cx))
                        .text_size(EditorMetrics::LAST_RUN_FONT)
                        .text_color(theme.muted_foreground)
                        .child(
                            Icon::new(AppIcon::History)
                                .size(EditorMetrics::LAST_RUN_ICON)
                                .color(theme.muted_foreground),
                        )
                        .child(summary),
                )
            })
            .when_some(file_state, |el, state| el.child(state))
            .when(show_saved_label, |el| {
                el.child(
                    div()
                        .flex()
                        .flex_shrink_0()
                        .items_center()
                        .gap(EditorMetrics::LAST_RUN_GAP)
                        .font_family(dbflux_components::fonts::editor_family(cx))
                        .text_size(EditorMetrics::LAST_RUN_FONT)
                        .text_color(theme.success)
                        .child(
                            Icon::new(AppIcon::Check)
                                .size(EditorMetrics::LAST_RUN_ICON)
                                .color(theme.success),
                        )
                        .child(dbflux_i18n::t!("document.code.toolbar.saved")),
                )
            })
            .into_any_element()
    }

    /// The bar of a script editor, which has no connection context: the
    /// pane-actions button, so the bar still has a keyboard stop and the
    /// editor's actions a menu entry point, then the run summary.
    fn render_script_context_bar(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let focused = context_slot_is_keyboard_focused(
            self.focus_mode,
            self.context_bar_slot,
            ContextBarSlot::PaneActions,
        );

        let mut button = Button::new(
            "exec-context-pane-actions",
            dbflux_i18n::t!("document.code.context_bar.pane_actions"),
        )
        .ghost()
        .inline()
        .trailing_icon(AppIcon::ChevronDown)
        .focused(focused)
        .tab_stop(false)
        .on_click(cx.listener(|this, _, window, cx| {
            this.focus_mode = SqlQueryFocus::ContextBar;
            this.context_bar_slot = ContextBarSlot::PaneActions;
            this.focus_handle.focus(window, cx);
            cx.notify();
            open_pane_actions(window, cx);
        }));

        if let Some(shortcut) = shortcut_label(ContextId::ContextBar, Command::OpenPaneActions) {
            button = button.kbd(shortcut);
        }

        div()
            .id("exec-context-bar")
            .debug_selector(|| "exec-context-bar".to_string())
            .flex()
            .items_center()
            .min_h(EditorMetrics::BAR_HEIGHT)
            .px(EditorMetrics::BAR_PADDING_X)
            .py(Spacing::XS)
            .border_b_1()
            .border_color(theme.border)
            .bg(theme.popover)
            .gap(EditorMetrics::CONTEXT_GAP)
            .child(button)
            .child(self.render_context_bar_trailing(cx))
            .into_any_element()
    }

    pub(super) fn render_context_bar(&self, cx: &mut Context<Self>) -> AnyElement {
        if !self.supports_connection_context() {
            return self.render_script_context_bar(cx);
        }

        let theme = cx.theme();

        let show_source_controls = self.should_show_source_controls(cx);
        let show_db = self.should_show_database_dropdown(cx);
        let show_schema = self.should_show_schema_dropdown(cx);
        let source_spec = self.current_source_context_spec(cx);

        // When the active result grid is in Chart mode the chart toolbar
        // renders its own RANGE chips; hide the time-range widget here.
        let is_chart_mode = self
            .result_tabs
            .active_result_index
            .and_then(|i| self.result_tabs.result_tabs.get(i))
            .map(|t| t.grid.read(cx).result_view_mode().shows_chart())
            .unwrap_or(false);

        // Determine whether the custom date-range picker is active.  When it
        // is, the picker + hour/minute dropdowns + Apply button are rendered
        // on a dedicated second row so they don't overflow the bar width.
        // Hidden in Chart mode (chart toolbar covers the range selection).
        // Tuple shrunk to (panel_entity, can_apply) — the helper owns the
        // individual sub-entity references via render_custom_picker_row.
        let custom_range_info = (!is_chart_mode)
            .then_some(())
            .and(self.source.source_time_range_panel.as_ref())
            .and_then(|p| {
                let panel = p.read(cx);
                let is_custom = panel.selected_time_range == Some(TimeRange::Custom);
                is_custom.then(|| (p.clone(), panel.can_apply_custom_range(cx)))
            });

        // Build the primary (always-visible) controls row.
        // flex_wrap() allows controls to wrap to the next line on narrow viewports
        // rather than overflowing the bar's right edge.
        let (connection_icon, connection_icon_color) = self.connection_driver_icon(cx);
        let trailing = self.render_context_bar_trailing(cx);

        let controls = div()
            .flex()
            .flex_wrap()
            .items_center()
            .gap(EditorMetrics::CONTEXT_GAP)
            .children(
                self.render_machine_chip(cx)
                    .map(|chip| [chip, context_separator(theme).into_any_element()])
                    .into_iter()
                    .flatten(),
            )
            .child(
                div()
                    .flex_none()
                    .min_w(context_dropdown_min_width(0))
                    .child(focus_ring(
                        context_slot_is_keyboard_focused(
                            self.focus_mode,
                            self.context_bar_slot,
                            ContextBarSlot::Connection,
                        ),
                        FocusShape::Chamfer(ChamferCut::CONTROL),
                        Some(theme.ring),
                        control_shell(
                            context_selector(
                                Icon::new(connection_icon)
                                    .size(EditorMetrics::SELECTOR_ICON)
                                    .color(connection_icon_color),
                                self.source.connection_dropdown.clone(),
                            ),
                            cx,
                        ),
                        cx,
                    )),
            )
            .when(show_source_controls, |el| {
                let source_spec = source_spec.as_ref();

                let el = el
                    .when(
                        source_spec.is_some_and(|spec| !spec.query_modes.is_empty()),
                        |el| {
                            el.child(
                                div().flex_none().child(Text::caption(
                                    source_spec
                                        .and_then(|spec| spec.query_mode_label.clone())
                                        .unwrap_or_else(|| {
                                            dbflux_i18n::t!(
                                                "document.code.context_bar.fallback.syntax"
                                            )
                                        }),
                                )),
                            )
                            .child(
                                div().flex_none().min_w(px(180.0)).child(focus_ring(
                                    context_slot_is_keyboard_focused(
                                        self.focus_mode,
                                        self.context_bar_slot,
                                        ContextBarSlot::SourceQueryMode,
                                    ),
                                    FocusShape::Chamfer(ChamferCut::CONTROL),
                                    Some(theme.ring),
                                    control_shell(
                                        self.source.source_query_mode_dropdown.clone(),
                                        cx,
                                    ),
                                    cx,
                                )),
                            )
                        },
                    )
                    // "Source:" is the generic label for the target-selector dropdown
                    // across all drivers.  The driver-specific label (spec.targets_label)
                    // is intentionally not used here — the placeholder already carries
                    // driver-specific phrasing (e.g. "Select bucket…").
                    .child(div().flex_none().child(Text::caption(dbflux_i18n::t!(
                        "document.code.context_bar.label.source"
                    ))))
                    .child(div().flex_none().min_w(px(260.0)).child(focus_ring(
                        context_slot_is_keyboard_focused(
                            self.focus_mode,
                            self.context_bar_slot,
                            ContextBarSlot::SourceTargets,
                        ),
                        FocusShape::Chamfer(ChamferCut::CONTROL),
                        Some(theme.ring),
                        control_shell(self.source.source_targets.clone(), cx),
                        cx,
                    )));

                // Time-range preset dropdown — always on the main row, unless the
                // active result grid is in Chart mode (the chart toolbar has its own
                // RANGE chips in that case).
                // The custom date-range controls are on the second row (below).
                let el = el.when_some(
                    (!is_chart_mode)
                        .then_some(self.source.source_time_range_panel.as_ref())
                        .flatten()
                        .map(|p| {
                            let panel = p.read(cx);
                            let dropdown = panel.dropdown_time_range.clone();
                            let label =
                                source_spec
                                    .map(|s| s.start_label.clone())
                                    .unwrap_or_else(|| {
                                        dbflux_i18n::t!("document.code.context_bar.fallback.time")
                                    });
                            (dropdown, label)
                        }),
                    |el, (dropdown, label)| {
                        el.child(div().flex_none().child(Text::caption(label)))
                            .child(
                                div()
                                    .flex_none()
                                    .min_w(px(220.0))
                                    .child(control_shell(dropdown, cx)),
                            )
                    },
                );

                // Text-input fallback when there is no time-range panel (specs
                // without start/end labels — not InfluxDB but kept for generality).
                // Also hidden in Chart mode (chart toolbar covers this).
                el.when(
                    !is_chart_mode && self.source.source_time_range_panel.is_none(),
                    |el| {
                        el.child(
                            div().flex_none().child(Text::caption(
                                source_spec
                                    .map(|spec| spec.start_label.clone())
                                    .unwrap_or_else(|| {
                                        dbflux_i18n::t!("document.code.context_bar.fallback.start")
                                    }),
                            )),
                        )
                        .child(div().flex_none().min_w(px(180.0)).child(focus_ring(
                            context_slot_is_keyboard_focused(
                                self.focus_mode,
                                self.context_bar_slot,
                                ContextBarSlot::SourceStart,
                            ),
                            FocusShape::Chamfer(ChamferCut::CONTROL),
                            Some(theme.ring),
                            control_shell(
                                Input::new(&self.source.source_start_input).appearance(false),
                                cx,
                            ),
                            cx,
                        )))
                        .child(
                            div().flex_none().child(Text::caption(
                                source_spec
                                    .map(|spec| spec.end_label.clone())
                                    .unwrap_or_else(|| {
                                        dbflux_i18n::t!("document.code.context_bar.fallback.end")
                                    }),
                            )),
                        )
                        .child(div().flex_none().min_w(px(180.0)).child(focus_ring(
                            context_slot_is_keyboard_focused(
                                self.focus_mode,
                                self.context_bar_slot,
                                ContextBarSlot::SourceEnd,
                            ),
                            FocusShape::Chamfer(ChamferCut::CONTROL),
                            Some(theme.ring),
                            control_shell(
                                Input::new(&self.source.source_end_input).appearance(false),
                                cx,
                            ),
                            cx,
                        )))
                    },
                )
            })
            .when(!show_source_controls && show_db, |el| {
                el.child(context_separator(theme)).child(
                    div()
                        .flex_none()
                        .min_w(context_dropdown_min_width(1))
                        .child(focus_ring(
                            context_slot_is_keyboard_focused(
                                self.focus_mode,
                                self.context_bar_slot,
                                ContextBarSlot::Database,
                            ),
                            FocusShape::Chamfer(ChamferCut::CONTROL),
                            Some(theme.ring),
                            control_shell(
                                context_selector(
                                    Icon::new(AppIcon::Database)
                                        .size(EditorMetrics::SELECTOR_ICON)
                                        .color(theme.muted_foreground),
                                    self.source.database_dropdown.clone(),
                                ),
                                cx,
                            ),
                            cx,
                        )),
                )
            })
            .when(!show_source_controls && show_schema, |el| {
                el.child(context_separator(theme)).child(
                    div()
                        .flex_none()
                        .min_w(context_dropdown_min_width(2))
                        .child(focus_ring(
                            context_slot_is_keyboard_focused(
                                self.focus_mode,
                                self.context_bar_slot,
                                ContextBarSlot::Schema,
                            ),
                            FocusShape::Chamfer(ChamferCut::CONTROL),
                            Some(theme.ring),
                            control_shell(
                                context_selector(
                                    Icon::new(AppIcon::Layers)
                                        .size(EditorMetrics::SELECTOR_ICON)
                                        .color(theme.muted_foreground),
                                    self.source.schema_dropdown.clone(),
                                ),
                                cx,
                            ),
                            cx,
                        )),
                )
            });

        // The controls keep their width and wrap only when they alone do not
        // fit; the trailing group takes what is left.
        let main_row = div()
            .flex()
            .items_center()
            .gap(EditorMetrics::CONTEXT_GAP)
            .child(controls)
            .child(trailing);

        // Outer bar: column layout so the custom date-range row can sit below
        // the main controls without stretching the bar's width.
        div()
            .id("exec-context-bar")
            .debug_selector(|| "exec-context-bar".to_string())
            .flex()
            .flex_col()
            .justify_center()
            .min_h(EditorMetrics::BAR_HEIGHT)
            .px(EditorMetrics::BAR_PADDING_X)
            .py(Spacing::XS)
            .border_b_1()
            .border_color(theme.border)
            .bg(theme.popover)
            .child(main_row)
            // Custom date-range second row — only visible when Custom is active.
            // This avoids overflowing the single-line bar with the date picker,
            // four time dropdowns, and Apply button all pushed onto one row.
            .when_some(custom_range_info, |el, (panel, can_apply)| {
                el.child(
                    div()
                        .flex()
                        .items_center()
                        .gap_1()
                        .pt(Spacing::XS)
                        .child(panel.read(cx).render_custom_picker_row(px(320.0), cx))
                        .child(
                            Button::new(
                                "ctx-time-range-apply",
                                dbflux_i18n::t!("document.code.context_bar.apply"),
                            )
                            .disabled(!can_apply)
                            .on_click(cx.listener(
                                move |this, _, _, cx| {
                                    // The returned bounds are not needed: the panel emits
                                    // TimeRangeChanged, which is the authoritative signal.
                                    let applied =
                                        panel.update(cx, |p, cx| p.apply_custom_range(cx));
                                    if let Err(error) = applied {
                                        report_error(
                                            UserFacingError::new(ErrorKind::User, error),
                                            cx,
                                        );
                                        return;
                                    }
                                    this.sync_source_exec_context(cx);
                                    cx.emit(DocumentEvent::MetaChanged);
                                    cx.notify();
                                },
                            )),
                        ),
                )
            })
            .into_any_element()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ContextBarSlot, LanguageBinding, SqlQueryFocus, build_source_window_context,
        context_dropdown_min_width, context_slot_is_keyboard_focused, home_relative_path,
        parse_source_datetime_input, resolve_effective_language, resolve_query_mode_selection,
    };

    #[test]
    fn script_paths_under_home_start_with_a_tilde() {
        let home = std::path::Path::new("/home/ana");
        let script = home
            .join(".local")
            .join("share")
            .join("dbflux")
            .join("scripts")
            .join("Query 7.sql");

        assert_eq!(
            home_relative_path(&script, Some(home)),
            format!(
                "~{sep}.local{sep}share{sep}dbflux{sep}scripts{sep}Query 7.sql",
                sep = std::path::MAIN_SEPARATOR
            )
        );
        assert_eq!(home_relative_path(home, Some(home)), "~");
        assert_eq!(
            home_relative_path(std::path::Path::new("/srv/q.sql"), Some(home)),
            "/srv/q.sql"
        );
        assert_eq!(
            home_relative_path(&script, None),
            script.display().to_string()
        );
    }
    use dbflux_core::{ExecutionSourceContext, QueryLanguage};
    use gpui::px;

    /// Retargeting a scratch tab's connection dropdown from a relational
    /// profile to a document one must re-derive the language. Before this,
    /// `editor.query_language` was written once at construction and never
    /// reassigned, so the tab kept SQL highlighting, SQL time-macro
    /// substitution, and — the part that actually matters — SQL dangerous-query
    /// classification while executing against MongoDB, where `deleteMany` then
    /// went undetected.
    #[test]
    fn unpinned_document_follows_the_bound_connection() {
        assert_eq!(
            resolve_effective_language(
                LanguageBinding::FollowsConnection,
                &QueryLanguage::Sql,
                Some(&QueryLanguage::MongoQuery),
                None,
            ),
            QueryLanguage::MongoQuery
        );
    }

    /// A file's extension chose its language, so no connection may override it:
    /// a `.sql` file opened against a MongoDB connection is still SQL.
    #[test]
    fn pinned_document_ignores_the_bound_connection() {
        assert_eq!(
            resolve_effective_language(
                LanguageBinding::Pinned,
                &QueryLanguage::Sql,
                Some(&QueryLanguage::MongoQuery),
                None,
            ),
            QueryLanguage::Sql
        );
    }

    /// An in-process script language is pinned for the same reason: no
    /// connection can turn a Lua buffer into a query buffer.
    #[test]
    fn pinned_script_language_survives_a_connection() {
        assert_eq!(
            resolve_effective_language(
                LanguageBinding::Pinned,
                &QueryLanguage::Lua,
                Some(&QueryLanguage::Sql),
                None,
            ),
            QueryLanguage::Lua
        );
    }

    /// A driver-declared query mode is the user's own explicit choice within
    /// one connection (InfluxDB's InfluxQL/Flux toggle), so it outranks the
    /// connection's default language.
    #[test]
    fn source_query_mode_outranks_the_connection() {
        assert_eq!(
            resolve_effective_language(
                LanguageBinding::FollowsConnection,
                &QueryLanguage::InfluxQuery,
                Some(&QueryLanguage::InfluxQuery),
                Some(&QueryLanguage::Flux),
            ),
            QueryLanguage::Flux
        );
    }

    /// A query mode is an explicit choice even on a pinned document, so it
    /// still wins there.
    #[test]
    fn source_query_mode_outranks_a_pin() {
        assert_eq!(
            resolve_effective_language(
                LanguageBinding::Pinned,
                &QueryLanguage::InfluxQuery,
                Some(&QueryLanguage::InfluxQuery),
                Some(&QueryLanguage::Flux),
            ),
            QueryLanguage::Flux
        );
    }

    /// A scratch tab with no connection bound keeps the language it was
    /// created with rather than silently collapsing to SQL.
    #[test]
    fn unpinned_document_without_a_connection_keeps_its_own_language() {
        assert_eq!(
            resolve_effective_language(
                LanguageBinding::FollowsConnection,
                &QueryLanguage::MongoQuery,
                None,
                None,
            ),
            QueryLanguage::MongoQuery
        );
    }

    #[test]
    fn query_mode_selection_prefers_committed_then_dropdown() {
        let available = vec!["influxql".to_string(), "flux".to_string()];

        // A committed mode wins over the dropdown and the default.
        assert_eq!(
            resolve_query_mode_selection(
                Some("flux"),
                Some("influxql"),
                &available,
                Some("influxql")
            ),
            Some("flux".to_string())
        );

        // No committed mode: the current dropdown choice is preserved over the
        // default — this is the AppStateChanged reset the fix prevents.
        assert_eq!(
            resolve_query_mode_selection(None, Some("flux"), &available, Some("influxql")),
            Some("flux".to_string())
        );
    }

    #[test]
    fn query_mode_selection_falls_back_to_default() {
        let available = vec!["influxql".to_string(), "flux".to_string()];

        // Nothing committed and nothing in the dropdown: use the spec default.
        assert_eq!(
            resolve_query_mode_selection(None, None, &available, Some("influxql")),
            Some("influxql".to_string())
        );

        // A preferred mode the current spec no longer offers falls back to the
        // default rather than selecting an absent value.
        assert_eq!(
            resolve_query_mode_selection(Some("sql"), None, &available, Some("influxql")),
            Some("influxql".to_string())
        );
    }

    #[test]
    fn connection_dropdown_keeps_widest_shell() {
        assert_eq!(context_dropdown_min_width(0), px(140.0));
    }

    #[test]
    fn database_and_schema_dropdown_shells_keep_compact_widths() {
        assert_eq!(context_dropdown_min_width(1), px(120.0));
        assert_eq!(context_dropdown_min_width(2), px(100.0));
    }

    #[test]
    fn only_active_context_bar_dropdown_reports_keyboard_focus() {
        assert!(context_slot_is_keyboard_focused(
            SqlQueryFocus::ContextBar,
            ContextBarSlot::Database,
            ContextBarSlot::Database,
        ));
        assert!(!context_slot_is_keyboard_focused(
            SqlQueryFocus::ContextBar,
            ContextBarSlot::Database,
            ContextBarSlot::Connection,
        ));
        assert!(!context_slot_is_keyboard_focused(
            SqlQueryFocus::Editor,
            ContextBarSlot::Database,
            ContextBarSlot::Database,
        ));
    }

    #[test]
    fn source_datetime_inputs_parse_rfc3339_values() {
        assert!(parse_source_datetime_input("2026-04-24T12:34:56Z").is_some());
        assert!(parse_source_datetime_input("").is_none());
        assert!(parse_source_datetime_input("not-a-date").is_none());
    }

    #[test]
    fn valid_source_context_requires_targets_and_ordered_bounds() {
        let source = build_source_window_context(
            Some("cwli".to_string()),
            &["/aws/lambda/app".to_string()],
            Some(10),
            Some(20),
        )
        .expect("valid source context");

        match source {
            ExecutionSourceContext::CollectionWindow {
                targets,
                start_ms,
                end_ms,
                query_mode,
            } => {
                assert_eq!(targets, vec!["/aws/lambda/app"]);
                assert_eq!(start_ms, 10);
                assert_eq!(end_ms, 20);
                assert_eq!(query_mode.as_deref(), Some("cwli"));
            }
            other => panic!("expected CollectionWindow source context, got: {other:?}"),
        }

        assert_eq!(
            build_source_window_context(Some("cwli".to_string()), &[], Some(10), Some(20))
                .unwrap_err(),
            "Select at least one source"
        );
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
                Some(20),
                Some(10),
            )
            .unwrap_err(),
            "Start time must be earlier than end time"
        );
    }

    #[test]
    fn sql_source_context_allows_empty_targets() {
        let source = build_source_window_context(Some("sql".to_string()), &[], Some(10), Some(20))
            .expect("sql source context without explicit targets");

        match source {
            ExecutionSourceContext::CollectionWindow { targets, .. } => {
                assert!(targets.is_empty());
            }
            other => panic!("expected CollectionWindow source context, got: {other:?}"),
        }
    }

    #[test]
    fn context_bar_keys_resolve_in_both_locales() {
        let keys = [
            "document.code.context_bar.placeholder.connection",
            "document.code.context_bar.placeholder.database",
            "document.code.context_bar.placeholder.schema",
            "document.code.context_bar.label.source",
            "document.code.context_bar.production.title",
            "document.code.context_bar.production.body",
            "document.code.context_bar.fallback.syntax",
            "document.code.context_bar.fallback.sources",
            "document.code.context_bar.fallback.time",
            "document.code.context_bar.fallback.start",
            "document.code.context_bar.fallback.end",
            "document.code.context_bar.apply",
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
    fn context_bar_connection_placeholder_exact_value_and_differs_between_locales() {
        let en = dbflux_i18n::t!(
            "document.code.context_bar.placeholder.connection",
            locale = "en"
        );
        let es = dbflux_i18n::t!(
            "document.code.context_bar.placeholder.connection",
            locale = "es"
        );

        assert_eq!(en, "No connection");
        assert_ne!(en, es);
    }

    #[test]
    fn context_bar_connect_error_interpolates_database_name() {
        let en = dbflux_i18n::t!(
            "document.code.context_bar.connect_error",
            locale = "en",
            database = "logs"
        );

        assert_eq!(en, "Cannot connect to database 'logs'");
    }
}
