//! `AppStateEntity` — GPUI entity wrapper for `AppState`.
//!
//! This module provides `AppStateEntity`, which wraps the pure `AppState` from `dbflux_app`
//! and adds GPUI-specific state (like the settings window handle) and event types.

use std::path::PathBuf;
use std::sync::Arc;

use dbflux_app::{
    AppState, app_state::ScriptsDirectoryDiagnostic, config_loader::HookLoadDiagnostic,
};
use dbflux_core::observability::EventSeverity;
use dbflux_storage::bootstrap::StorageRuntime;
use gpui::{App, Entity, EventEmitter, Global, WindowHandle};
use gpui_component::Root;
use gpui_component::scroll::ScrollbarMode;
use gpui_component::theme::Theme;
use uuid::Uuid;

use crate::auth_profile_writes::AuthWriteCompletions;
use crate::dashboard_manager::DashboardManager;
use crate::machine_approvals::{MachineApproval, MachineApprovals};
use crate::notifications::NotificationCenter;
use crate::object_tree::{ObjectTreeCoordinator, ObjectTreeEvent};
use crate::profile_writes::ProfileWriteCompletions;
use crate::saved_chart_manager::SavedChartManager;
use crate::saved_document_query_manager::SavedDocumentQueryManager;
use crate::saved_query_manager::SavedQueryManager;
use crate::schema_snapshot_manager::SchemaSnapshotManager;
use crate::snippet_manager::SnippetManager;
use crate::user_error::{ErrorKind, UserFacingError};

/// Publishes the Vim settings now and after every app-state change, so every
/// editor follows Settings > General live: Vim mode to
/// `dbflux_components::vim::VimSettingGlobal`, and the leader key to the
/// keymap, which moves the leader bindings.
pub fn publish_vim_setting(app_state: &Entity<AppStateEntity>, cx: &mut gpui::App) {
    apply_vim_settings(app_state, cx);

    cx.subscribe(app_state, |app_state, _: &AppStateChanged, cx| {
        apply_vim_settings(&app_state, cx);
    })
    .detach();
}

fn apply_vim_settings(app_state: &Entity<AppStateEntity>, cx: &mut gpui::App) {
    let settings = app_state.read(cx).general_settings();
    let enabled = settings.vim_mode;
    let leader = crate::keymap::vim_leader_from_setting(&settings.vim_leader);

    dbflux_components::vim::set_vim_enabled(cx, enabled);
    crate::keymap::set_vim_leader(leader, cx);
}

/// Publishes the font settings now and after every app-state change. When
/// the resolved fonts change, the theme takes the new families and sizes and
/// every open window re-renders with them.
pub fn publish_font_settings(app_state: &Entity<AppStateEntity>, cx: &mut gpui::App) {
    apply_font_settings(app_state, cx);

    cx.subscribe(app_state, |app_state, _: &AppStateChanged, cx| {
        apply_font_settings(&app_state, cx);
    })
    .detach();
}

/// Publishes the scrollbar visibility now and after every app-state change.
/// The theme carries the mode, so it applies to every window.
pub fn publish_scrollbar_setting(app_state: &Entity<AppStateEntity>, cx: &mut gpui::App) {
    apply_scrollbar_setting(app_state, cx);

    cx.subscribe(app_state, |app_state, _: &AppStateChanged, cx| {
        apply_scrollbar_setting(&app_state, cx);
    })
    .detach();
}

/// Publishes the accent colors now and after every app-state change. When
/// they change, the theme is applied again so every open window takes the new
/// accent. The settings window applies the saved theme itself first, which
/// leaves nothing to redo here.
pub fn publish_accent_setting(app_state: &Entity<AppStateEntity>, cx: &mut gpui::App) {
    apply_accent_setting(app_state, cx);

    cx.subscribe(app_state, |app_state, _: &AppStateChanged, cx| {
        apply_accent_setting(&app_state, cx);
    })
    .detach();
}

fn apply_accent_setting(app_state: &Entity<AppStateEntity>, cx: &mut gpui::App) {
    let settings = app_state.read(cx).general_settings();
    let (theme, style) = (settings.theme, settings.style);
    let overrides =
        dbflux_components::theme::AccentOverrides::new(settings.accent_dark, settings.accent_light);

    if dbflux_components::theme::set_accent_overrides(cx, overrides) {
        dbflux_components::theme::apply_theme(theme, style, None, cx);
        cx.refresh_windows();
    }
}

/// Maps the product's key-hints settings onto the `bolt::key_hints`
/// settings the key-hint windows read: the enums translate one to one, the
/// delay is the stored milliseconds, and the leader is the Vim leader
/// setting parsed as one gpui keystroke, `None` when it does not parse or
/// names no key (which keeps a leader-scoped hint from ever showing).
pub fn key_hint_settings_from_general(
    settings: &dbflux_core::GeneralSettings,
) -> bolt::key_hints::KeyHintSettings {
    bolt::key_hints::KeyHintSettings {
        enabled: settings.key_hints_enabled,
        style: match settings.key_hints_style {
            dbflux_core::KeyHintStyleSetting::Island => bolt::key_hints::KeyHintStyle::Island,
            dbflux_core::KeyHintStyleSetting::Bar => bolt::key_hints::KeyHintStyle::Bar,
            dbflux_core::KeyHintStyleSetting::Corner => bolt::key_hints::KeyHintStyle::Corner,
        },
        delay: std::time::Duration::from_millis(u64::from(settings.key_hints_delay_ms)),
        order: match settings.key_hints_order {
            dbflux_core::KeyHintOrderSetting::Keymap => bolt::key_hints::KeyHintOrder::Keymap,
            dbflux_core::KeyHintOrderSetting::Alphabetical => {
                bolt::key_hints::KeyHintOrder::Alphabetical
            }
        },
        scope: match settings.key_hints_scope {
            dbflux_core::KeyHintScopeSetting::LeaderOnly => {
                bolt::key_hints::KeyHintScope::LeaderOnly
            }
            dbflux_core::KeyHintScopeSetting::AnyPending => {
                bolt::key_hints::KeyHintScope::AnyPending
            }
        },
        // The hint must name the leader the keymap actually binds, which falls
        // back to the default when the stored setting is not one key.
        leader: bolt::key_hints::parse_keystroke(&crate::keymap::gpui_keystroke(
            &crate::keymap::vim_leader_from_setting(&settings.vim_leader),
        ))
        .ok(),
    }
}

/// Publishes the key-hint settings now and after every app-state change, so
/// the hints follow Settings > Keybindings live. The startup call sits next
/// to `set_reduce_motion` in the app's `main`.
pub fn publish_key_hint_settings(app_state: &Entity<AppStateEntity>, cx: &mut gpui::App) {
    apply_key_hint_settings(app_state, cx);

    cx.subscribe(app_state, |app_state, _: &AppStateChanged, cx| {
        apply_key_hint_settings(&app_state, cx);
    })
    .detach();
}

/// Applies the key-hint settings from the app state's general settings.
/// `set_settings` refreshes every window, so it is skipped when nothing
/// changed: this runs on every app-state change.
fn apply_key_hint_settings(app_state: &Entity<AppStateEntity>, cx: &mut gpui::App) {
    let settings = key_hint_settings_from_general(app_state.read(cx).general_settings());

    if bolt::key_hints::settings(cx) == settings {
        return;
    }

    bolt::key_hints::set_settings(settings, cx);
}

fn apply_scrollbar_setting(app_state: &Entity<AppStateEntity>, cx: &mut gpui::App) {
    let mode = scrollbar_mode_for(app_state.read(cx).general_settings().scrollbar_visibility);

    // `set_scrollbar_mode` refreshes every window, so skip it when nothing
    // changed: this runs on every app-state change.
    if Theme::global(cx).scrollbar_mode != mode {
        Theme::set_scrollbar_mode(mode, cx);
    }
}

/// The theme scrollbar mode that shows scrollbars as `visibility` asks.
pub fn scrollbar_mode_for(visibility: dbflux_core::ScrollbarVisibility) -> ScrollbarMode {
    match visibility {
        dbflux_core::ScrollbarVisibility::WhileScrolling => ScrollbarMode::Scrolling,
        dbflux_core::ScrollbarVisibility::OnHover => ScrollbarMode::Hover,
        dbflux_core::ScrollbarVisibility::Always => ScrollbarMode::Always,
    }
}

/// Resolves persisted font settings against the fonts installed on this
/// machine.
pub fn resolve_font_settings(
    settings: &dbflux_core::GeneralSettings,
    cx: &gpui::App,
) -> dbflux_components::fonts::FontSettings {
    dbflux_components::font_settings::resolve(settings, cx)
}

/// Resolves the saved choices and publishes them. Bolt keeps the choices, so
/// the resolution runs again once the platform installs the system fonts it
/// loaded after the first frame; until then a family chosen from those fonts is
/// missing and the bundled face stands in for it.
fn apply_font_settings(app_state: &Entity<AppStateEntity>, cx: &mut gpui::App) {
    let choices = dbflux_components::font_settings::choices(app_state.read(cx).general_settings());

    if dbflux_components::fonts::apply_choices(cx, choices) {
        dbflux_components::theme::apply_fonts(cx);
        cx.refresh_windows();
    }
}

/// Drains startup hook-load diagnostics into safe, actionable user-facing errors.
///
/// The durable row remains protected by the configuration loader; this boundary
/// deliberately omits diagnostic payload text to avoid exposing stored data.
pub fn drain_hook_load_diagnostics(
    diagnostics: &mut Vec<HookLoadDiagnostic>,
) -> Vec<UserFacingError> {
    std::mem::take(diagnostics)
        .into_iter()
        .map(|diagnostic| {
            let summary = match diagnostic.row_name {
                Some(row_name) => dbflux_i18n::t!(
                    "diagnostics.hook_load.repair_summary_named",
                    row_name = row_name,
                    row_id = diagnostic.row_id
                ),
                None => dbflux_i18n::t!(
                    "diagnostics.hook_load.repair_summary_unnamed",
                    row_id = diagnostic.row_id
                ),
            };

            UserFacingError::new(ErrorKind::Config, summary)
                .with_suggested_action(dbflux_i18n::t!("diagnostics.hook_load.repair_action"))
        })
        .collect()
}

/// Drains startup scripts-directory diagnostics into safe, actionable errors.
///
/// The recorded failure text includes filesystem paths, so this boundary
/// deliberately omits diagnostic payload detail to avoid exposing it.
pub fn drain_scripts_directory_diagnostics(
    diagnostics: &mut Vec<ScriptsDirectoryDiagnostic>,
) -> Vec<UserFacingError> {
    std::mem::take(diagnostics)
        .into_iter()
        .map(|_diagnostic| {
            UserFacingError::new(
                ErrorKind::Config,
                dbflux_i18n::t!("diagnostics.scripts_directory.summary"),
            )
            .with_suggested_action(dbflux_i18n::t!("diagnostics.scripts_directory.action"))
        })
        .collect()
}

// ============================================================================
// GPUI-coupled event types
// ============================================================================

/// Emitted when the app state changes in ways that require UI updates.
pub struct AppStateChanged;

/// Emitted each time `report_error` fires for a new user-facing failure.
///
/// Subscribers (e.g., `StatusBar`) use this to update the unread-error badge
/// without depending on `AppStateChanged` polling.
#[derive(Clone, Copy)]
pub struct UserErrorReported {
    pub correlation_id: Uuid,
    pub severity: EventSeverity,
}

/// Requests that the workspace open the audit document, optionally filtered
/// by a specific `correlation_id`.
///
/// Emitted by the status-bar badge click (with `None`, opens with the default
/// user-error filter) and by the "View in Audit" action on error toasts (with
/// the toast's correlation id). Keeping a single event keeps the audit-open
/// path uniform — the workspace subscribes once.
#[derive(Clone, Copy)]
pub struct OpenAuditRequested(pub Option<Uuid>);

/// Requests that the workspace open the Connection Manager on the Diagnostics
/// tab of `profile_id` and start a run.
///
/// Emitted by the sidebar's "Diagnose…" menu entry and by the "Diagnose" action
/// on a connect-failure toast, so both entry points share one path.
#[derive(Clone, Copy)]
pub struct OpenDiagnosticsRequested {
    pub profile_id: Uuid,
}

/// Emitted when an auth profile is created (used to update the sidebar).
#[derive(Clone)]
pub struct AuthProfileCreated {
    pub profile_id: Uuid,
}

/// Emitted when the connections a linked machine keeps were changed from here,
/// so its list is read again.
#[derive(Clone)]
pub struct MachineProfilesChanged {
    pub machine_id: String,
}

/// Emitted when a machine asks for a login outside a connect: the workspace
/// shows its sign-in dialog and follows `watcher`.
#[derive(Clone)]
pub struct MachineSignInRequested {
    pub profile_id: Uuid,
    pub profile_name: String,
    pub machine_name: String,
    pub watcher: dbflux_core::StateWatcher,
}

/// Emitted when an MCP runtime event occurs.
#[cfg(feature = "mcp")]
#[derive(Clone)]
pub struct McpRuntimeEventRaised {
    #[allow(dead_code)]
    pub event: dbflux_mcp::McpRuntimeEvent,
}

/// Context passed to a [`SaveTargetProvider`] so a test or alternate UI can
/// decide where a Save As should write. Production leaves the provider unset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SaveTargetRequest<'a> {
    /// File name (with extension) suggested to the user.
    pub suggested_name: &'a str,
    /// Human-readable language/format name for picker filtering.
    pub language_name: &'a str,
    /// Default extension for the picker.
    pub default_extension: &'a str,
}

/// What a save-target picker did. Separating selection from fallback lets a
/// caller model the same states for native dialogs, test pickers, and the
/// no-native-dialog export fallback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SaveTargetOutcome {
    /// A concrete destination was selected.
    Selected { path: PathBuf, used_fallback: bool },
    /// The user dismissed the picker.
    Cancelled,
    /// No destination could be produced; the string is a user-facing message.
    Failed(String),
}

/// Overridable Save As implementation owned by a single [`AppStateEntity`].
///
/// The provider is per-entity, so tests do not mutate any process-global dialog
/// state. Production leaves it unset and uses the shared native/fallback
/// resolver in [`crate::file_dialog`].
pub type SaveTargetProvider =
    Arc<dyn for<'a> Fn(SaveTargetRequest<'a>) -> gpui::Task<SaveTargetOutcome> + Send + Sync>;

// ============================================================================
// AppStateEntity — the main GPUI entity wrapping AppState
// ============================================================================

/// A GPUI entity wrapping `AppState` with additional GPUI-specific state.
///
/// `AppStateEntity` holds:
/// - The inner `AppState` (pure domain state)
/// - The settings window handle (to reuse a single settings window)
/// - `SavedChartManager` — SQLite-backed chart cache
/// - `DashboardManager` — SQLite-backed dashboard cache
///
/// This struct implements `Deref<Target=AppState>` so all `AppState` methods
/// are directly accessible via the wrapper.
pub struct AppStateEntity {
    /// Inner application state (pure, no GPUI dependencies).
    pub inner: AppState,

    /// Callbacks waiting for an auth profile write to complete.
    pub auth_write_completions: AuthWriteCompletions,

    /// Callbacks waiting for a connection profile write to complete.
    pub profile_write_completions: ProfileWriteCompletions,

    /// Handle to the settings window, if one is open.
    /// Used to focus/reuse an existing settings window rather than opening multiple.
    pub settings_window: Option<WindowHandle<Root>>,

    /// Whether a settings window is being opened and its handle is not stored
    /// yet, so a second open in that gap does not open another window.
    pub settings_window_opening: bool,

    /// Saved-chart manager — loaded from SQLite on startup; mutated via `upsert`/`remove`.
    pub saved_charts: SavedChartManager,

    /// Dashboard manager — loaded from SQLite on startup; mutated via `upsert_dashboard`
    /// and `replace_panels`.
    pub dashboards: DashboardManager,

    /// Saved visual query manager — loaded from SQLite on startup; mutated via
    /// `save`, `rename`, `fork`, `delete`, and `import_to`.
    pub saved_queries: SavedQueryManager,

    /// Queries saved from the document query builder, listed per collection.
    pub saved_document_queries: SavedDocumentQueryManager,

    /// Code snippets of every language, warmed from SQLite in the background.
    pub snippets: SnippetManager,

    /// Persisted schema-snapshot manager — mutated via `capture`/`capture_deep`
    /// (on-connect auto-capture and the explicit deep-capture path).
    pub schema_snapshots: SchemaSnapshotManager,

    /// Shared DB object-tree coordinator. ONE instance per entity: the
    /// sidebar and the wizard adapters both reach it through this entity, so
    /// identical requests dedupe into one driver execution and every
    /// subscriber is notified of each settle via [`ObjectTreeEvent`].
    pub object_tree: ObjectTreeCoordinator,

    /// Set by the Connection Manager after editing a profile that is currently
    /// connected. The sidebar consumes this on the next `AppStateChanged` to
    /// surface a "Reconnect now / Later" prompt — the edit itself is already
    /// persisted regardless of the user's choice.
    pub pending_edit_reconnect_prompt: Option<Uuid>,

    /// The machine test waiting behind the sign-in dialog of each profile.
    form_test_sign_ins: std::collections::HashMap<Uuid, dbflux_core::TaskId>,

    /// Set by the reconnect prompt action when the user chooses to reconnect.
    /// Picked up by the sidebar on `AppStateChanged` to drive
    /// disconnect + connect for that profile.
    pub pending_reconnect_request: Option<Uuid>,

    /// Count of user-facing errors reported since the last `clear_unread_errors`
    /// call. Ephemeral — resets to 0 on every app start. The audit log is the
    /// durable record; this counter only drives the status-bar badge.
    pub unread_error_count: u32,

    pub hook_load_diagnostics: Vec<HookLoadDiagnostic>,

    pub scripts_directory_diagnostics: Vec<ScriptsDirectoryDiagnostic>,

    /// Optional per-entity Save As override. `None` preserves the normal
    /// native-dialog / fallback-export behavior.
    save_target_override: Option<SaveTargetProvider>,

    /// Update dialog requested by Settings or the startup flow, taken by the
    /// first workspace that handles [`crate::updates::UpdateDialogRequested`].
    pub pending_update_dialog: Option<crate::updates::UpdateDialogRequest>,

    /// Label of the release whose notice was already shown this session, so
    /// a repeated check does not raise a second toast for the same version.
    pub notified_update_label: Option<String>,

    /// Reported errors, finished tasks and the read state behind the
    /// title-bar notifications center. Session-scoped.
    pub notifications: NotificationCenter,

    /// Pending MCP execution the approvals document should select the next
    /// time it refreshes, set when a notification's "Review" opens it.
    pub pending_approval_focus: Option<String>,

    /// What linked machines have pending, kept current by whatever follows
    /// their links, so the bell and the status bar count it without the
    /// approvals tab being open.
    pub machine_approvals: MachineApprovals,

    /// The machine call (`machine id`, `pending id`) the approvals document
    /// should select once it knows it, set when a machine notification's
    /// "Review" opens it.
    pub pending_machine_approval_focus: Option<(String, String)>,
}

impl AppStateEntity {
    /// Creates a new `AppStateEntity` wrapping a fresh `AppState`.
    ///
    /// Repositories are read from the `AppState`'s internally constructed storage
    /// runtime. This path is used in production where the default DB location is
    /// used (`~/.local/share/dbflux/dbflux.db`).
    pub fn new() -> Result<Self, dbflux_storage::error::StorageError> {
        let mut inner = AppState::new()?;

        let saved_charts = SavedChartManager::new(Arc::clone(&inner.saved_charts_repo));
        let dashboards = DashboardManager::new(
            Arc::clone(&inner.dashboards_repo),
            Arc::clone(&inner.dashboard_panels_repo),
        );
        let saved_queries = SavedQueryManager::new(Arc::clone(&inner.saved_query_repo));
        let saved_document_queries =
            SavedDocumentQueryManager::new(Arc::clone(&inner.document_query_repo));
        let snippets = SnippetManager::new(Arc::clone(&inner.snippet_repo));
        let schema_snapshots = SchemaSnapshotManager::new(Arc::clone(&inner.schema_snapshot_repo));
        let hook_load_diagnostics = inner.take_hook_load_diagnostics();
        let scripts_directory_diagnostics = inner.take_scripts_directory_diagnostics();

        Ok(Self {
            inner,
            auth_write_completions: AuthWriteCompletions::default(),
            profile_write_completions: ProfileWriteCompletions::default(),
            settings_window: None,
            settings_window_opening: false,
            saved_charts,
            dashboards,
            saved_queries,
            saved_document_queries,
            snippets,
            schema_snapshots,
            object_tree: ObjectTreeCoordinator::default(),
            pending_edit_reconnect_prompt: None,
            form_test_sign_ins: Default::default(),
            pending_reconnect_request: None,
            unread_error_count: 0,
            hook_load_diagnostics,
            scripts_directory_diagnostics,
            save_target_override: None,
            pending_update_dialog: None,
            notified_update_label: None,
            notifications: NotificationCenter::new(),
            pending_approval_focus: None,
            machine_approvals: MachineApprovals::new(),
            pending_machine_approval_focus: None,
        })
    }

    /// Creates a new `AppStateEntity` with a caller-provided storage runtime.
    ///
    /// The provided `StorageRuntime` is passed to `AppState`, which runs
    /// migrations and opens the viz connection. Managers are then constructed
    /// from the resulting repository `Arc`s.
    pub fn new_with_storage_runtime(
        storage_runtime: StorageRuntime,
    ) -> Result<Self, dbflux_storage::error::StorageError> {
        let mut inner = AppState::new_with_storage_runtime(storage_runtime)?;

        let saved_charts = SavedChartManager::new(Arc::clone(&inner.saved_charts_repo));
        let dashboards = DashboardManager::new(
            Arc::clone(&inner.dashboards_repo),
            Arc::clone(&inner.dashboard_panels_repo),
        );
        let saved_queries = SavedQueryManager::new(Arc::clone(&inner.saved_query_repo));
        let saved_document_queries =
            SavedDocumentQueryManager::new(Arc::clone(&inner.document_query_repo));
        let snippets = SnippetManager::new(Arc::clone(&inner.snippet_repo));
        let schema_snapshots = SchemaSnapshotManager::new(Arc::clone(&inner.schema_snapshot_repo));
        let hook_load_diagnostics = inner.take_hook_load_diagnostics();
        let scripts_directory_diagnostics = inner.take_scripts_directory_diagnostics();

        Ok(Self {
            inner,
            auth_write_completions: AuthWriteCompletions::default(),
            profile_write_completions: ProfileWriteCompletions::default(),
            settings_window: None,
            settings_window_opening: false,
            saved_charts,
            dashboards,
            saved_queries,
            saved_document_queries,
            snippets,
            schema_snapshots,
            object_tree: ObjectTreeCoordinator::default(),
            pending_edit_reconnect_prompt: None,
            form_test_sign_ins: Default::default(),
            pending_reconnect_request: None,
            unread_error_count: 0,
            hook_load_diagnostics,
            scripts_directory_diagnostics,
            save_target_override: None,
            pending_update_dialog: None,
            notified_update_label: None,
            notifications: NotificationCenter::new(),
            pending_approval_focus: None,
            machine_approvals: MachineApprovals::new(),
            pending_machine_approval_focus: None,
        })
    }

    /// Publishes what one machine has pending and redraws what counts it
    /// when that changed. `stale` marks the list as the last known one of an
    /// unreachable machine.
    pub fn publish_machine_approvals(
        &mut self,
        machine_id: &str,
        machine_name: &str,
        stale: bool,
        approvals: Vec<MachineApproval>,
        cx: &mut gpui::Context<Self>,
    ) {
        if self
            .machine_approvals
            .publish(machine_id, machine_name, stale, approvals)
        {
            cx.emit(AppStateChanged);
            cx.notify();
        }
    }

    /// Stops counting a machine that is no longer followed.
    pub fn forget_machine_approvals(&mut self, machine_id: &str, cx: &mut gpui::Context<Self>) {
        if self.machine_approvals.forget(machine_id) {
            cx.emit(AppStateChanged);
            cx.notify();
        }
    }

    /// Returns the per-entity Save As override, if one was installed for tests
    /// or an alternate embedding.
    pub fn save_target_override(&self) -> Option<SaveTargetProvider> {
        self.save_target_override.clone()
    }

    /// Installs a per-entity Save As override. Intended for tests and embeds;
    /// production leaves it unset and uses the shared native/fallback resolver.
    pub fn with_save_target_override(mut self, provider: SaveTargetProvider) -> Self {
        self.save_target_override = Some(provider);
        self
    }

    /// Increments the unread-error counter and notifies subscribers.
    ///
    /// Called exclusively by `report_error` — no other path should increment
    /// the counter to avoid double-counting.
    pub fn note_user_error(
        &mut self,
        correlation_id: Uuid,
        severity: EventSeverity,
        cx: &mut gpui::Context<Self>,
    ) {
        self.unread_error_count = self.unread_error_count.saturating_add(1);
        cx.emit(UserErrorReported {
            correlation_id,
            severity,
        });
        cx.emit(AppStateChanged);
        cx.notify();
    }

    /// Emits an `OpenAuditRequested` event so the workspace opens (or focuses)
    /// the audit document with the matching correlation filter.
    pub fn request_open_audit(
        &mut self,
        correlation_id: Option<Uuid>,
        cx: &mut gpui::Context<Self>,
    ) {
        cx.emit(OpenAuditRequested(correlation_id));
    }

    /// Emits an `OpenDiagnosticsRequested` event so the workspace opens the
    /// connection manager on the Diagnostics tab for `profile_id`.
    pub fn request_open_diagnostics(&mut self, profile_id: Uuid, cx: &mut gpui::Context<Self>) {
        cx.emit(OpenDiagnosticsRequested { profile_id });
    }

    /// Resets the unread-error counter to zero.
    ///
    /// Called when the user opens the audit panel via the badge click,
    /// acknowledging all pending error notifications.
    pub fn clear_unread_errors(&mut self, cx: &mut gpui::Context<Self>) {
        if self.unread_error_count == 0 {
            return;
        }
        self.unread_error_count = 0;
        cx.emit(AppStateChanged);
        cx.notify();
    }
}

/// Re-scans every scripts root on the background executor, adopts the result
/// and emits [`AppStateChanged`] so the sidebar redraws.
///
/// External folders may sit on slow or unmounted disks, so the walk never runs
/// on the thread that renders. A scan that lands after a folder was removed
/// leaves that folder alone (see `ScriptsDirectory::adopt_full_scan`).
pub fn rescan_scripts_in_background(app_state: &Entity<AppStateEntity>, cx: &mut App) {
    let request = app_state
        .read(cx)
        .scripts_directory()
        .map(|directory| directory.scan_request());

    run_scripts_scan(app_state, request, cx);
}

/// Re-scans, in the background, only the scripts root that owns `path`, for
/// example after a change there, to pick up what the in-memory edit cannot
/// know (files changed outside DBFlux, a first scan the change superseded).
pub fn rescan_script_root_in_background(
    app_state: &Entity<AppStateEntity>,
    path: &std::path::Path,
    cx: &mut App,
) {
    let request = app_state
        .read(cx)
        .scripts_directory()
        .and_then(|directory| directory.scan_request_for(path));

    run_scripts_scan(app_state, request, cx);
}

fn run_scripts_scan(
    app_state: &Entity<AppStateEntity>,
    request: Option<dbflux_core::ScriptsScanRequest>,
    cx: &mut App,
) {
    let Some(request) = request else {
        return;
    };

    let scan = cx.background_executor().spawn(async move { request.run() });
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let scan = scan.await;

        app_state.update(cx, |state, cx| {
            if let Some(directory) = state.scripts_directory_mut() {
                directory.adopt_full_scan(scan);
            }
            cx.emit(AppStateChanged);
        });
    })
    .detach();
}

impl std::ops::Deref for AppStateEntity {
    type Target = AppState;

    fn deref(&self) -> &AppState {
        &self.inner
    }
}

impl std::ops::DerefMut for AppStateEntity {
    fn deref_mut(&mut self) -> &mut AppState {
        &mut self.inner
    }
}

// ============================================================================
// EventEmitter implementations — GPUI-coupled, must travel with the type
// ============================================================================

impl AppStateEntity {
    /// The sign-in dialog of `profile_id` was dismissed: nothing that waits
    /// behind it goes on.
    pub fn dismiss_sign_in_dialog(&mut self, profile_id: Uuid) {
        self.dismiss_machine_sign_in(profile_id);
        self.cancel_running_connect_tasks_for_profile(profile_id);
        if let Some(task_id) = self.form_test_sign_ins.remove(&profile_id) {
            self.cancel_task(task_id);
        }
    }

    /// Records the machine test behind the sign-in dialog of `profile_id`.
    pub fn await_form_test_sign_in(&mut self, profile_id: Uuid, task_id: dbflux_core::TaskId) {
        self.form_test_sign_ins.insert(profile_id, task_id);
    }
}

impl EventEmitter<AppStateChanged> for AppStateEntity {}
impl EventEmitter<AuthProfileCreated> for AppStateEntity {}
impl EventEmitter<MachineProfilesChanged> for AppStateEntity {}
impl EventEmitter<MachineSignInRequested> for AppStateEntity {}
impl EventEmitter<ObjectTreeEvent> for AppStateEntity {}
impl EventEmitter<UserErrorReported> for AppStateEntity {}
impl EventEmitter<OpenAuditRequested> for AppStateEntity {}
impl EventEmitter<OpenDiagnosticsRequested> for AppStateEntity {}
impl EventEmitter<crate::updates::UpdateDialogRequested> for AppStateEntity {}

#[cfg(feature = "mcp")]
impl EventEmitter<McpRuntimeEventRaised> for AppStateEntity {}

// ============================================================================
// AppStateGlobal — GPUI global wrapper for the AppStateEntity
// ============================================================================

/// GPUI global that holds the `AppStateEntity` handle so that `report_error`
/// can reach it without requiring callers to pass the entity explicitly.
///
/// Registered in workspace startup via `cx.set_global(AppStateGlobal { entity })`.
pub struct AppStateGlobal {
    pub entity: Entity<AppStateEntity>,
}

impl Global for AppStateGlobal {}

#[cfg(test)]
mod tests {
    use super::*;

    fn diagnostic(row_id: &str, row_name: Option<&str>, message: &str) -> HookLoadDiagnostic {
        HookLoadDiagnostic {
            row_id: row_id.to_string(),
            row_name: row_name.map(str::to_string),
            message: message.to_string(),
        }
    }

    fn scripts_diagnostic(message: &str) -> ScriptsDirectoryDiagnostic {
        ScriptsDirectoryDiagnostic {
            message: message.to_string(),
        }
    }

    #[test]
    fn draining_no_hook_load_diagnostics_emits_no_errors() {
        let mut diagnostics = Vec::new();

        let errors = drain_hook_load_diagnostics(&mut diagnostics);

        assert!(errors.is_empty());
        assert!(diagnostics.is_empty());
    }

    #[test]
    fn draining_hook_load_diagnostics_reports_repairable_safe_context_once() {
        let secret_payload = r#"{\"token\":\"do-not-expose\"}"#;
        let mut diagnostics = vec![diagnostic(
            "legacy-row-42",
            Some("Nightly backup"),
            secret_payload,
        )];

        let errors = drain_hook_load_diagnostics(&mut diagnostics);

        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].kind, crate::user_error::ErrorKind::Config);
        let expected_summary = dbflux_i18n::t!(
            "diagnostics.hook_load.repair_summary_named",
            row_name = "Nightly backup",
            row_id = "legacy-row-42"
        );
        let expected_action = dbflux_i18n::t!("diagnostics.hook_load.repair_action");

        assert_eq!(errors[0].summary, expected_summary);
        assert_eq!(
            errors[0].suggested_action.as_deref(),
            Some(expected_action.as_str())
        );
        assert!(!errors[0].summary.contains(secret_payload));
        assert!(
            !errors[0]
                .suggested_action
                .as_deref()
                .unwrap_or_default()
                .contains(secret_payload)
        );
        assert!(diagnostics.is_empty());

        assert!(drain_hook_load_diagnostics(&mut diagnostics).is_empty());
    }

    #[test]
    fn draining_hook_load_diagnostic_without_name_keeps_row_id_context() {
        let mut diagnostics = vec![diagnostic("legacy-row-43", None, "invalid payload")];

        let errors = drain_hook_load_diagnostics(&mut diagnostics);

        assert_eq!(errors.len(), 1);
        assert_eq!(
            errors[0].summary,
            dbflux_i18n::t!(
                "diagnostics.hook_load.repair_summary_unnamed",
                row_id = "legacy-row-43"
            )
        );
        assert!(diagnostics.is_empty());
    }

    #[test]
    fn draining_no_scripts_directory_diagnostics_emits_no_errors() {
        let mut diagnostics = Vec::new();

        let errors = drain_scripts_directory_diagnostics(&mut diagnostics);

        assert!(errors.is_empty());
        assert!(diagnostics.is_empty());
    }

    #[test]
    fn draining_scripts_directory_diagnostic_reports_degradation_once() {
        let secret_path = "/home/someone/private-dir/dbflux/scripts";
        let mut diagnostics = vec![scripts_diagnostic(secret_path)];

        let errors = drain_scripts_directory_diagnostics(&mut diagnostics);

        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].kind, crate::user_error::ErrorKind::Config);
        let expected_summary = dbflux_i18n::t!("diagnostics.scripts_directory.summary");
        let expected_action = dbflux_i18n::t!("diagnostics.scripts_directory.action");

        assert_eq!(errors[0].summary, expected_summary);
        assert_eq!(
            errors[0].suggested_action.as_deref(),
            Some(expected_action.as_str())
        );
        assert!(!errors[0].summary.contains(secret_path));
        assert!(
            !errors[0]
                .suggested_action
                .as_deref()
                .unwrap_or_default()
                .contains(secret_path)
        );
        assert!(diagnostics.is_empty());

        assert!(drain_scripts_directory_diagnostics(&mut diagnostics).is_empty());
    }
}

#[cfg(test)]
mod vim_setting_tests {
    use super::{AppStateChanged, AppStateEntity, publish_vim_setting};
    use dbflux_components::vim::vim_enabled;
    use dbflux_storage::bootstrap::StorageRuntime;
    use gpui::{AppContext as _, TestAppContext};

    /// The global starts from the saved setting and follows every later
    /// save, which is how editors outside the code editor learn about it.
    #[gpui::test]
    fn the_vim_setting_is_published_and_followed(cx: &mut TestAppContext) {
        let _keymap_state = crate::keymap::keymap_state_test_guard();
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup")
            })
        });

        cx.update(|cx| publish_vim_setting(&app_state, cx));
        assert!(!cx.update(|cx| vim_enabled(cx)));

        let set = |enabled: bool, cx: &mut TestAppContext| {
            cx.update(|cx| {
                app_state.update(cx, |state, cx| {
                    let mut settings = state.general_settings().clone();
                    settings.vim_mode = enabled;
                    state.update_general_settings(settings);
                    cx.emit(AppStateChanged);
                });
            });
            cx.run_until_parked();
        };

        set(true, cx);
        assert!(cx.update(|cx| vim_enabled(cx)));

        set(false, cx);
        assert!(!cx.update(|cx| vim_enabled(cx)));
    }

    /// A saved leader moves the leader bindings at once, and a stored value
    /// that is not one key falls back to Space.
    #[gpui::test]
    fn the_vim_leader_is_published_to_the_keymap(cx: &mut TestAppContext) {
        let _keymap_state = crate::keymap::keymap_state_test_guard();
        use crate::keymap::{default_vim_leader, init_keymap, set_vim_leader, vim_leader};
        use dbflux_app::keymap::{KeyChord, Modifiers};

        cx.update(init_keymap);
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup")
            })
        });

        cx.update(|cx| publish_vim_setting(&app_state, cx));
        assert_eq!(vim_leader(), default_vim_leader());

        let set = |leader: &str, cx: &mut TestAppContext| {
            cx.update(|cx| {
                app_state.update(cx, |state, cx| {
                    let mut settings = state.general_settings().clone();
                    settings.vim_leader = leader.to_string();
                    state.update_general_settings(settings);
                    cx.emit(AppStateChanged);
                });
            });
            cx.run_until_parked();
        };

        set(",", cx);
        assert_eq!(vim_leader(), KeyChord::new(",", Modifiers::none()));

        set("ctrl+k g", cx);
        assert_eq!(vim_leader(), default_vim_leader());

        cx.update(|cx| set_vim_leader(default_vim_leader(), cx));
    }
}

#[cfg(test)]
mod font_setting_tests {
    use super::{AppStateChanged, AppStateEntity, publish_font_settings};
    use dbflux_components::fonts::{self, FontSettings};
    use dbflux_components::typography::AppFonts;
    use dbflux_storage::bootstrap::StorageRuntime;
    use gpui::{AppContext as _, SharedString, TestAppContext, px};
    use gpui_component::theme::Theme;

    /// The font global starts from the saved settings and follows every
    /// later save, and the theme carries the new fonts.
    #[gpui::test]
    fn font_settings_are_published_and_reach_the_theme(cx: &mut TestAppContext) {
        cx.update(dbflux_components::theme::init);
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup")
            })
        });

        cx.update(|cx| publish_font_settings(&app_state, cx));
        assert_eq!(cx.update(|cx| fonts::current(cx)), FontSettings::default());

        cx.update(|cx| {
            app_state.update(cx, |state, cx| {
                let mut settings = state.general_settings().clone();
                settings.ui_font_size = 15.6;
                settings.editor_font_family = Some(AppFonts::INTERFACE.to_string());
                settings.editor_font_size = 18.0;
                settings.grid_font_size = 99.0;
                state.update_general_settings(settings);
                cx.emit(AppStateChanged);
            });
        });
        cx.run_until_parked();

        cx.update(|cx| {
            let current = fonts::current(cx);
            assert_eq!(current.ui_size, 15.6);
            assert_eq!(
                current.editor_family,
                SharedString::from(AppFonts::INTERFACE)
            );
            assert_eq!(current.grid_family, SharedString::from(AppFonts::INTERFACE));
            assert_eq!(current.grid_size, 32.0);

            let theme = Theme::global(cx);
            assert_eq!(theme.font_size, px(16.0 * 15.6 / 13.0));
            assert_eq!(
                theme.mono_font_family,
                SharedString::from(AppFonts::INTERFACE)
            );
            assert_eq!(theme.mono_font_size, px(18.0));
            assert_eq!(theme.dark_theme.font_size, Some(16.0 * 15.6 / 13.0));
            assert_eq!(theme.light_theme.mono_font_size, Some(18.0));
        });
    }

    /// The saved choices are kept, so the pass that runs once the platform
    /// installs its system fonts resolves them again. Without them the
    /// resolution could not tell a chosen family that was missing apart from
    /// the bundled face it fell back to, and a system family the user picked
    /// would stay dropped for the session.
    #[gpui::test]
    fn the_saved_font_choices_are_kept_for_the_late_resolution(cx: &mut TestAppContext) {
        cx.update(dbflux_components::theme::init);
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup")
            })
        });

        cx.update(|cx| publish_font_settings(&app_state, cx));
        let saved = cx.update(|cx| {
            app_state.update(cx, |state, cx| {
                let mut settings = state.general_settings().clone();
                settings.ui_font_family = Some("Missing Sans".to_string());
                state.update_general_settings(settings.clone());
                cx.emit(AppStateChanged);
                settings
            })
        });
        cx.run_until_parked();

        cx.update(|cx| {
            assert_eq!(
                fonts::current(cx).ui_family,
                SharedString::from(AppFonts::INTERFACE),
                "a family the text system does not have falls back for now"
            );
            assert_eq!(
                cx.global::<fonts::FontSettingsGlobal>().choices(),
                Some(&dbflux_components::font_settings::choices(&saved))
            );
        });
    }
}

#[cfg(test)]
mod scrollbar_setting_tests {
    use super::{AppStateChanged, AppStateEntity, publish_scrollbar_setting, scrollbar_mode_for};
    use dbflux_core::{AppStyle, ScrollbarVisibility, ThemeSetting};
    use dbflux_storage::bootstrap::StorageRuntime;
    use gpui::{AppContext as _, TestAppContext};
    use gpui_component::scroll::ScrollbarMode;
    use gpui_component::theme::Theme;

    #[test]
    fn every_visibility_maps_to_its_scrollbar_mode() {
        assert_eq!(
            scrollbar_mode_for(ScrollbarVisibility::WhileScrolling),
            ScrollbarMode::Scrolling
        );
        assert_eq!(
            scrollbar_mode_for(ScrollbarVisibility::OnHover),
            ScrollbarMode::Hover
        );
        assert_eq!(
            scrollbar_mode_for(ScrollbarVisibility::Always),
            ScrollbarMode::Always
        );
    }

    /// The theme takes the saved visibility at startup, follows every later
    /// save, and keeps it when the theme is applied again.
    #[gpui::test]
    fn scrollbar_setting_is_published_and_survives_a_theme_change(cx: &mut TestAppContext) {
        cx.update(dbflux_components::theme::init);
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup")
            })
        });

        cx.update(|cx| publish_scrollbar_setting(&app_state, cx));
        assert_eq!(
            cx.update(|cx| Theme::global(cx).scrollbar_mode),
            ScrollbarMode::Scrolling
        );

        cx.update(|cx| {
            app_state.update(cx, |state, cx| {
                let mut settings = state.general_settings().clone();
                settings.scrollbar_visibility = ScrollbarVisibility::Always;
                state.update_general_settings(settings);
                cx.emit(AppStateChanged);
            });
        });
        cx.run_until_parked();
        assert_eq!(
            cx.update(|cx| Theme::global(cx).scrollbar_mode),
            ScrollbarMode::Always
        );

        cx.update(|cx| {
            dbflux_components::theme::apply_theme(ThemeSetting::Light, AppStyle::Default, None, cx)
        });
        assert_eq!(
            cx.update(|cx| Theme::global(cx).scrollbar_mode),
            ScrollbarMode::Always
        );
    }
}

#[cfg(test)]
mod accent_setting_tests {
    use super::{
        AppStateChanged, AppStateEntity, key_hint_settings_from_general, publish_accent_setting,
    };
    use dbflux_core::AccentColor;
    use dbflux_storage::bootstrap::StorageRuntime;
    use gpui::{AppContext as _, TestAppContext};
    use gpui_component::theme::Theme;

    /// The saved accent applies at startup, follows each save and returns to
    /// the palette accent when the override is cleared.
    #[gpui::test]
    fn the_accent_is_published_and_cleared_with_the_settings(cx: &mut TestAppContext) {
        cx.update(dbflux_components::theme::init);
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup")
            })
        });
        let primary =
            |cx: &mut TestAppContext| cx.update(|cx| Theme::global(cx).tokens.primary.color);
        let palette_accent = primary(cx);

        cx.update(|cx| publish_accent_setting(&app_state, cx));
        assert_eq!(primary(cx), palette_accent, "no override keeps the palette");

        let save = |cx: &mut TestAppContext, accent: Option<AccentColor>| {
            cx.update(|cx| {
                app_state.update(cx, |state, cx| {
                    let mut settings = state.general_settings().clone();
                    settings.accent_dark = accent;
                    state.update_general_settings(settings);
                    cx.emit(AppStateChanged);
                });
            });
            cx.run_until_parked();
        };

        save(cx, Some(AccentColor::from_rgb(0x2F7D6D))); // guardrail-allow: test accent value, not a UI color
        assert_ne!(primary(cx), palette_accent, "the saved accent applies");

        save(cx, None);
        assert_eq!(
            primary(cx),
            palette_accent,
            "Reset returns the palette accent"
        );
    }

    /// A stored accent equal to the palette's own hex is no override: the
    /// palette brand stays installed byte for byte.
    #[gpui::test]
    fn a_stored_palette_accent_installs_the_palette_brand(cx: &mut TestAppContext) {
        cx.update(dbflux_components::theme::init);
        let palette_fill = cx.update(|cx| Theme::global(cx).tokens.primary.color);
        let palette_ring = cx.update(|cx| Theme::global(cx).ring);
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                let mut state = AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup");
                let mut settings = state.general_settings().clone();
                settings.accent_dark = Some(dbflux_components::theme::palette_accent());
                state.update_general_settings(settings);
                state
            })
        });

        cx.update(|cx| publish_accent_setting(&app_state, cx));

        cx.update(|cx| {
            let theme = Theme::global(cx);
            assert_eq!(theme.tokens.primary.color, palette_fill);
            assert_eq!(theme.ring, palette_ring);
        });
    }

    /// An accent saved before startup applies as soon as it is published.
    #[gpui::test]
    fn a_saved_accent_applies_when_published(cx: &mut TestAppContext) {
        cx.update(dbflux_components::theme::init);
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                let mut state = AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup");
                let mut settings = state.general_settings().clone();
                settings.accent_dark = Some(AccentColor::from_rgb(0x2F7D6D)); // guardrail-allow: test accent value, not a UI color
                state.update_general_settings(settings);
                state
            })
        });
        let palette_accent = cx.update(|cx| Theme::global(cx).tokens.primary.color);

        cx.update(|cx| publish_accent_setting(&app_state, cx));

        assert_ne!(
            cx.update(|cx| Theme::global(cx).tokens.primary.color),
            palette_accent
        );
    }

    /// The default settings map to every bolt default except the leader:
    /// the default Vim leader is one stored key, so it parses to a keystroke
    /// instead of the bolt default's `None`.
    #[test]
    fn key_hint_settings_map_the_defaults_one_to_one() {
        let settings = dbflux_core::GeneralSettings::default();

        let mapped = key_hint_settings_from_general(&settings);

        assert!(mapped.enabled);
        assert_eq!(mapped.style, bolt::key_hints::KeyHintStyle::Island);
        assert_eq!(
            mapped.delay,
            std::time::Duration::from_millis(u64::from(
                dbflux_core::GeneralSettings::DEFAULT_KEY_HINTS_DELAY_MS
            ))
        );
        assert_eq!(mapped.order, bolt::key_hints::KeyHintOrder::Keymap);
        assert_eq!(mapped.scope, bolt::key_hints::KeyHintScope::LeaderOnly);
        assert_eq!(
            mapped.leader,
            gpui::Keystroke::parse("space").ok(),
            "the default Vim leader must parse into a leader keystroke"
        );
    }

    #[test]
    fn key_hint_settings_map_every_style_order_and_scope() {
        let styles = [
            (
                dbflux_core::KeyHintStyleSetting::Island,
                bolt::key_hints::KeyHintStyle::Island,
            ),
            (
                dbflux_core::KeyHintStyleSetting::Bar,
                bolt::key_hints::KeyHintStyle::Bar,
            ),
            (
                dbflux_core::KeyHintStyleSetting::Corner,
                bolt::key_hints::KeyHintStyle::Corner,
            ),
        ];
        let orders = [
            (
                dbflux_core::KeyHintOrderSetting::Keymap,
                bolt::key_hints::KeyHintOrder::Keymap,
            ),
            (
                dbflux_core::KeyHintOrderSetting::Alphabetical,
                bolt::key_hints::KeyHintOrder::Alphabetical,
            ),
        ];
        let scopes = [
            (
                dbflux_core::KeyHintScopeSetting::LeaderOnly,
                bolt::key_hints::KeyHintScope::LeaderOnly,
            ),
            (
                dbflux_core::KeyHintScopeSetting::AnyPending,
                bolt::key_hints::KeyHintScope::AnyPending,
            ),
        ];

        for (product, bolt) in styles {
            let settings = dbflux_core::GeneralSettings {
                key_hints_style: product,
                ..Default::default()
            };
            assert_eq!(key_hint_settings_from_general(&settings).style, bolt);
        }

        for (product, bolt) in orders {
            let settings = dbflux_core::GeneralSettings {
                key_hints_order: product,
                ..Default::default()
            };
            assert_eq!(key_hint_settings_from_general(&settings).order, bolt);
        }

        for (product, bolt) in scopes {
            let settings = dbflux_core::GeneralSettings {
                key_hints_scope: product,
                ..Default::default()
            };
            assert_eq!(key_hint_settings_from_general(&settings).scope, bolt);
        }
    }

    #[test]
    fn key_hint_settings_map_the_enabled_flag_and_the_delay() {
        let mut settings = dbflux_core::GeneralSettings {
            key_hints_enabled: false,
            key_hints_delay_ms: 0,
            ..Default::default()
        };

        let mapped = key_hint_settings_from_general(&settings);
        assert!(!mapped.enabled);
        assert_eq!(mapped.delay, std::time::Duration::ZERO);

        settings.key_hints_enabled = true;
        settings.key_hints_delay_ms = 2000;
        let mapped = key_hint_settings_from_general(&settings);
        assert!(mapped.enabled);
        assert_eq!(mapped.delay, std::time::Duration::from_millis(2000));
    }

    #[test]
    fn key_hint_settings_parse_the_leader_and_drop_an_invalid_one() {
        for leader in ["space", ",", "backspace"] {
            let settings = dbflux_core::GeneralSettings {
                vim_leader: leader.to_string(),
                ..Default::default()
            };

            assert_eq!(
                key_hint_settings_from_general(&settings).leader,
                bolt::key_hints::parse_keystroke(leader).ok(),
                "`{leader}` must parse into the leader keystroke"
            );
        }

        for leader in ["", "ctrl+k g"] {
            let settings = dbflux_core::GeneralSettings {
                vim_leader: leader.to_string(),
                ..Default::default()
            };

            assert_eq!(
                key_hint_settings_from_general(&settings).leader,
                gpui::Keystroke::parse("space").ok(),
                "`{leader}` is not one key, so the keymap binds the default leader and the hint follows it"
            );
        }
    }
}
