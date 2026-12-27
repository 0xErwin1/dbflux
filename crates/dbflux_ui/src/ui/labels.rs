//! Translation helpers shared across `dbflux_ui` shell chrome.
//!
//! These wrap [`dbflux_i18n::t!`] calls that need named arguments, plural
//! selection, or an exhaustive match so render code can build the label
//! once instead of repeating the substitution inline on every render pass.

use dbflux_core::{ConnectionProfile, HookPhase, ShutdownPhase, TaskKind, TaskSnapshot};

/// Formats the "N running" status-bar label for the current task count.
pub(crate) fn tasks_running_label(count: usize) -> String {
    if count == 1 {
        dbflux_i18n::t!("status_bar.tasks_running.one")
    } else {
        dbflux_i18n::t!("status_bar.tasks_running.many", count = count)
    }
}

/// "N background tasks", the idle label of the status bar's tasks segment.
pub(crate) fn background_tasks_label(count: usize) -> String {
    if count == 1 {
        dbflux_i18n::t!("status_bar.background_tasks.one")
    } else {
        dbflux_i18n::t!("status_bar.background_tasks.many", count = count)
    }
}

/// "N cancelling", the status bar chip and tasks panel badge for tasks that
/// were asked to stop and have not confirmed it.
pub(crate) fn tasks_cancelling_label(count: usize) -> String {
    dbflux_i18n::t!("status_bar.tasks_cancelling", count = count)
}

/// The translated name of a task kind ("Query", "Test connection").
pub(crate) fn task_kind_label(kind: TaskKind) -> String {
    match kind {
        TaskKind::Query => dbflux_i18n::t!("tasks_panel.kind.query"),
        TaskKind::Connect => dbflux_i18n::t!("tasks_panel.kind.connect"),
        TaskKind::Disconnect => dbflux_i18n::t!("tasks_panel.kind.disconnect"),
        TaskKind::Hook { phase } => match phase {
            HookPhase::PreConnect => dbflux_i18n::t!("tasks_panel.kind.hook_pre_connect"),
            HookPhase::PostConnect => dbflux_i18n::t!("tasks_panel.kind.hook_post_connect"),
            HookPhase::PreDisconnect => dbflux_i18n::t!("tasks_panel.kind.hook_pre_disconnect"),
            HookPhase::PostDisconnect => dbflux_i18n::t!("tasks_panel.kind.hook_post_disconnect"),
        },
        TaskKind::SwitchDatabase => dbflux_i18n::t!("tasks_panel.kind.switch_database"),
        TaskKind::LoadSchema => dbflux_i18n::t!("tasks_panel.kind.load_schema"),
        TaskKind::SchemaRefresh => dbflux_i18n::t!("tasks_panel.kind.schema_refresh"),
        TaskKind::SchemaDrop => dbflux_i18n::t!("tasks_panel.kind.schema_drop"),
        TaskKind::Export => dbflux_i18n::t!("tasks_panel.kind.export"),
        TaskKind::Import => dbflux_i18n::t!("tasks_panel.kind.import"),
        TaskKind::Migrate => dbflux_i18n::t!("tasks_panel.kind.migrate"),
        TaskKind::KeyScan => dbflux_i18n::t!("tasks_panel.kind.key_scan"),
        TaskKind::KeyGet => dbflux_i18n::t!("tasks_panel.kind.key_get"),
        TaskKind::KeyMutation => dbflux_i18n::t!("tasks_panel.kind.key_mutation"),
        TaskKind::DumpAnalysis => dbflux_i18n::t!("tasks_panel.kind.dump_analysis"),
        TaskKind::TestConnection => dbflux_i18n::t!("tasks_panel.kind.test_connection"),
        TaskKind::McpTool => dbflux_i18n::t!("tasks_panel.kind.mcp"),
    }
}

/// The two halves of a task's "target · kind" title.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskHeadline {
    pub target: String,
    pub kind: String,
}

/// Name of the connection profile a task runs for, when it has one the
/// profile list still holds.
pub(crate) fn task_profile_name(
    profiles: &[ConnectionProfile],
    task: &TaskSnapshot,
) -> Option<String> {
    let profile_id = task
        .target
        .as_ref()
        .map(|target| target.profile_id)
        .or(task.profile_id);

    profile_id
        .and_then(|profile_id| profiles.iter().find(|profile| profile.id == profile_id))
        .map(|profile| profile.name.clone())
        .or_else(|| task.target_label.clone())
}

/// "target · kind" for a task whose profile is `profile_name`; `None` without
/// one, so the caller keeps the task's description.
///
/// A drop already carries the object in its description ("DROP TABLE
/// users"), and a database switch or schema load names its database. An MCP
/// tool call is named after the tool the agent called ("MCP · select_data"),
/// which its description holds.
pub(crate) fn task_headline(
    task: &TaskSnapshot,
    profile_name: Option<&str>,
) -> Option<TaskHeadline> {
    let target = profile_name?.to_string();
    let database = task
        .target
        .as_ref()
        .and_then(|target| target.database.as_deref());

    let kind = match (task.kind, database) {
        (TaskKind::SchemaDrop | TaskKind::McpTool, _) => task.description.clone(),
        (TaskKind::SwitchDatabase | TaskKind::LoadSchema, Some(database)) => {
            dbflux_i18n::t!(
                "tasks_panel.kind_with_database",
                kind = task_kind_label(task.kind),
                database = database
            )
        }
        (kind, _) => task_kind_label(kind),
    };

    Some(TaskHeadline { target, kind })
}

/// "N approvals", the status bar's pending MCP approvals segment.
pub(crate) fn approvals_label(count: usize) -> String {
    if count == 1 {
        dbflux_i18n::t!("status_bar.approvals.one")
    } else {
        dbflux_i18n::t!("status_bar.approvals.many", count = count)
    }
}

/// Formats the shutdown overlay message for the given phase.
///
/// `NotStarted` has no visible message — the overlay only renders while
/// `ShutdownPhase::is_active()` is true — so it resolves to an empty string
/// like the phase it mirrors.
pub(crate) fn shutdown_phase_label(phase: ShutdownPhase) -> String {
    match phase {
        ShutdownPhase::NotStarted => String::new(),
        ShutdownPhase::SignalSent => dbflux_i18n::t!("shutdown.signal_sent"),
        ShutdownPhase::CancellingTasks => dbflux_i18n::t!("shutdown.cancelling_tasks"),
        ShutdownPhase::ClosingConnections => dbflux_i18n::t!("shutdown.closing_connections"),
        ShutdownPhase::FlushingLogs => dbflux_i18n::t!("shutdown.flushing_logs"),
        ShutdownPhase::Complete => dbflux_i18n::t!("shutdown.complete"),
        ShutdownPhase::Failed => dbflux_i18n::t!("shutdown.failed"),
    }
}

/// Formats the confirmation prompt for deleting several selected items.
pub(crate) fn workspace_delete_selected_message(count: usize) -> String {
    dbflux_i18n::t!("workspace.confirm.delete_selected", count = count)
}

/// Formats the confirmation prompt for a DDL drop, falling back to a
/// generic object-type label when the sidebar didn't supply one.
pub(crate) fn workspace_drop_object_message(object_type: Option<&str>, name: &str) -> String {
    let object_type = object_type
        .map(str::to_string)
        .unwrap_or_else(|| dbflux_i18n::t!("workspace.default_object_type"));

    dbflux_i18n::t!(
        "workspace.confirm.drop_object",
        object_type = object_type,
        name = name
    )
}

/// Formats the confirmation prompt for deleting a sidebar folder.
pub(crate) fn workspace_delete_folder_message(name: &str) -> String {
    dbflux_i18n::t!("workspace.confirm.delete_folder", name = name)
}

/// Formats the confirmation prompt for deleting a connection.
pub(crate) fn workspace_delete_connection_message(name: &str) -> String {
    dbflux_i18n::t!("workspace.confirm.delete_connection", name = name)
}

/// Formats the login modal's "Sign in with X to open Y" prompt.
pub(crate) fn login_sign_in_prompt(provider_name: &str, profile_name: &str) -> String {
    dbflux_i18n::t!(
        "login.body.sign_in_prompt",
        provider = provider_name,
        profile = profile_name
    )
}

pub(crate) fn login_machine_sign_in_prompt(
    provider_name: &str,
    profile_name: &str,
    machine_name: &str,
) -> String {
    dbflux_i18n::t!(
        "login.body.sign_in_prompt_machine",
        provider = provider_name,
        profile = profile_name,
        machine = machine_name
    )
}

/// Formats the "1:04 / 5:00" counter next to the sign-in progress bar.
pub(crate) fn login_progress_label(elapsed_secs: u64, total_secs: u64) -> String {
    let clock = |seconds: u64| format!("{}:{:02}", seconds / 60, seconds % 60);
    format!("{} / {}", clock(elapsed_secs), clock(total_secs))
}

/// The device code carried by an OAuth device-flow verification URL
/// (`...?user_code=KQXR-TWPB`), which the browser asks the user to confirm.
pub(crate) fn login_user_code(verification_url: &str) -> Option<String> {
    let (_, query) = verification_url.split_once('?')?;

    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(key, _)| *key == "user_code")
        .map(|(_, value)| value.to_string())
        .filter(|code| !code.is_empty())
}

/// Formats the fallback message shown when the login browser could not be launched.
pub(crate) fn login_browser_open_failed_message(
    error: impl std::fmt::Display,
    fallback_error: impl std::fmt::Display,
) -> String {
    dbflux_i18n::t!(
        "login.body.browser_open_failed",
        error = error,
        fallback_error = fallback_error
    )
}

/// Formats the error shown when a saved chart fails source validation on open.
pub(crate) fn charts_cannot_open_chart_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.cannot_open_chart", error = error)
}

/// Formats the error shown when a dashboard import parse/build step fails.
pub(crate) fn charts_import_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.import_failed", error = error)
}

/// Formats the error shown when an imported chart fails to persist.
pub(crate) fn charts_persist_import_chart_failed_message(name: &str) -> String {
    dbflux_i18n::t!("charts.error.persist_import_chart_failed", name = name)
}

/// Formats the error shown when an imported dashboard fails to persist.
pub(crate) fn charts_persist_import_dashboard_failed_message(name: &str) -> String {
    dbflux_i18n::t!("charts.error.persist_import_dashboard_failed", name = name)
}

/// Formats the error shown when a dashboard's charts/panels fail to save.
pub(crate) fn charts_save_dashboard_failed_message(name: &str, message: &str) -> String {
    dbflux_i18n::t!(
        "charts.error.save_dashboard_failed",
        name = name,
        message = message
    )
}

/// Formats the toast shown after a successful dashboard import.
pub(crate) fn charts_import_success_message(count: usize) -> String {
    dbflux_i18n::t!("charts.toast.import_success", count = count)
}

/// Formats the error shown when a remote dashboard fails to parse.
pub(crate) fn charts_remote_parse_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.remote_parse_failed", error = error)
}

/// Formats the error shown when creating a dashboard fails.
pub(crate) fn charts_create_dashboard_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.create_dashboard_failed", error = error)
}

/// Formats the error shown when deleting a dashboard fails.
pub(crate) fn charts_delete_dashboard_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.delete_dashboard_failed", error = error)
}

/// Formats the error shown when duplicating a dashboard fails.
pub(crate) fn charts_duplicate_dashboard_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.duplicate_dashboard_failed", error = error)
}

/// Formats the error shown when renaming a dashboard or saved chart fails.
pub(crate) fn charts_rename_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.rename_failed", error = error)
}

/// Formats the error shown when deleting a saved chart fails.
pub(crate) fn charts_delete_chart_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.delete_chart_failed", error = error)
}

/// Formats the error shown when duplicating a saved chart fails.
pub(crate) fn charts_duplicate_chart_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.duplicate_chart_failed", error = error)
}

/// Formats the error shown when loading metric namespaces fails.
pub(crate) fn charts_load_namespaces_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.load_namespaces_failed", error = error)
}

/// Formats the background-task label shown while loading metrics for a namespace.
pub(crate) fn charts_loading_metrics_label(namespace: &str) -> String {
    dbflux_i18n::t!("charts.status.loading_metrics", namespace = namespace)
}

/// Formats the error shown when loading metrics for a namespace fails.
pub(crate) fn charts_load_metrics_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.load_metrics_failed", error = error)
}

/// Formats the error shown when a query-backed chart fails to persist for a new panel.
pub(crate) fn charts_persist_chart_for_panel_failed_message(name: &str) -> String {
    dbflux_i18n::t!("charts.error.persist_chart_for_panel_failed", name = name)
}

/// Formats the error shown when adding a panel to a dashboard fails.
pub(crate) fn charts_add_panel_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.add_panel_failed", error = error)
}

/// Formats the error shown when a metric-backed chart fails to persist for a new panel.
pub(crate) fn charts_persist_metric_chart_for_panel_failed_message(name: &str) -> String {
    dbflux_i18n::t!(
        "charts.error.persist_metric_chart_for_panel_failed",
        name = name
    )
}

/// Formats the toast shown when a panel for the same metric already exists.
pub(crate) fn charts_panel_already_exists_message(namespace: &str, metric: &str) -> String {
    dbflux_i18n::t!(
        "charts.toast.panel_already_exists",
        namespace = namespace,
        metric = metric
    )
}

/// Formats the error shown when adding several panels to a dashboard fails.
pub(crate) fn charts_add_panels_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("charts.error.add_panels_failed", error = error)
}

/// Formats the toast shown when the driver has no Instance Overview dashboard.
pub(crate) fn charts_instance_overview_no_dashboard_message() -> String {
    dbflux_i18n::t!("charts.instance_overview.toast.no_dashboard_defined")
}

/// Formats the toast shown after cloning a read-only overview into an editable dashboard.
pub(crate) fn charts_instance_overview_created_editable_message() -> String {
    dbflux_i18n::t!("charts.instance_overview.toast.created_editable")
}

/// Formats the persisted display name for a dashboard cloned from a read-only
/// Instance Overview into an editable copy.
pub(crate) fn charts_instance_overview_editable_name(source_title: &str) -> String {
    dbflux_i18n::t!(
        "charts.instance_overview.editable_name",
        name = source_title
    )
}

/// Formats the error shown when cloning an overview into an editable dashboard fails.
pub(crate) fn charts_instance_overview_create_editable_failed_message(
    error: impl std::fmt::Display,
) -> String {
    dbflux_i18n::t!(
        "charts.instance_overview.error.create_editable_failed",
        error = error
    )
}

/// Formats the "Connection Manager" window title.
pub(crate) fn connections_manager_window_title() -> String {
    dbflux_i18n::t!("connections.window.manager_title")
}

/// Formats the "Edit Connection" window title.
pub(crate) fn connections_edit_window_title() -> String {
    dbflux_i18n::t!("connections.window.edit_title")
}

/// Formats the "Disconnecting from X..." toast shown while tearing down a connection.
pub(crate) fn connections_disconnecting_message(name: &str) -> String {
    dbflux_i18n::t!("connections.toast.disconnecting", name = name)
}

/// Formats the "No active connection" warning toast for schema refresh.
pub(crate) fn connections_no_active_connection_message() -> String {
    dbflux_i18n::t!("connections.toast.no_active_connection")
}

/// Formats the "Refreshing schema..." toast shown while a schema reload is in flight.
pub(crate) fn connections_refreshing_schema_message() -> String {
    dbflux_i18n::t!("connections.toast.refreshing_schema")
}

/// Formats the error shown when a schema refresh fails.
pub(crate) fn connections_refresh_schema_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("connections.error.refresh_schema_failed", error = error)
}

/// Formats the "Open Script" file dialog title.
pub(crate) fn scripts_open_dialog_title() -> String {
    dbflux_i18n::t!("scripts.dialog.title")
}

/// Formats the SQL file-dialog filter label.
pub(crate) fn scripts_filter_sql_label() -> String {
    dbflux_i18n::t!("scripts.dialog.filter.sql")
}

/// Formats the MongoDB JavaScript file-dialog filter label.
pub(crate) fn scripts_filter_javascript_mongodb_label() -> String {
    dbflux_i18n::t!("scripts.dialog.filter.javascript_mongodb")
}

/// Formats the Redis file-dialog filter label.
pub(crate) fn scripts_filter_redis_label() -> String {
    dbflux_i18n::t!("scripts.dialog.filter.redis")
}

/// Formats the CSV and TSV file-dialog filter label.
pub(crate) fn scripts_filter_delimited_label() -> String {
    dbflux_i18n::t!("scripts.dialog.filter.delimited")
}

/// Formats the spreadsheet (xlsx, xlsm, xls, ods) file-dialog filter label.
pub(crate) fn scripts_filter_spreadsheet_label() -> String {
    dbflux_i18n::t!("scripts.dialog.filter.spreadsheet")
}

/// Formats the "All Files" file-dialog filter label.
pub(crate) fn scripts_filter_all_files_label() -> String {
    dbflux_i18n::t!("scripts.dialog.filter.all_files")
}

/// Formats the error shown when reading a script file from disk fails.
pub(crate) fn scripts_read_file_failed_message(
    path: impl std::fmt::Display,
    error: impl std::fmt::Display,
) -> String {
    dbflux_i18n::t!(
        "scripts.error.read_file_failed",
        path = path.to_string(),
        error = error
    )
}

/// Formats the "Analyze database dump…" file dialog title.
pub(crate) fn dump_analysis_dialog_title() -> String {
    dbflux_i18n::t!("dump_analysis.dialog.title")
}

/// Formats the dump-files file-dialog filter label.
pub(crate) fn dump_analysis_filter_dumps_label() -> String {
    dbflux_i18n::t!("dump_analysis.dialog.filter.dumps")
}

/// Formats the "All Files" file-dialog filter label for the dump-analysis dialog.
pub(crate) fn dump_analysis_filter_all_files_label() -> String {
    dbflux_i18n::t!("dump_analysis.dialog.filter.all_files")
}

/// Formats the error shown when the native file picker is unavailable.
pub(crate) fn dump_analysis_no_dialog_message() -> String {
    dbflux_i18n::t!("dump_analysis.error.no_dialog")
}

/// Formats the error shown when no registered driver can analyze a file
/// with the given extension.
pub(crate) fn dump_analysis_unsupported_extension_message(extension: &str) -> String {
    dbflux_i18n::t!(
        "dump_analysis.error.unsupported_extension",
        extension = extension
    )
}

/// Selects which registered dump analyzer to use for a picked file, given
/// the analyzers' `(display_name, file_extensions)` pairs already sorted by
/// display name, and the file's extension (without the leading dot).
///
/// Returns the index of the first analyzer whose extensions contain a
/// case-insensitive match, plus whether more than one analyzer matched
/// (in which case the caller should note which one was chosen). Returns
/// `None` when no analyzer supports the extension.
pub(crate) fn select_dump_analyzer(
    analyzers: &[(&str, &[&str])],
    extension: &str,
) -> Option<(usize, bool)> {
    let mut matches = analyzers.iter().enumerate().filter(|(_, (_, extensions))| {
        extensions
            .iter()
            .any(|candidate| candidate.eq_ignore_ascii_case(extension))
    });

    let first = matches.next()?;
    let multiple_matched = matches.next().is_some();

    Some((first.0, multiple_matched))
}

/// Formats the "MCP governance state persisted" toast.
pub(crate) fn audit_mcp_governance_persisted_message() -> String {
    dbflux_i18n::t!("audit.toast.mcp_governance_persisted")
}

/// Formats the error shown when the audit viewer cannot open its repository.
pub(crate) fn audit_open_viewer_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("audit.error.open_viewer_failed", error = error)
}

/// Formats the error shown when persisting MCP governance state fails.
pub(crate) fn audit_persist_mcp_governance_failed_message(error: impl std::fmt::Display) -> String {
    dbflux_i18n::t!("audit.error.persist_mcp_governance_failed", error = error)
}

/// The document/resource kind behind a "No active connection for this X" toast.
///
/// Exhaustively matched by [`documents_no_active_connection_message`] so a new
/// variant without a matching catalog key fails to compile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoActiveConnectionKind {
    Table,
    Collection,
    EventSource,
    KeyValueDb,
    ObjectStorageAccount,
    Bucket,
    Object,
    SecretStore,
}

/// Formats the "No active connection for this X" toast for the given resource kind.
pub(crate) fn documents_no_active_connection_message(kind: NoActiveConnectionKind) -> String {
    match kind {
        NoActiveConnectionKind::Table => {
            dbflux_i18n::t!("documents.toast.no_active_connection_for.table")
        }
        NoActiveConnectionKind::Collection => {
            dbflux_i18n::t!("documents.toast.no_active_connection_for.collection")
        }
        NoActiveConnectionKind::EventSource => {
            dbflux_i18n::t!("documents.toast.no_active_connection_for.event_source")
        }
        NoActiveConnectionKind::KeyValueDb => {
            dbflux_i18n::t!("documents.toast.no_active_connection_for.key_value_db")
        }
        NoActiveConnectionKind::ObjectStorageAccount => {
            dbflux_i18n::t!("documents.toast.no_active_connection_for.object_storage_account")
        }
        NoActiveConnectionKind::Bucket => {
            dbflux_i18n::t!("documents.toast.no_active_connection_for.bucket")
        }
        NoActiveConnectionKind::Object => {
            dbflux_i18n::t!("documents.toast.no_active_connection_for.object")
        }
        NoActiveConnectionKind::SecretStore => {
            dbflux_i18n::t!("documents.toast.no_active_connection_for.secret_store")
        }
    }
}

/// Formats the default title used for a tab whose real name could not be resolved.
pub(crate) fn documents_default_title() -> String {
    dbflux_i18n::t!("documents.default_title")
}

/// Formats the default file name used for a freshly created query tab.
pub(crate) fn documents_new_query_name() -> String {
    dbflux_i18n::t!("documents.new_query_name")
}

/// Formats the "Opened schema diff" toast.
pub(crate) fn documents_schema_diff_opened_message() -> String {
    dbflux_i18n::t!("documents.toast.schema_diff_opened")
}

/// Formats the error shown when writing a new query tab's initial script content fails.
pub(crate) fn documents_write_initial_script_failed_message(
    error: impl std::fmt::Display,
) -> String {
    dbflux_i18n::t!("documents.error.write_initial_script_failed", error = error)
}

/// Formats the error shown when the workspace session manifest fails to save.
pub(crate) fn documents_save_session_failed_message() -> String {
    dbflux_i18n::t!("documents.error.save_session_failed")
}

/// Formats the fallback profile name used when opening the login modal manually
/// with no active connection to name it after.
pub(crate) fn settings_default_connection_name() -> String {
    dbflux_i18n::t!("settings.action.default_connection_name")
}

/// Formats the warning shown when the unsaved-changes dialog cannot save the
/// documents it listed, so their tabs stay open with the pending changes.
pub(crate) fn unsaved_changes_cannot_save_message(count: usize) -> String {
    if count == 1 {
        dbflux_i18n::t!("modals.unsaved_changes.cannot_save.one", count = count)
    } else {
        dbflux_i18n::t!("modals.unsaved_changes.cannot_save.many", count = count)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        NoActiveConnectionKind, TaskHeadline, audit_mcp_governance_persisted_message,
        audit_open_viewer_failed_message, audit_persist_mcp_governance_failed_message,
        charts_instance_overview_create_editable_failed_message,
        charts_instance_overview_created_editable_message, charts_instance_overview_editable_name,
        charts_instance_overview_no_dashboard_message, connections_disconnecting_message,
        connections_edit_window_title, connections_manager_window_title,
        connections_no_active_connection_message, connections_refresh_schema_failed_message,
        connections_refreshing_schema_message, documents_default_title, documents_new_query_name,
        documents_no_active_connection_message, documents_save_session_failed_message,
        documents_schema_diff_opened_message, documents_write_initial_script_failed_message,
        dump_analysis_dialog_title, dump_analysis_filter_all_files_label,
        dump_analysis_filter_dumps_label, dump_analysis_no_dialog_message,
        dump_analysis_unsupported_extension_message, scripts_filter_all_files_label,
        scripts_filter_delimited_label, scripts_filter_javascript_mongodb_label,
        scripts_filter_redis_label, scripts_filter_sql_label, scripts_open_dialog_title,
        scripts_read_file_failed_message, select_dump_analyzer, settings_default_connection_name,
        shutdown_phase_label, task_headline, task_kind_label, task_profile_name,
        tasks_running_label, unsaved_changes_cannot_save_message,
        workspace_delete_connection_message, workspace_delete_folder_message,
        workspace_delete_selected_message, workspace_drop_object_message,
    };
    use dbflux_core::{ShutdownPhase, TaskKind, TaskSnapshot};

    const WORKSPACE_CATALOG_KEYS: &[&str] = &[
        "workspace.background_tasks",
        "workspace.empty_documents",
        "workspace.empty_hint",
        "workspace.hint.new_query",
        "workspace.hint.command_palette",
        "workspace.hint.open",
        "workspace.hint.new_connection",
        "workspace.mcp_approvals",
        "workspace.event_streams",
        "workspace.action.delete",
        "workspace.action.drop",
        "workspace.action.delete_folder",
        "workspace.action.delete_connection",
        "workspace.action.cancel",
        "workspace.confirm.delete_selected",
        "workspace.confirm.drop_object",
        "workspace.confirm.delete_folder",
        "workspace.confirm.delete_connection",
        "workspace.default_object_type",
    ];

    const STATUS_BAR_AND_SHELL_CATALOG_KEYS: &[&str] = &[
        "status_bar.disconnected",
        "status_bar.tasks_label",
        "status_bar.tasks_running.one",
        "status_bar.tasks_running.many",
        "tasks_panel.empty",
        "tasks_panel.output_truncated",
        "tasks_panel.show_output",
        "tasks_panel.hide_output",
        "tasks_panel.collapse",
        "shutdown.signal_sent",
        "shutdown.cancelling_tasks",
        "shutdown.closing_connections",
        "shutdown.flushing_logs",
        "shutdown.complete",
        "shutdown.failed",
    ];

    #[test]
    fn workspace_keys_resolve_in_both_locales() {
        for locale in ["en", "es"] {
            for key in WORKSPACE_CATALOG_KEYS {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(
                    !value.is_empty(),
                    "key {key} resolved empty for locale {locale}"
                );
                assert_ne!(value, *key, "key {key} did not resolve for locale {locale}");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "key {key} fell back to the raw locale-qualified form for locale {locale}"
                );
            }
        }
    }

    #[test]
    fn status_bar_and_shell_keys_resolve_in_both_locales() {
        for locale in ["en", "es"] {
            for key in STATUS_BAR_AND_SHELL_CATALOG_KEYS {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(
                    !value.is_empty(),
                    "key {key} resolved empty for locale {locale}"
                );
                assert_ne!(value, *key, "key {key} did not resolve for locale {locale}");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "key {key} fell back to the raw locale-qualified form for locale {locale}"
                );
            }
        }
    }

    #[test]
    fn workspace_background_tasks_differs_between_locales() {
        let english = dbflux_i18n::t!("workspace.background_tasks", locale = "en");
        let spanish = dbflux_i18n::t!("workspace.background_tasks", locale = "es");

        assert_eq!(english, "Background Tasks");
        assert_eq!(spanish, "Tareas en segundo plano");
        assert_ne!(english, spanish);
    }

    #[test]
    fn tasks_running_label_uses_singular_and_plural_forms() {
        assert!(tasks_running_label(1).contains('1'));
        assert!(tasks_running_label(0).contains('0'));
        assert!(tasks_running_label(3).contains('3'));
        assert_ne!(tasks_running_label(1), tasks_running_label(3));
        assert_ne!(tasks_running_label(1), tasks_running_label(0));
    }

    #[test]
    fn shutdown_phase_label_is_exhaustive_and_not_started_is_empty() {
        assert_eq!(shutdown_phase_label(ShutdownPhase::NotStarted), "");

        for phase in [
            ShutdownPhase::SignalSent,
            ShutdownPhase::CancellingTasks,
            ShutdownPhase::ClosingConnections,
            ShutdownPhase::FlushingLogs,
            ShutdownPhase::Complete,
            ShutdownPhase::Failed,
        ] {
            assert!(
                !shutdown_phase_label(phase).is_empty(),
                "{phase:?} resolved to an empty message"
            );
        }
    }

    #[test]
    fn workspace_delete_selected_message_embeds_count() {
        let message = workspace_delete_selected_message(3);

        assert!(message.contains('3'));
    }

    #[test]
    fn workspace_drop_object_message_falls_back_to_default_object_type() {
        let with_type = workspace_drop_object_message(Some("Table"), "users");
        let without_type = workspace_drop_object_message(None, "users");

        assert!(with_type.contains("Table"));
        assert!(with_type.contains("users"));
        assert!(without_type.contains("users"));
        assert_ne!(with_type, without_type);
    }

    #[test]
    fn workspace_delete_folder_message_embeds_name() {
        let message = workspace_delete_folder_message("scratch");

        assert!(message.contains("scratch"));
    }

    #[test]
    fn workspace_delete_connection_message_embeds_name() {
        let message = workspace_delete_connection_message("prod-db");

        assert!(message.contains("prod-db"));
    }

    #[test]
    fn unsaved_changes_cannot_save_message_embeds_count_and_pluralizes() {
        let one = unsaved_changes_cannot_save_message(1);
        let many = unsaved_changes_cannot_save_message(4);

        assert!(!one.is_empty() && !many.is_empty());
        assert!(
            many.contains('4'),
            "the plural form must say how many documents are affected"
        );
        assert_ne!(one, many, "the singular and plural forms must differ");
    }

    const WORKSPACE_ACTIONS_CATALOG_KEYS: &[&str] = &[
        "connections.window.manager_title",
        "connections.window.edit_title",
        "connections.toast.disconnecting",
        "connections.toast.no_active_connection",
        "connections.toast.refreshing_schema",
        "connections.error.refresh_schema_failed",
        "scripts.dialog.title",
        "scripts.dialog.filter.sql",
        "scripts.dialog.filter.javascript_mongodb",
        "scripts.dialog.filter.redis",
        "scripts.dialog.filter.delimited",
        "scripts.dialog.filter.all_files",
        "scripts.error.read_file_failed",
        "audit.toast.mcp_governance_persisted",
        "audit.error.open_viewer_failed",
        "audit.error.persist_mcp_governance_failed",
        "documents.toast.no_active_connection_for.table",
        "documents.toast.no_active_connection_for.collection",
        "documents.toast.no_active_connection_for.event_source",
        "documents.toast.no_active_connection_for.key_value_db",
        "documents.toast.no_active_connection_for.object_storage_account",
        "documents.toast.no_active_connection_for.bucket",
        "documents.toast.no_active_connection_for.object",
        "documents.default_title",
        "documents.new_query_name",
        "documents.toast.schema_diff_opened",
        "documents.error.write_initial_script_failed",
        "documents.error.save_session_failed",
        "settings.action.default_connection_name",
        "charts.instance_overview.toast.no_dashboard_defined",
        "charts.instance_overview.toast.created_editable",
        "charts.instance_overview.editable_name",
        "charts.instance_overview.error.create_editable_failed",
    ];

    #[test]
    fn workspace_actions_keys_resolve_in_both_locales() {
        for locale in ["en", "es"] {
            for key in WORKSPACE_ACTIONS_CATALOG_KEYS {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(
                    !value.is_empty(),
                    "key {key} resolved empty for locale {locale}"
                );
                assert_ne!(value, *key, "key {key} did not resolve for locale {locale}");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "key {key} fell back to the raw locale-qualified form for locale {locale}"
                );
            }
        }
    }

    #[test]
    fn connections_manager_and_edit_window_titles_differ_between_locales() {
        let manager_en = dbflux_i18n::t!("connections.window.manager_title", locale = "en");
        let manager_es = dbflux_i18n::t!("connections.window.manager_title", locale = "es");
        assert_ne!(manager_en, manager_es);
        assert_eq!(manager_en, connections_manager_window_title());

        let edit_en = dbflux_i18n::t!("connections.window.edit_title", locale = "en");
        let edit_es = dbflux_i18n::t!("connections.window.edit_title", locale = "es");
        assert_ne!(edit_en, edit_es);
        assert_eq!(edit_en, connections_edit_window_title());
    }

    #[test]
    fn connections_disconnecting_message_embeds_name() {
        let message = connections_disconnecting_message("prod-db");
        assert!(message.contains("prod-db"));
    }

    #[test]
    fn connections_no_active_connection_and_refreshing_schema_messages_resolve() {
        assert!(!connections_no_active_connection_message().is_empty());
        assert!(!connections_refreshing_schema_message().is_empty());
    }

    #[test]
    fn workspace_dispatch_toast_keys_resolve_in_every_locale() {
        let keys = [
            "connections.toast.export_from_menu",
            "connections.toast.export_from_menu_body",
            "charts.error.import_unsupported",
        ];

        for key in keys {
            for locale in ["en", "es", "ko", "zh_Hans"] {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(!value.is_empty(), "{key} resolved empty in {locale}");
                assert_ne!(value, key, "{key} did not resolve in {locale}");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "{key} missing from {locale} catalog"
                );
            }
        }

        assert_eq!(
            dbflux_i18n::t!("connections.toast.export_from_menu", locale = "en"),
            "Export a connection from its menu"
        );
        assert_ne!(
            dbflux_i18n::t!("connections.toast.export_from_menu", locale = "en"),
            dbflux_i18n::t!("connections.toast.export_from_menu", locale = "es")
        );
    }

    #[test]
    fn connections_refresh_schema_failed_message_embeds_error() {
        let message = connections_refresh_schema_failed_message("driver timeout");
        assert!(message.contains("driver timeout"));
    }

    #[test]
    fn scripts_open_dialog_title_and_filters_resolve() {
        assert!(!scripts_open_dialog_title().is_empty());
        assert!(!scripts_filter_sql_label().is_empty());
        assert!(!scripts_filter_javascript_mongodb_label().is_empty());
        assert!(!scripts_filter_redis_label().is_empty());
        assert!(!scripts_filter_delimited_label().is_empty());
        assert!(!scripts_filter_all_files_label().is_empty());
    }

    #[test]
    fn scripts_read_file_failed_message_embeds_path_and_error() {
        let message = scripts_read_file_failed_message("/tmp/query.sql", "permission denied");
        assert!(message.contains("/tmp/query.sql"));
        assert!(message.contains("permission denied"));
    }

    #[test]
    fn audit_toast_messages_resolve() {
        assert!(!audit_mcp_governance_persisted_message().is_empty());
    }

    #[test]
    fn audit_error_messages_embed_error() {
        assert!(audit_open_viewer_failed_message("disk full").contains("disk full"));
        assert!(
            audit_persist_mcp_governance_failed_message("write failed").contains("write failed")
        );
    }

    #[test]
    fn documents_no_active_connection_message_is_exhaustive_and_distinct_per_kind() {
        let kinds = [
            NoActiveConnectionKind::Table,
            NoActiveConnectionKind::Collection,
            NoActiveConnectionKind::EventSource,
            NoActiveConnectionKind::KeyValueDb,
            NoActiveConnectionKind::ObjectStorageAccount,
            NoActiveConnectionKind::Bucket,
            NoActiveConnectionKind::Object,
            NoActiveConnectionKind::SecretStore,
        ];

        let mut messages = Vec::with_capacity(kinds.len());
        for kind in kinds {
            let message = documents_no_active_connection_message(kind);
            assert!(!message.is_empty(), "{kind:?} resolved to an empty message");
            messages.push(message);
        }

        let unique: std::collections::HashSet<_> = messages.iter().collect();
        assert_eq!(
            unique.len(),
            messages.len(),
            "every NoActiveConnectionKind must resolve to a distinct message"
        );
    }

    #[test]
    fn documents_default_title_and_new_query_name_resolve() {
        assert!(!documents_default_title().is_empty());
        assert!(!documents_new_query_name().is_empty());
    }

    #[test]
    fn documents_schema_diff_opened_message_resolves() {
        assert!(!documents_schema_diff_opened_message().is_empty());
    }

    #[test]
    fn documents_error_messages_resolve() {
        assert!(documents_write_initial_script_failed_message("disk full").contains("disk full"));
        assert!(!documents_save_session_failed_message().is_empty());
    }

    #[test]
    fn settings_default_connection_name_resolves() {
        assert!(!settings_default_connection_name().is_empty());
    }

    #[test]
    fn charts_instance_overview_messages_resolve() {
        assert!(!charts_instance_overview_no_dashboard_message().is_empty());
        assert!(!charts_instance_overview_created_editable_message().is_empty());
        assert!(
            charts_instance_overview_create_editable_failed_message("disk full")
                .contains("disk full")
        );
    }

    #[test]
    fn charts_instance_overview_editable_name_embeds_source_title() {
        let name = charts_instance_overview_editable_name("Instance Overview");
        assert!(name.contains("Instance Overview"));
    }

    #[test]
    fn dump_analysis_dialog_labels_resolve() {
        assert!(!dump_analysis_dialog_title().is_empty());
        assert!(!dump_analysis_filter_dumps_label().is_empty());
        assert!(!dump_analysis_filter_all_files_label().is_empty());
        assert!(!dump_analysis_no_dialog_message().is_empty());
    }

    #[test]
    fn dump_analysis_unsupported_extension_message_embeds_extension() {
        let message = dump_analysis_unsupported_extension_message("bak");
        assert!(message.contains("bak"));
    }

    #[test]
    fn select_dump_analyzer_returns_none_when_no_extension_matches() {
        let analyzers: &[(&str, &[&str])] = &[("Redis RDB", &["rdb"])];
        assert_eq!(select_dump_analyzer(analyzers, "sql"), None);
    }

    #[test]
    fn select_dump_analyzer_matches_case_insensitively() {
        let analyzers: &[(&str, &[&str])] = &[("Redis RDB", &["rdb"])];
        assert_eq!(select_dump_analyzer(analyzers, "RDB"), Some((0, false)));
    }

    #[test]
    fn select_dump_analyzer_picks_first_match_and_flags_multiple() {
        let analyzers: &[(&str, &[&str])] = &[("Analyzer A", &["dump"]), ("Analyzer B", &["dump"])];
        assert_eq!(select_dump_analyzer(analyzers, "dump"), Some((0, true)));
    }

    #[test]
    fn select_dump_analyzer_single_match_reports_not_multiple() {
        let analyzers: &[(&str, &[&str])] = &[("Analyzer A", &["rdb"]), ("Analyzer B", &["dump"])];
        assert_eq!(select_dump_analyzer(analyzers, "dump"), Some((1, false)));
    }

    #[test]
    fn task_panel_keys_resolve_in_every_locale() {
        let keys = [
            "tasks_panel.cancelling_count",
            "tasks_panel.cancelling_badge",
            "tasks_panel.cancelling_reason_query",
            "tasks_panel.cancelling_reason",
            "tasks_panel.stage_waiting",
            "tasks_panel.stage_not_started",
            "tasks_panel.stage_cancelled",
            "tasks_panel.stage_failed",
            "tasks_panel.cancelled_with_stages",
            "tasks_panel.cancelled_with_stages_stopped",
            "tasks_panel.kind_with_database",
            "tasks_panel.kind.query",
            "tasks_panel.kind.mcp",
            "tasks_panel.kind_mcp_tool",
            "tasks_panel.mcp_client_details",
            "tasks_panel.mcp_point_of_no_return",
            "tasks_panel.mcp_cancel_not_tracked",
            "tasks_panel.mcp_execution_failed",
            "tasks_panel.mcp_execution_failed_after_cancel",
            "tasks_panel.mcp_cancel_already_finished",
            "tasks_panel.mcp_execution_lost",
            "tasks_panel.kind.test_connection",
            "tasks_panel.kind.hook_post_disconnect",
            "status_bar.tasks_cancelling",
        ];

        for locale in ["en", "es", "ko", "pt_BR", "zh_Hans"] {
            for key in keys {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(
                    !value.is_empty() && value != key,
                    "{key} is missing from {locale}"
                );
            }
        }
    }

    fn snapshot(kind: TaskKind, description: &str, database: Option<&str>) -> TaskSnapshot {
        let mut manager = dbflux_core::TaskManager::new();
        let (id, _token) = manager.start(kind, description);
        let mut snapshot = manager.get(id).expect("started task");
        snapshot.target = Some(dbflux_core::TaskTarget {
            profile_id: uuid::Uuid::new_v4(),
            database: database.map(str::to_string),
        });
        snapshot
    }

    /// A connection tested before it is saved has no profile to look up, so
    /// its row names it with the label the task was started with.
    #[test]
    fn an_unsaved_target_is_named_by_its_task_label() {
        let mut manager = dbflux_core::TaskManager::new();
        let handle = manager.start_handle(
            dbflux_core::TaskRequest::new(TaskKind::TestConnection, "Test connection")
                .target(dbflux_core::TaskTarget {
                    profile_id: uuid::Uuid::new_v4(),
                    database: None,
                })
                .target_label("local.sqlite"),
        );
        let task = manager.get(handle.id()).expect("started task");

        let name = task_profile_name(&[], &task);

        assert_eq!(name.as_deref(), Some("local.sqlite"));
        assert_eq!(
            task_headline(&task, name.as_deref()).map(|headline| headline.target),
            Some("local.sqlite".to_string())
        );

        let unlabelled = snapshot(TaskKind::Query, "select 1", None);
        assert_eq!(task_profile_name(&[], &unlabelled), None);
    }

    #[test]
    fn an_mcp_call_row_names_the_profile_and_the_tool() {
        let call = snapshot(TaskKind::McpTool, "MCP · select_data", None);

        assert_eq!(
            task_kind_label(TaskKind::McpTool),
            dbflux_i18n::t!("tasks_panel.kind.mcp"),
            "the kind alone is the MCP half of the title"
        );
        assert_eq!(
            task_headline(&call, Some("prod-pg")),
            Some(TaskHeadline {
                target: "prod-pg".into(),
                kind: "MCP · select_data".into()
            })
        );
        assert_eq!(
            task_headline(&call, None).map(|headline| headline.kind),
            None,
            "without a profile the row keeps the description"
        );
    }

    #[test]
    fn a_headline_needs_a_profile_and_keeps_the_object_of_a_drop() {
        let query = snapshot(TaskKind::Query, "select 1", None);
        let drop = snapshot(TaskKind::SchemaDrop, "DROP TABLE users", None);
        let switch = snapshot(TaskKind::SwitchDatabase, "Switching", Some("reports"));

        assert_eq!(task_headline(&query, None), None);
        assert_eq!(
            task_headline(&query, Some("prod-pg")),
            Some(TaskHeadline {
                target: "prod-pg".into(),
                kind: "Query".into()
            })
        );
        assert_eq!(
            task_headline(&drop, Some("prod-pg")).map(|headline| headline.kind),
            Some("DROP TABLE users".to_string())
        );
        assert_eq!(
            task_headline(&switch, Some("analytics")).map(|headline| headline.kind),
            Some("Switch database: reports".to_string())
        );
    }
}
