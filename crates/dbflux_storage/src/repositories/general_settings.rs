//! Repository for cfg_general_settings table in dbflux.db.
//!
//! This table stores the normalized general settings as native columns,
//! replacing the JSON blob previously stored in app_settings.

use log::info;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, Row, params};

use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

/// Repository for managing general settings.
pub struct GeneralSettingsRepository {
    conn: OwnedConnection,
}

impl GeneralSettingsRepository {
    /// Creates a new repository instance.
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self { conn }
    }

    /// Opens a repository over its own connection to the database at `path`,
    /// for a caller that has no [`crate::StorageRuntime`] on its thread.
    pub fn open_at(path: &std::path::Path) -> Result<Self, StorageError> {
        let connection = crate::sqlite::open_database(path)?;

        // The connection never leaves the thread that opened it.
        #[allow(clippy::arc_with_non_send_sync)]
        let connection = std::sync::Arc::new(connection);

        Ok(Self::new(connection))
    }

    /// Borrows the underlying connection.
    fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Gets the general settings row.
    pub fn get(&self) -> Result<Option<GeneralSettingsDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, theme, restore_session_on_startup, reopen_last_connections,
                       default_focus_on_startup, max_history_entries, auto_save_interval_ms,
                       default_refresh_policy, default_refresh_interval_secs,
                       max_concurrent_background_tasks, auto_refresh_pause_on_error,
                       auto_refresh_only_if_visible, confirm_dangerous_queries,
                       dangerous_requires_where, dangerous_requires_preview,
                       style, schema_snapshot_retention,
                       object_preview_size_limit_mib, language,
                       key_value_size_limit_mib, vim_mode, editor_row_limit, vim_leader,
                       ui_font_family, ui_font_size, editor_font_family, editor_font_size,
                       grid_font_family, grid_font_size, toast_auto_dismiss_secs,
                       table_alias_completion, table_alias_use_as,
                       grid_fk_labels, scrollbar_visibility, workspace_inspector_width_px,
                       accent_dark, accent_light, mcp_approval_notifications, reduce_motion,
                       key_hints_enabled, key_hints_style, key_hints_delay_ms,
                       key_hints_order, key_hints_scope, updated_at,
                       error_toast_auto_dismiss_secs
                FROM cfg_general_settings WHERE id = 1
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let result = stmt.query_row([], |row| {
            Ok(GeneralSettingsDto {
                id: row.get(0)?,
                theme: row.get(1)?,
                restore_session_on_startup: row.get(2)?,
                reopen_last_connections: row.get(3)?,
                default_focus_on_startup: row.get(4)?,
                max_history_entries: row.get(5)?,
                auto_save_interval_ms: row.get(6)?,
                default_refresh_policy: row.get(7)?,
                default_refresh_interval_secs: row.get(8)?,
                max_concurrent_background_tasks: row.get(9)?,
                auto_refresh_pause_on_error: row.get(10)?,
                auto_refresh_only_if_visible: row.get(11)?,
                confirm_dangerous_queries: row.get(12)?,
                dangerous_requires_where: row.get(13)?,
                dangerous_requires_preview: row.get(14)?,
                style: row.get(15)?,
                schema_snapshot_retention: row.get(16)?,
                object_preview_size_limit_mib: row.get(17)?,
                language: row.get(18)?,
                key_value_size_limit_mib: row.get(19)?,
                vim_mode: row.get(20)?,
                editor_row_limit: row.get(21)?,
                vim_leader: row.get(22)?,
                ui_font_family: row.get(23)?,
                ui_font_size: row.get(24)?,
                editor_font_family: row.get(25)?,
                editor_font_size: row.get(26)?,
                grid_font_family: row.get(27)?,
                grid_font_size: row.get(28)?,
                toast_auto_dismiss_secs: row.get(29)?,
                table_alias_completion: row.get(30)?,
                table_alias_use_as: row.get(31)?,
                grid_fk_labels: row.get(32)?,
                scrollbar_visibility: row.get(33)?,
                workspace_inspector_width_px: read_inspector_width(row, 34)?,
                accent_dark: row.get(35)?,
                accent_light: row.get(36)?,
                mcp_approval_notifications: row.get(37)?,
                reduce_motion: row.get(38)?,
                key_hints_enabled: row.get(39)?,
                key_hints_style: row.get(40)?,
                key_hints_delay_ms: row.get(41)?,
                key_hints_order: row.get(42)?,
                key_hints_scope: row.get(43)?,
                updated_at: row.get(44)?,
                error_toast_auto_dismiss_secs: row.get(45)?,
            })
        });

        match result {
            Ok(dto) => Ok(Some(dto)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            }),
        }
    }

    /// Upserts the general settings.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub fn upsert(&self, settings: &GeneralSettingsDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO cfg_general_settings (
                    id, theme, restore_session_on_startup, reopen_last_connections,
                    default_focus_on_startup, max_history_entries, auto_save_interval_ms,
                    default_refresh_policy, default_refresh_interval_secs,
                    max_concurrent_background_tasks, auto_refresh_pause_on_error,
                    auto_refresh_only_if_visible, confirm_dangerous_queries,
                    dangerous_requires_where, dangerous_requires_preview,
                    style, schema_snapshot_retention,
                    object_preview_size_limit_mib, language,
                    key_value_size_limit_mib, vim_mode, editor_row_limit, vim_leader,
                    ui_font_family, ui_font_size, editor_font_family, editor_font_size,
                    grid_font_family, grid_font_size, toast_auto_dismiss_secs,
                    table_alias_completion, table_alias_use_as,
                    grid_fk_labels, scrollbar_visibility, workspace_inspector_width_px,
                    accent_dark, accent_light, mcp_approval_notifications, reduce_motion,
                    key_hints_enabled, key_hints_style, key_hints_delay_ms,
                    key_hints_order, key_hints_scope, updated_at,
                    error_toast_auto_dismiss_secs
                ) VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31, ?32, ?33, ?34, ?35, ?36, ?37, ?38, ?39, ?40, ?41, ?42, ?43, datetime('now'), ?44)
                ON CONFLICT(id) DO UPDATE SET
                    theme = excluded.theme,
                    restore_session_on_startup = excluded.restore_session_on_startup,
                    reopen_last_connections = excluded.reopen_last_connections,
                    default_focus_on_startup = excluded.default_focus_on_startup,
                    max_history_entries = excluded.max_history_entries,
                    auto_save_interval_ms = excluded.auto_save_interval_ms,
                    default_refresh_policy = excluded.default_refresh_policy,
                    default_refresh_interval_secs = excluded.default_refresh_interval_secs,
                    max_concurrent_background_tasks = excluded.max_concurrent_background_tasks,
                    auto_refresh_pause_on_error = excluded.auto_refresh_pause_on_error,
                    auto_refresh_only_if_visible = excluded.auto_refresh_only_if_visible,
                    confirm_dangerous_queries = excluded.confirm_dangerous_queries,
                    dangerous_requires_where = excluded.dangerous_requires_where,
                    dangerous_requires_preview = excluded.dangerous_requires_preview,
                    style = excluded.style,
                    schema_snapshot_retention = excluded.schema_snapshot_retention,
                    object_preview_size_limit_mib = excluded.object_preview_size_limit_mib,
                    language = excluded.language,
                    key_value_size_limit_mib = excluded.key_value_size_limit_mib,
                    vim_mode = excluded.vim_mode,
                    editor_row_limit = excluded.editor_row_limit,
                    vim_leader = excluded.vim_leader,
                    ui_font_family = excluded.ui_font_family,
                    ui_font_size = excluded.ui_font_size,
                    editor_font_family = excluded.editor_font_family,
                    editor_font_size = excluded.editor_font_size,
                    grid_font_family = excluded.grid_font_family,
                    grid_font_size = excluded.grid_font_size,
                    toast_auto_dismiss_secs = excluded.toast_auto_dismiss_secs,
                    table_alias_completion = excluded.table_alias_completion,
                    table_alias_use_as = excluded.table_alias_use_as,
                    grid_fk_labels = excluded.grid_fk_labels,
                    scrollbar_visibility = excluded.scrollbar_visibility,
                    workspace_inspector_width_px = excluded.workspace_inspector_width_px,
                    accent_dark = excluded.accent_dark,
                    accent_light = excluded.accent_light,
                    mcp_approval_notifications = excluded.mcp_approval_notifications,
                    reduce_motion = excluded.reduce_motion,
                    key_hints_enabled = excluded.key_hints_enabled,
                    key_hints_style = excluded.key_hints_style,
                    key_hints_delay_ms = excluded.key_hints_delay_ms,
                    key_hints_order = excluded.key_hints_order,
                    key_hints_scope = excluded.key_hints_scope,
                    error_toast_auto_dismiss_secs = excluded.error_toast_auto_dismiss_secs,
                    updated_at = datetime('now')
                "#,
                params![
                    settings.theme,
                    settings.restore_session_on_startup,
                    settings.reopen_last_connections,
                    settings.default_focus_on_startup,
                    settings.max_history_entries,
                    settings.auto_save_interval_ms,
                    settings.default_refresh_policy,
                    settings.default_refresh_interval_secs,
                    settings.max_concurrent_background_tasks,
                    settings.auto_refresh_pause_on_error,
                    settings.auto_refresh_only_if_visible,
                    settings.confirm_dangerous_queries,
                    settings.dangerous_requires_where,
                    settings.dangerous_requires_preview,
                    settings.style,
                    settings.schema_snapshot_retention,
                    settings.object_preview_size_limit_mib,
                    settings.language,
                    settings.key_value_size_limit_mib,
                    settings.vim_mode,
                    settings.editor_row_limit,
                    settings.vim_leader,
                    settings.ui_font_family,
                    settings.ui_font_size,
                    settings.editor_font_family,
                    settings.editor_font_size,
                    settings.grid_font_family,
                    settings.grid_font_size,
                    settings.toast_auto_dismiss_secs,
                    settings.table_alias_completion,
                    settings.table_alias_use_as,
                    settings.grid_fk_labels,
                    settings.scrollbar_visibility,
                    settings.workspace_inspector_width_px,
                    settings.accent_dark,
                    settings.accent_light,
                    settings.mcp_approval_notifications,
                    settings.reduce_motion,
                    settings.key_hints_enabled,
                    settings.key_hints_style,
                    settings.key_hints_delay_ms,
                    settings.key_hints_order,
                    settings.key_hints_scope,
                    settings.error_toast_auto_dismiss_secs,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        info!("Upserted general settings");
        Ok(())
    }
}

/// Reads the inspector width without failing the whole row.
///
/// SQLite stores any type in a column, and a value written by hand or by an
/// older build can be text or a blob. Only the width falls back in that case;
/// the rest of the row still loads.
fn read_inspector_width(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<f64>> {
    Ok(match row.get_ref(index)? {
        ValueRef::Null => None,
        ValueRef::Integer(value) => Some(value as f64),
        ValueRef::Real(value) => Some(value),
        ValueRef::Text(bytes) => std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.trim().parse::<f64>().ok()),
        ValueRef::Blob(_) => None,
    })
}

/// DTO for general_settings table.
#[derive(Debug, Clone)]
pub struct GeneralSettingsDto {
    pub id: i64,
    pub theme: String,
    pub restore_session_on_startup: i32,
    pub reopen_last_connections: i32,
    pub default_focus_on_startup: String,
    pub max_history_entries: i64,
    pub auto_save_interval_ms: i64,
    pub default_refresh_policy: String,
    pub default_refresh_interval_secs: i32,
    pub max_concurrent_background_tasks: i64,
    pub auto_refresh_pause_on_error: i32,
    pub auto_refresh_only_if_visible: i32,
    pub confirm_dangerous_queries: i32,
    pub dangerous_requires_where: i32,
    pub dangerous_requires_preview: i32,
    /// Serialized `AppStyle` value: `"default"` or `"compact"`.
    /// Unknown values fall back to `"default"` at the loader layer.
    pub style: String,
    /// Maximum number of auto-captured schema snapshots retained per
    /// profile/database before older ones are pruned.
    pub schema_snapshot_retention: i64,
    /// Largest object size (in MiB) whose bytes may be fetched for an in-app
    /// object-storage preview.
    pub object_preview_size_limit_mib: i64,
    /// The user's language preference: a `dbflux_i18n::Language` storage
    /// identifier (for example `"en"`, `"es"`), or an empty string to follow
    /// the system locale.
    pub language: String,
    /// Largest key-value entry size (in MiB) whose bytes may be fetched for
    /// an in-app key-value preview.
    pub key_value_size_limit_mib: i64,
    /// Whether code editors use modal (Vim) editing: 1 on, 0 off.
    pub vim_mode: i32,
    pub editor_row_limit: i64,
    /// The key that starts Vim leader sequences, in the keymap's stored key
    /// form (`space`, `,`).
    pub vim_leader: String,
    /// Interface font family; `None` selects the bundled interface font.
    pub ui_font_family: Option<String>,
    /// Interface font size in pixels.
    pub ui_font_size: f64,
    /// Code editor font family; `None` selects the bundled monospace font.
    pub editor_font_family: Option<String>,
    /// Code editor font size in pixels.
    pub editor_font_size: f64,
    /// Data grid font family; `None` falls back to the editor family.
    pub grid_font_family: Option<String>,
    /// Data grid font size in pixels.
    pub grid_font_size: f64,
    /// Auto-dismiss delay for toasts, in seconds; `0` keeps them until the
    /// user dismisses them.
    pub toast_auto_dismiss_secs: i64,
    /// Auto-dismiss delay for Error toasts, in seconds; `0` keeps them until
    /// the user dismisses them.
    pub error_toast_auto_dismiss_secs: i64,
    /// Whether accepting a table completion after `FROM` / `JOIN` appends a
    /// generated alias: 1 on, 0 off.
    pub table_alias_completion: i32,
    /// Whether that alias is written with `AS`: 1 on, 0 off.
    pub table_alias_use_as: i32,
    /// Whether foreign-key grid cells resolve to the referenced row's label:
    /// 1 on, 0 off.
    pub grid_fk_labels: i32,
    /// Serialized `ScrollbarVisibility` value: `"while_scrolling"`,
    /// `"on_hover"` or `"always"`. Unknown values fall back to
    /// `"while_scrolling"` at the loader layer.
    pub scrollbar_visibility: String,
    /// Width in pixels the row inspector was last resized to, or `None` to
    /// open it at its default width.
    pub workspace_inspector_width_px: Option<f64>,
    /// The `#RRGGBB` accent picked for the Dark palette; `None` keeps the
    /// palette's own accent.
    pub accent_dark: Option<String>,
    /// The `#RRGGBB` accent picked for the Light palette.
    pub accent_light: Option<String>,
    /// Whether a new pending MCP approval raises a notification (1) or not (0).
    pub mcp_approval_notifications: i32,
    /// Whether interface changes show instantly (1) or animate (0).
    pub reduce_motion: i32,
    /// Whether the key-hints popup shows while a key sequence is pending: 1 on, 0 off.
    pub key_hints_enabled: i32,
    /// Serialized `KeyHintStyleSetting` value: `"island"`, `"bar"` or
    /// `"corner"`. Unknown values fall back to `"island"` at the loader
    /// layer.
    pub key_hints_style: String,
    /// How long the key hints wait after the first pending key, in
    /// milliseconds.
    pub key_hints_delay_ms: i64,
    /// Serialized `KeyHintOrderSetting` value: `"keymap"` or
    /// `"alphabetical"`. Unknown values fall back to `"keymap"` at the
    /// loader layer.
    pub key_hints_order: String,
    /// Serialized `KeyHintScopeSetting` value: `"leader_only"` or
    /// `"any_pending"`. Unknown values fall back to `"leader_only"` at the
    /// loader layer.
    pub key_hints_scope: String,
    pub updated_at: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrations::MigrationRegistry;
    use crate::sqlite::open_database;
    use std::sync::Arc;

    fn temp_db(name: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "dbflux_repo_general_settings_{}_{}",
            name,
            std::process::id()
        ));
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));
        path
    }

    #[test]
    fn a_non_numeric_inspector_width_only_drops_the_width() {
        let path = temp_db("width_text");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        conn.execute(
            "UPDATE cfg_general_settings SET theme = 'light', ui_font_size = 15.0, \
             workspace_inspector_width_px = 'wide' WHERE id = 1",
            [],
        )
        .expect("store text in the width column");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));

        let fetched = repo
            .get()
            .expect("a text width must not fail the row read")
            .expect("the row exists");
        assert_eq!(fetched.workspace_inspector_width_px, None);
        assert_eq!(fetched.theme, "light", "other settings still load");
        assert_eq!(fetched.ui_font_size, 15.0);
    }

    #[test]
    fn upsert_and_get() {
        let path = temp_db("upsert_get");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));

        let dto = GeneralSettingsDto {
            id: 1,
            theme: "light".to_string(),
            restore_session_on_startup: 0,
            reopen_last_connections: 1,
            default_focus_on_startup: "last_tab".to_string(),
            max_history_entries: 500,
            auto_save_interval_ms: 3000,
            default_refresh_policy: "interval".to_string(),
            default_refresh_interval_secs: 10,
            max_concurrent_background_tasks: 4,
            auto_refresh_pause_on_error: 0,
            auto_refresh_only_if_visible: 1,
            confirm_dangerous_queries: 0,
            dangerous_requires_where: 0,
            dangerous_requires_preview: 1,
            style: "compact".to_string(),
            schema_snapshot_retention: 15,
            object_preview_size_limit_mib: 25,
            language: String::new(),
            key_value_size_limit_mib: 10,
            vim_mode: 0,
            editor_row_limit: 10_000,
            vim_leader: "space".to_string(),
            ui_font_family: None,
            ui_font_size: 13.0,
            editor_font_family: None,
            editor_font_size: 13.0,
            grid_font_family: None,
            grid_font_size: 12.5,
            toast_auto_dismiss_secs: 8,
            error_toast_auto_dismiss_secs: 0,
            table_alias_completion: 1,
            table_alias_use_as: 0,
            grid_fk_labels: 0,
            scrollbar_visibility: "while_scrolling".to_string(),
            workspace_inspector_width_px: None,
            accent_dark: None,
            accent_light: None,
            mcp_approval_notifications: 1,
            reduce_motion: 0,
            key_hints_enabled: 1,
            key_hints_style: "island".to_string(),
            key_hints_delay_ms: 200,
            key_hints_order: "keymap".to_string(),
            key_hints_scope: "leader_only".to_string(),
            updated_at: String::new(),
        };

        repo.upsert(&dto).expect("should upsert");

        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.theme, "light");
        assert_eq!(fetched.restore_session_on_startup, 0);
        assert_eq!(fetched.max_history_entries, 500);
        assert_eq!(fetched.style, "compact");
        assert_eq!(fetched.schema_snapshot_retention, 15);
        assert_eq!(fetched.object_preview_size_limit_mib, 25);

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn style_round_trips_for_default_and_compact() {
        for (style_str, label) in [("default", "default"), ("compact", "compact")] {
            let path = temp_db(&format!("style_roundtrip_{}", label));
            let conn = open_database(&path).expect("should open");
            MigrationRegistry::new()
                .run_all(&conn)
                .expect("migration should run");

            #[allow(clippy::arc_with_non_send_sync)]
            let repo = GeneralSettingsRepository::new(Arc::new(conn));

            let dto = GeneralSettingsDto {
                id: 1,
                theme: "dark".to_string(),
                restore_session_on_startup: 1,
                reopen_last_connections: 0,
                default_focus_on_startup: "sidebar".to_string(),
                max_history_entries: 1000,
                auto_save_interval_ms: 2000,
                default_refresh_policy: "manual".to_string(),
                default_refresh_interval_secs: 5,
                max_concurrent_background_tasks: 8,
                auto_refresh_pause_on_error: 1,
                auto_refresh_only_if_visible: 0,
                confirm_dangerous_queries: 1,
                dangerous_requires_where: 1,
                dangerous_requires_preview: 0,
                style: style_str.to_string(),
                schema_snapshot_retention: 10,
                object_preview_size_limit_mib: 10,
                language: String::new(),
                key_value_size_limit_mib: 10,
                vim_mode: 0,
                editor_row_limit: 10_000,
                vim_leader: "space".to_string(),
                ui_font_family: None,
                ui_font_size: 13.0,
                editor_font_family: None,
                editor_font_size: 13.0,
                grid_font_family: None,
                grid_font_size: 12.5,
                toast_auto_dismiss_secs: 8,
                error_toast_auto_dismiss_secs: 0,
                table_alias_completion: 1,
                table_alias_use_as: 0,
                grid_fk_labels: 0,
                scrollbar_visibility: "while_scrolling".to_string(),
                workspace_inspector_width_px: None,
                accent_dark: None,
                accent_light: None,
                mcp_approval_notifications: 1,
                reduce_motion: 0,
                key_hints_enabled: 1,
                key_hints_style: "island".to_string(),
                key_hints_delay_ms: 200,
                key_hints_order: "keymap".to_string(),
                key_hints_scope: "leader_only".to_string(),
                updated_at: String::new(),
            };

            repo.upsert(&dto).expect("should upsert");
            let fetched = repo.get().expect("should get").expect("should exist");
            assert_eq!(
                fetched.style, style_str,
                "style round-trip failed for '{}'",
                label
            );

            #[expect(
                clippy::let_underscore_must_use,
                reason = "legacy discard; handle the Result with ?, log_err or report_error"
            )]
            let _ = std::fs::remove_file(&path);
        }
    }

    #[test]
    fn migrated_row_defaults_language_to_empty_string() {
        // Simulate a pre-migration row where 'language' column is absent (DEFAULT kicks in).
        // After migration 026 runs, existing rows get the column with '' value, meaning
        // "follow the system locale" per LanguagePreference::System.
        let path = temp_db("language_column_default");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));
        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(
            fetched.language, "",
            "language column default should be the empty string"
        );

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn language_round_trips_through_upsert() {
        let path = temp_db("language_roundtrip");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));

        let dto = GeneralSettingsDto {
            id: 1,
            theme: "dark".to_string(),
            restore_session_on_startup: 1,
            reopen_last_connections: 0,
            default_focus_on_startup: "sidebar".to_string(),
            max_history_entries: 1000,
            auto_save_interval_ms: 2000,
            default_refresh_policy: "manual".to_string(),
            default_refresh_interval_secs: 5,
            max_concurrent_background_tasks: 8,
            auto_refresh_pause_on_error: 1,
            auto_refresh_only_if_visible: 0,
            confirm_dangerous_queries: 1,
            dangerous_requires_where: 1,
            dangerous_requires_preview: 0,
            style: "default".to_string(),
            schema_snapshot_retention: 10,
            object_preview_size_limit_mib: 10,
            language: "es".to_string(),
            key_value_size_limit_mib: 10,
            vim_mode: 0,
            editor_row_limit: 10_000,
            vim_leader: "space".to_string(),
            ui_font_family: None,
            ui_font_size: 13.0,
            editor_font_family: None,
            editor_font_size: 13.0,
            grid_font_family: None,
            grid_font_size: 12.5,
            toast_auto_dismiss_secs: 8,
            error_toast_auto_dismiss_secs: 0,
            table_alias_completion: 1,
            table_alias_use_as: 0,
            grid_fk_labels: 0,
            scrollbar_visibility: "while_scrolling".to_string(),
            workspace_inspector_width_px: None,
            accent_dark: None,
            accent_light: None,
            mcp_approval_notifications: 1,
            reduce_motion: 0,
            key_hints_enabled: 1,
            key_hints_style: "island".to_string(),
            key_hints_delay_ms: 200,
            key_hints_order: "keymap".to_string(),
            key_hints_scope: "leader_only".to_string(),
            updated_at: String::new(),
        };

        repo.upsert(&dto).expect("should upsert");

        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.language, "es");

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn style_defaults_to_default_string_when_column_has_default_value() {
        // Simulate a pre-migration row where 'style' column is absent (DEFAULT kicks in).
        // After migration 008 runs, existing rows get the column with 'default' value.
        let path = temp_db("style_column_default");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        // The singleton row is inserted by the initial migration with id=1.
        // The style column should have defaulted to 'default'.
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));
        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(
            fetched.style, "default",
            "style column default should be 'default'"
        );
        assert_eq!(
            fetched.schema_snapshot_retention, 10,
            "schema_snapshot_retention column default should be 10"
        );
        assert_eq!(
            fetched.object_preview_size_limit_mib, 10,
            "object_preview_size_limit_mib column default should be 10"
        );
        assert_eq!(
            fetched.key_value_size_limit_mib, 10,
            "key_value_size_limit_mib column default should be 10"
        );
        assert_eq!(fetched.vim_mode, 0, "vim_mode column default should be 0");
        assert_eq!(
            fetched.grid_fk_labels, 0,
            "grid_fk_labels column default should be 0"
        );
        assert_eq!(
            fetched.vim_leader, "space",
            "vim_leader column default should be 'space'"
        );

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn key_value_size_limit_round_trips_through_upsert() {
        let path = temp_db("key_value_size_limit_roundtrip");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));

        let dto = GeneralSettingsDto {
            id: 1,
            theme: "dark".to_string(),
            restore_session_on_startup: 1,
            reopen_last_connections: 0,
            default_focus_on_startup: "sidebar".to_string(),
            max_history_entries: 1000,
            auto_save_interval_ms: 2000,
            default_refresh_policy: "manual".to_string(),
            default_refresh_interval_secs: 5,
            max_concurrent_background_tasks: 8,
            auto_refresh_pause_on_error: 1,
            auto_refresh_only_if_visible: 0,
            confirm_dangerous_queries: 1,
            dangerous_requires_where: 1,
            dangerous_requires_preview: 0,
            style: "default".to_string(),
            schema_snapshot_retention: 10,
            object_preview_size_limit_mib: 10,
            language: String::new(),
            key_value_size_limit_mib: 42,
            vim_mode: 0,
            editor_row_limit: 10_000,
            vim_leader: "space".to_string(),
            ui_font_family: None,
            ui_font_size: 13.0,
            editor_font_family: None,
            editor_font_size: 13.0,
            grid_font_family: None,
            grid_font_size: 12.5,
            toast_auto_dismiss_secs: 8,
            error_toast_auto_dismiss_secs: 0,
            table_alias_completion: 1,
            table_alias_use_as: 0,
            grid_fk_labels: 0,
            scrollbar_visibility: "while_scrolling".to_string(),
            workspace_inspector_width_px: None,
            accent_dark: None,
            accent_light: None,
            mcp_approval_notifications: 1,
            reduce_motion: 0,
            key_hints_enabled: 1,
            key_hints_style: "island".to_string(),
            key_hints_delay_ms: 200,
            key_hints_order: "keymap".to_string(),
            key_hints_scope: "leader_only".to_string(),
            updated_at: String::new(),
        };

        repo.upsert(&dto).expect("should upsert");

        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.key_value_size_limit_mib, 42);

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn vim_mode_and_leader_round_trip_through_upsert() {
        let path = temp_db("vim_mode_roundtrip");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));

        let dto = GeneralSettingsDto {
            id: 1,
            theme: "dark".to_string(),
            restore_session_on_startup: 1,
            reopen_last_connections: 0,
            default_focus_on_startup: "sidebar".to_string(),
            max_history_entries: 1000,
            auto_save_interval_ms: 2000,
            default_refresh_policy: "manual".to_string(),
            default_refresh_interval_secs: 5,
            max_concurrent_background_tasks: 8,
            auto_refresh_pause_on_error: 1,
            auto_refresh_only_if_visible: 0,
            confirm_dangerous_queries: 1,
            dangerous_requires_where: 1,
            dangerous_requires_preview: 0,
            style: "default".to_string(),
            schema_snapshot_retention: 10,
            object_preview_size_limit_mib: 10,
            language: String::new(),
            key_value_size_limit_mib: 10,
            vim_mode: 1,
            editor_row_limit: 10_000,
            vim_leader: "space".to_string(),
            ui_font_family: None,
            ui_font_size: 13.0,
            editor_font_family: None,
            editor_font_size: 13.0,
            grid_font_family: None,
            grid_font_size: 12.5,
            toast_auto_dismiss_secs: 8,
            error_toast_auto_dismiss_secs: 0,
            table_alias_completion: 1,
            table_alias_use_as: 0,
            grid_fk_labels: 0,
            scrollbar_visibility: "while_scrolling".to_string(),
            workspace_inspector_width_px: None,
            accent_dark: None,
            accent_light: None,
            mcp_approval_notifications: 1,
            reduce_motion: 0,
            key_hints_enabled: 1,
            key_hints_style: "island".to_string(),
            key_hints_delay_ms: 200,
            key_hints_order: "keymap".to_string(),
            key_hints_scope: "leader_only".to_string(),
            updated_at: String::new(),
        };

        repo.upsert(&dto).expect("should upsert");

        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.vim_mode, 1);

        repo.upsert(&GeneralSettingsDto {
            vim_leader: ",".to_string(),
            ..dto
        })
        .expect("should upsert the leader");
        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.vim_leader, ",");

        drop(repo);
        std::fs::remove_file(&path).expect("remove the test database");
    }

    #[test]
    fn migrated_row_defaults_fonts_to_bundled_families_and_default_sizes() {
        let path = temp_db("fonts_column_default");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));
        let fetched = repo.get().expect("should get").expect("should exist");

        assert_eq!(fetched.ui_font_family, None);
        assert_eq!(fetched.ui_font_size, 13.0);
        assert_eq!(fetched.editor_font_family, None);
        assert_eq!(fetched.editor_font_size, 13.0);
        assert_eq!(fetched.grid_font_family, None);
        assert_eq!(fetched.grid_font_size, 12.5);

        drop(repo);
        std::fs::remove_file(&path).expect("remove the test database");
    }

    #[test]
    fn fonts_round_trip_through_upsert() {
        let path = temp_db("fonts_roundtrip");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));

        let dto = GeneralSettingsDto {
            id: 1,
            theme: "dark".to_string(),
            restore_session_on_startup: 1,
            reopen_last_connections: 0,
            default_focus_on_startup: "sidebar".to_string(),
            max_history_entries: 1000,
            auto_save_interval_ms: 2000,
            default_refresh_policy: "manual".to_string(),
            default_refresh_interval_secs: 5,
            max_concurrent_background_tasks: 8,
            auto_refresh_pause_on_error: 1,
            auto_refresh_only_if_visible: 0,
            confirm_dangerous_queries: 1,
            dangerous_requires_where: 1,
            dangerous_requires_preview: 0,
            style: "default".to_string(),
            schema_snapshot_retention: 10,
            object_preview_size_limit_mib: 10,
            language: String::new(),
            key_value_size_limit_mib: 10,
            vim_mode: 0,
            editor_row_limit: 10_000,
            vim_leader: "space".to_string(),
            ui_font_family: Some("Inter".to_string()),
            ui_font_size: 15.5,
            editor_font_family: Some("JetBrains Mono".to_string()),
            editor_font_size: 16.0,
            grid_font_family: Some("Fira Code".to_string()),
            grid_font_size: 14.0,
            toast_auto_dismiss_secs: 8,
            error_toast_auto_dismiss_secs: 0,
            table_alias_completion: 1,
            table_alias_use_as: 0,
            grid_fk_labels: 0,
            scrollbar_visibility: "while_scrolling".to_string(),
            workspace_inspector_width_px: None,
            accent_dark: None,
            accent_light: None,
            mcp_approval_notifications: 1,
            reduce_motion: 0,
            key_hints_enabled: 1,
            key_hints_style: "island".to_string(),
            key_hints_delay_ms: 200,
            key_hints_order: "keymap".to_string(),
            key_hints_scope: "leader_only".to_string(),
            updated_at: String::new(),
        };

        repo.upsert(&dto).expect("should upsert");

        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.ui_font_family.as_deref(), Some("Inter"));
        assert_eq!(fetched.ui_font_size, 15.5);
        assert_eq!(
            fetched.editor_font_family.as_deref(),
            Some("JetBrains Mono")
        );
        assert_eq!(fetched.editor_font_size, 16.0);
        assert_eq!(fetched.grid_font_family.as_deref(), Some("Fira Code"));
        assert_eq!(fetched.grid_font_size, 14.0);

        repo.upsert(&GeneralSettingsDto {
            ui_font_family: None,
            editor_font_family: None,
            grid_font_family: None,
            ..dto
        })
        .expect("should upsert cleared families");
        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.ui_font_family, None);
        assert_eq!(fetched.editor_font_family, None);
        assert_eq!(fetched.grid_font_family, None);
        assert_eq!(fetched.grid_font_size, 14.0);

        drop(repo);
        std::fs::remove_file(&path).expect("remove the test database");
    }

    #[test]
    fn grid_fk_labels_round_trips_through_upsert() {
        let path = temp_db("grid_fk_labels_roundtrip");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));

        let dto = GeneralSettingsDto {
            id: 1,
            theme: "dark".to_string(),
            restore_session_on_startup: 1,
            reopen_last_connections: 0,
            default_focus_on_startup: "sidebar".to_string(),
            max_history_entries: 1000,
            auto_save_interval_ms: 2000,
            default_refresh_policy: "manual".to_string(),
            default_refresh_interval_secs: 5,
            max_concurrent_background_tasks: 8,
            auto_refresh_pause_on_error: 1,
            auto_refresh_only_if_visible: 0,
            confirm_dangerous_queries: 1,
            dangerous_requires_where: 1,
            dangerous_requires_preview: 0,
            style: "default".to_string(),
            schema_snapshot_retention: 10,
            object_preview_size_limit_mib: 10,
            language: String::new(),
            key_value_size_limit_mib: 10,
            vim_mode: 0,
            editor_row_limit: 10_000,
            vim_leader: "space".to_string(),
            ui_font_family: None,
            ui_font_size: 13.0,
            editor_font_family: None,
            editor_font_size: 13.0,
            grid_font_family: None,
            grid_font_size: 12.5,
            toast_auto_dismiss_secs: 8,
            error_toast_auto_dismiss_secs: 0,
            table_alias_completion: 1,
            table_alias_use_as: 0,
            grid_fk_labels: 1,
            scrollbar_visibility: "while_scrolling".to_string(),
            workspace_inspector_width_px: None,
            accent_dark: None,
            accent_light: None,
            mcp_approval_notifications: 1,
            reduce_motion: 0,
            key_hints_enabled: 1,
            key_hints_style: "island".to_string(),
            key_hints_delay_ms: 200,
            key_hints_order: "keymap".to_string(),
            key_hints_scope: "leader_only".to_string(),
            updated_at: String::new(),
        };

        repo.upsert(&dto).expect("should upsert");

        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.grid_fk_labels, 1);
        assert_eq!(fetched.scrollbar_visibility, "while_scrolling");

        repo.upsert(&GeneralSettingsDto {
            scrollbar_visibility: "always".to_string(),
            ..dto
        })
        .expect("should upsert the scrollbar visibility");
        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.scrollbar_visibility, "always");
        assert_eq!(fetched.grid_fk_labels, 1);

        drop(repo);
        std::fs::remove_file(&path).expect("remove the test database");
    }

    #[test]
    fn key_hints_round_trip_with_non_default_values_in_every_column() {
        let path = temp_db("key_hints_round_trip");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));

        let seeded = repo.get().expect("should get").expect("the row is seeded");
        assert_eq!(seeded.key_hints_enabled, 1);
        assert_eq!(seeded.key_hints_style, "island");
        assert_eq!(seeded.key_hints_delay_ms, 200);
        assert_eq!(seeded.key_hints_order, "keymap");
        assert_eq!(seeded.key_hints_scope, "leader_only");

        repo.upsert(&GeneralSettingsDto {
            key_hints_enabled: 0,
            key_hints_style: "corner".to_string(),
            key_hints_delay_ms: 1500,
            key_hints_order: "alphabetical".to_string(),
            key_hints_scope: "any_pending".to_string(),
            reduce_motion: 1,
            mcp_approval_notifications: 0,
            ..seeded.clone()
        })
        .expect("should upsert key hints");

        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.key_hints_enabled, 0);
        assert_eq!(fetched.key_hints_style, "corner");
        assert_eq!(fetched.key_hints_delay_ms, 1500);
        assert_eq!(fetched.key_hints_order, "alphabetical");
        assert_eq!(fetched.key_hints_scope, "any_pending");
        assert_eq!(
            fetched.reduce_motion, 1,
            "reduce_motion keeps its own value"
        );
        assert_eq!(
            fetched.mcp_approval_notifications, 0,
            "mcp_approval_notifications keeps its own value"
        );

        drop(repo);
        std::fs::remove_file(&path).expect("remove the test database");
    }

    #[test]
    fn accent_colors_default_to_null_and_round_trip_per_theme() {
        let path = temp_db("accent_colors");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = GeneralSettingsRepository::new(Arc::new(conn));

        let seeded = repo.get().expect("should get").expect("the row is seeded");
        assert_eq!(seeded.accent_dark, None);
        assert_eq!(seeded.accent_light, None);
        assert_eq!(seeded.mcp_approval_notifications, 1);
        assert_eq!(seeded.reduce_motion, 0, "existing databases keep motion on");

        repo.upsert(&GeneralSettingsDto {
            reduce_motion: 1,
            ..seeded.clone()
        })
        .expect("should upsert reduce motion on");
        let reduced = repo.get().expect("should get").expect("should exist");
        assert_eq!(reduced.reduce_motion, 1);
        assert_eq!(
            reduced.mcp_approval_notifications, 1,
            "other toggles unchanged"
        );

        repo.upsert(&GeneralSettingsDto {
            reduce_motion: 0,
            ..seeded.clone()
        })
        .expect("should upsert reduce motion off");
        let restored = repo.get().expect("should get").expect("should exist");
        assert_eq!(restored.reduce_motion, 0);

        repo.upsert(&GeneralSettingsDto {
            mcp_approval_notifications: 0,
            ..seeded.clone()
        })
        .expect("should upsert the notification toggle");
        let toggled = repo.get().expect("should get").expect("should exist");
        assert_eq!(toggled.mcp_approval_notifications, 0);

        repo.upsert(&GeneralSettingsDto {
            accent_dark: Some("#2F7D6D".to_string()),
            ..seeded.clone()
        })
        .expect("should upsert the dark accent");
        let fetched = repo.get().expect("should get").expect("should exist");
        assert_eq!(fetched.accent_dark.as_deref(), Some("#2F7D6D"));
        assert_eq!(fetched.accent_light, None, "Light keeps the palette accent");

        repo.upsert(&GeneralSettingsDto {
            accent_dark: None,
            ..fetched
        })
        .expect("should clear the dark accent");
        let cleared = repo.get().expect("should get").expect("should exist");
        assert_eq!(cleared.accent_dark, None, "Reset stores NULL");

        drop(repo);
        std::fs::remove_file(&path).expect("remove the test database");
    }
}
