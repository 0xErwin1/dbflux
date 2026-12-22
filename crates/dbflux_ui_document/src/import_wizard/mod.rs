//! T23 — Import wizard: pick a folder bundle written by Export, review/adjust
//! each table's target-table handling and column mapping (T22), confirm any
//! destructive plan, then run the import via `dbflux_transfer::import::run_import`.
//!
//! Targets the connection the wizard was opened from (T24 wires
//! `SidebarEvent::RequestImportWizard` from the sidebar's connected-profile
//! Import action) — this slice does not offer a separate target-connection
//! picker for Import (that is Migration's job in a later slice); the wizard
//! always imports into the profile/database it was invoked against, which is
//! by definition already connected.

mod chrome;
mod column_mapping;
mod errors;
mod file_flow;
mod file_options;
mod keyboard;
mod script_flow;
mod sheet_picker;

use dbflux_core::keymap_types::ContextId;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use dbflux_components::composites::RailItem;
use dbflux_components::controls::{Dropdown, DropdownItem, DropdownSelectionChanged};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::Modal;
use dbflux_core::{
    CancelToken, Connection, DriverCapabilities, ExecutionClassification, TaskId, TaskKind,
    TaskTarget,
};
use dbflux_transfer::import::{
    ImportOptions, ImportOutcome, ImportTablePlan, ImportedTable, run_import,
};
use dbflux_transfer::manifest::read_manifest;
use dbflux_transfer::{TableTransferStatus, TransferError};
use dbflux_ui_base::app_state_entity::{AppStateChanged, AppStateEntity};
use dbflux_ui_base::keymap::{RunCommand, run_command};
use dbflux_ui_base::toast::Toast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::FluentBuilder;
use gpui::*;
use uuid::Uuid;

use crate::export_wizard::notes::{ResultKind, ResultRow};
use crate::progress_forwarding::spawn_task_progress_forwarder;

use chrome::IMPORT_WIZARD_WIDTH;
pub use column_mapping::TableImportConfig;
use column_mapping::mapping_mode_options;
use errors::ErrorBlock;
use file_flow::{FileImportState, FileInputs};
use script_flow::ScriptFlow;

/// Every class of statement the chosen mapping modes make the import run:
/// the inserts, plus the table drop/creation or the truncate a mode implies.
fn import_classes(
    modes: impl Iterator<Item = dbflux_transfer::TableMappingMode>,
) -> Vec<ExecutionClassification> {
    use dbflux_transfer::TableMappingMode;

    let mut classes = Vec::new();
    for mode in modes {
        let implied: &[ExecutionClassification] = match mode {
            TableMappingMode::Skip => &[],
            TableMappingMode::Existing => &[ExecutionClassification::Write],
            TableMappingMode::Create | TableMappingMode::Recreate => &[
                ExecutionClassification::Admin,
                ExecutionClassification::Write,
            ],
            TableMappingMode::Truncate => &[
                ExecutionClassification::Destructive,
                ExecutionClassification::Write,
            ],
        };
        for class in implied {
            if !classes.contains(class) {
                classes.push(*class);
            }
        }
    }
    classes
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WizardStep {
    PickFolder,
    Configure,
    Confirm,
    Running,
    Done,
}

/// `Running` and `Done` collapse onto the same rail index so the terminal
/// steps of the five-variant `WizardStep` state machine share the rail's
/// fourth "Run" entry instead of growing a fifth marker.
fn rail_index(step: WizardStep) -> usize {
    match step {
        WizardStep::PickFolder => 0,
        WizardStep::Configure => 1,
        WizardStep::Confirm => 2,
        WizardStep::Running | WizardStep::Done => 3,
    }
}

/// Maps the wizard's current [`WizardStep`] to the shared rail composite's
/// domain-free [`RailItem`]s, marking every entry before the current one as
/// completed — see [`crate::labels::import_rail_labels`] for why `Confirm`
/// may show completed without the user ever visiting it.
fn import_rail_items(step: WizardStep) -> Vec<RailItem> {
    let current_index = rail_index(step);

    crate::labels::import_rail_labels()
        .into_iter()
        .enumerate()
        .map(|(index, label)| RailItem {
            label: SharedString::from(label),
            completed: index < current_index,
            current: index == current_index,
        })
        .collect()
}

/// The terminal action to apply to the run's task registry entry.
enum RunTaskAction {
    Complete,
    Cancel,
    Fail(String),
}

/// The fully-resolved outcome of an import run: the task action, an optional
/// user-facing error to report, whether to toast success, and the Done
/// screen's summary and status lines. Computed once so the task-finalization
/// path and the UI-reflection path agree even if the wizard entity is dropped
/// between them (mirrors the export wizard's resolution).
struct RunResolution {
    task_action: RunTaskAction,
    report: Option<String>,
    toast_success: bool,
    summary: String,
    /// One row per planned table, in plan order.
    rows: Vec<ResultRow>,
    /// Lines that belong to no table: the cancel's row count and the
    /// engine's own warnings.
    notes: Vec<String>,
}

/// Maps a finished `run_import` call onto its [`RunResolution`]. A cancelled
/// run is neither a failure nor a success: the task ends cancelled, nothing is
/// reported as an error, and the Done screen states how many rows were
/// already written — the engine commits each chunk that was in flight when
/// the cancel arrived, so those rows stay in the target.
fn resolve_run_outcome(result: Result<ImportOutcome, TransferError>) -> RunResolution {
    match result {
        Ok(outcome) if outcome.cancelled => {
            let mut notes = vec![dbflux_i18n::t!(
                "document.import_wizard.done.cancelled_rows",
                rows = imported_row_count(&outcome.tables)
            )];
            notes.extend(outcome.warnings.iter().cloned());

            RunResolution {
                task_action: RunTaskAction::Cancel,
                report: None,
                toast_success: false,
                summary: dbflux_i18n::t!("document.import_wizard.toast.cancelled"),
                rows: result_rows(&outcome.tables),
                notes,
            }
        }
        Ok(outcome) => {
            let failed_table = outcome.tables.iter().find_map(|t| match &t.status {
                TableTransferStatus::Failed { error } => {
                    Some((t.source_table.clone(), error.clone()))
                }
                _ => None,
            });

            let summary = ImportWizard::summarize(&outcome);
            let rows = result_rows(&outcome.tables);
            let notes = outcome.warnings;

            match failed_table {
                Some((table, error)) => RunResolution {
                    task_action: RunTaskAction::Fail(format!("{table}: {error}")),
                    report: Some(dbflux_i18n::t!(
                        "document.import_wizard.toast.table_failed",
                        table = table,
                        error = error
                    )),
                    toast_success: false,
                    summary,
                    rows,
                    notes,
                },
                None => RunResolution {
                    task_action: RunTaskAction::Complete,
                    report: None,
                    toast_success: true,
                    summary,
                    rows,
                    notes,
                },
            }
        }
        Err(e) => {
            let message =
                dbflux_i18n::t!("document.import_wizard.toast.failed", error = e.to_string());

            RunResolution {
                task_action: RunTaskAction::Fail(e.to_string()),
                report: Some(message.clone()),
                toast_success: false,
                summary: message,
                rows: Vec::new(),
                notes: Vec::new(),
            }
        }
    }
}

/// Rows written across every table that reached `Completed`, plus the rows
/// the partially loaded table a cancel stopped (`Cancelled`) kept.
fn imported_row_count(tables: &[ImportedTable]) -> u64 {
    tables
        .iter()
        .map(|t| match &t.status {
            TableTransferStatus::Completed { rows } | TableTransferStatus::Cancelled { rows } => {
                *rows
            }
            _ => 0,
        })
        .sum()
}

/// How a folder read ended.
enum FolderRead {
    /// The folder dialog was dismissed.
    Cancelled,
    Failed(ErrorBlock),
    Read {
        dir: PathBuf,
        configs: Vec<TableImportConfig>,
        supports_truncate: bool,
    },
}

/// One table row's live controls, wrapping the pure [`TableImportConfig`]
/// with the `Dropdown` entities the user adjusts it through. Item lists are
/// static (source/target column names don't change once the folder is
/// picked); only selections and `config` mutate.
struct TableImportRow {
    config: TableImportConfig,
    mapping_mode_dropdown: Entity<Dropdown>,
    rebind_target_dropdown: Entity<Dropdown>,
    rebind_source_dropdown: Entity<Dropdown>,
}

pub struct ImportWizard {
    app_state: Entity<AppStateEntity>,
    focus_handle: FocusHandle,
    visible: bool,
    profile_id: Option<Uuid>,
    database: Option<String>,
    step: WizardStep,
    manifest_dir: Option<PathBuf>,
    manifest_error: Option<ErrorBlock>,
    /// The loose file picked with "Import file"; takes the place of
    /// `manifest_dir` as the import's source while set.
    file_import: Option<FileImportState>,
    /// The SQL script picked with "Choose File…"; takes the place of the
    /// folder and the loose file while set, and the steps render its flow.
    script: Option<ScriptFlow>,
    file_inputs: Option<FileInputs>,
    /// Target table name a fresh file pick sets on its text field, applied at
    /// the next render because setting an input's text needs the window.
    pending_file_inputs: Option<String>,
    /// Id of the latest file read; never reset, see `next_file_read_request`.
    file_read_request: u64,
    rows: Vec<TableImportRow>,
    /// Index into the configure step's choices (see
    /// `keyboard::ConfigureField`) the keyboard cursor rests on.
    field_cursor: usize,
    supports_truncate: bool,
    /// Set only by the Confirm step's "Yes, proceed" click; reset on
    /// open()/cancel/back. This — not a derived `rows.any(is_destructive)` —
    /// is what reaches `ImportOptions::destructive_confirmed`, so the
    /// engine's destructive gate actually requires the explicit confirm
    /// rather than being trivially satisfied by the plan itself (B-003).
    confirmed_destructive: bool,
    loading: bool,
    /// Whether the read in flight is the folder's manifest (else a file).
    loading_folder: bool,
    running: bool,
    progress: Arc<Mutex<(u64, Option<u64>)>>,
    /// The running import's cancel token, shared with its Tasks-panel entry;
    /// `Some` only while a run is in flight.
    cancel_token: Option<CancelToken>,
    active_task_id: Option<TaskId>,
    result_summary: Option<String>,
    result_rows: Vec<ResultRow>,
    result_notes: Vec<String>,
    _row_subscriptions: Vec<Subscription>,
}

impl ImportWizard {
    pub fn new(app_state: Entity<AppStateEntity>, cx: &mut Context<Self>) -> Self {
        Self {
            app_state,
            focus_handle: cx.focus_handle(),
            visible: false,
            profile_id: None,
            database: None,
            step: WizardStep::PickFolder,
            manifest_dir: None,
            manifest_error: None,
            file_import: None,
            script: None,
            file_inputs: None,
            pending_file_inputs: None,
            file_read_request: 0,
            rows: Vec::new(),
            field_cursor: 0,
            supports_truncate: false,
            confirmed_destructive: false,
            loading: false,
            loading_folder: false,
            running: false,
            progress: Arc::new(Mutex::new((0, None))),
            cancel_token: None,
            active_task_id: None,
            result_summary: None,
            result_rows: Vec::new(),
            result_notes: Vec::new(),
            _row_subscriptions: Vec::new(),
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    pub fn open(
        &mut self,
        profile_id: Uuid,
        database: Option<String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.visible = true;
        self.profile_id = Some(profile_id);
        self.database = database;
        self.step = WizardStep::PickFolder;
        self.manifest_dir = None;
        self.manifest_error = None;
        self.file_import = None;
        self.script = None;
        self.file_inputs = Some(FileInputs::new(window, cx));
        self.pending_file_inputs = None;
        self.next_file_read_request();
        self.rows.clear();
        self._row_subscriptions.clear();
        self.confirmed_destructive = false;
        self.loading = false;
        self.running = false;
        self.cancel_token = None;
        self.active_task_id = None;
        self.result_summary = None;
        self.result_rows.clear();
        self.result_notes.clear();
        self.focus_handle.focus(window, cx);
        cx.notify();
    }

    pub fn close(&mut self, cx: &mut Context<Self>) {
        self.visible = false;
        cx.notify();
    }

    fn resolve_connection(&self, cx: &App) -> Option<Arc<dyn Connection>> {
        let profile_id = self.profile_id?;
        let connected = self.app_state.read(cx).connections().get(&profile_id)?;

        Some(match &self.database {
            Some(db) => connected.connection_for_database(db),
            None => connected.connection.clone(),
        })
    }

    fn target_database(&self, connection: &Arc<dyn Connection>) -> String {
        self.database
            .clone()
            .or_else(|| connection.active_database())
            .unwrap_or_default()
    }

    fn choose_folder(&mut self, cx: &mut Context<Self>) {
        let Some(connection) = self.resolve_connection(cx) else {
            self.manifest_error = Some(ErrorBlock::no_connection());
            cx.notify();
            return;
        };
        let target_database = self.target_database(&connection);
        let supports_truncate = connection.supports(DriverCapabilities::TRUNCATE_TABLE);
        let dialog_available = dbflux_ui_base::file_dialog::is_native_file_dialog_available();

        let generation = self.next_file_read_request();

        self.loading = true;
        self.loading_folder = true;
        self.manifest_error = None;
        cx.notify();

        cx.spawn(async move |this, cx| {
            let dir = if dialog_available {
                match rfd::AsyncFileDialog::new()
                    .set_title(dbflux_i18n::t!(
                        "document.import_wizard.pick_folder.dialog_title"
                    ))
                    .pick_folder()
                    .await
                {
                    Some(handle) => handle.path().to_path_buf(),
                    None => {
                        this.update(cx, |this, cx| {
                            this.finish_folder_read(generation, FolderRead::Cancelled, cx);
                        })
                        .ok();
                        return;
                    }
                }
            } else {
                this.update(cx, |this, cx| {
                    this.finish_folder_read(
                        generation,
                        FolderRead::Failed(ErrorBlock::no_dialog()),
                        cx,
                    );
                })
                .ok();
                return;
            };

            let manifest_path = dir.join("manifest.json");
            let manifest_result = cx
                .background_executor()
                .spawn(async move { read_manifest(&manifest_path) })
                .await;

            let manifest = match manifest_result {
                Ok(manifest) => manifest,
                Err(e) => {
                    this.update(cx, |this, cx| {
                        let block = ErrorBlock::invalid_bundle(&e.to_string());
                        this.finish_folder_read(generation, FolderRead::Failed(block), cx);
                    })
                    .ok();
                    return;
                }
            };

            let mut configs = Vec::with_capacity(manifest.tables.len());
            for manifest_table in &manifest.tables {
                let target_exists_and_columns = connection
                    .table_details(
                        &target_database,
                        manifest_table.schema.as_deref(),
                        &manifest_table.name,
                    )
                    .ok()
                    .map(|info| {
                        info.columns
                            .unwrap_or_default()
                            .into_iter()
                            .map(|c| dbflux_core::TransferColumn {
                                name: c.name,
                                type_name: Some(c.type_name),
                                nullable: c.nullable,
                                is_primary_key: c.is_primary_key,
                                kind: dbflux_core::ColumnKind::Unknown,
                            })
                            .collect::<Vec<_>>()
                    });
                let target_exists = target_exists_and_columns.is_some();
                let target_columns = target_exists_and_columns.unwrap_or_default();

                configs.push(TableImportConfig::new(
                    manifest_table,
                    target_exists,
                    target_columns,
                ));
            }

            this.update(cx, |this, cx| {
                let read = FolderRead::Read {
                    dir,
                    configs,
                    supports_truncate,
                };
                this.finish_folder_read(generation, read, cx);
            })
            .ok();
        })
        .detach();
    }

    /// Applies the end of a folder read. A read that belongs to an earlier
    /// request (the wizard was reopened, or another file was picked since)
    /// changes nothing, not even `loading`, which the newer request owns.
    fn finish_folder_read(&mut self, generation: u64, read: FolderRead, cx: &mut Context<Self>) {
        if generation != self.file_read_request {
            return;
        }
        self.loading = false;

        match read {
            FolderRead::Cancelled => {}
            FolderRead::Failed(block) => self.manifest_error = Some(block),
            FolderRead::Read {
                dir,
                configs,
                supports_truncate,
            } => {
                self.file_import = None;
                self.script = None;
                self.manifest_dir = Some(dir);
                self.supports_truncate = supports_truncate;
                self.field_cursor = 0;
                self.build_rows(configs, cx);
                self.step = WizardStep::Configure;
            }
        }
        cx.notify();
    }

    fn build_rows(&mut self, configs: Vec<TableImportConfig>, cx: &mut Context<Self>) {
        self.rows.clear();
        self._row_subscriptions.clear();
        let supports_truncate = self.supports_truncate;
        // A read with other options keeps the cursor where it was.
        self.field_cursor = self
            .field_cursor
            .min(Self::field_count(self.file_import.as_ref(), configs.len()).saturating_sub(1));

        for (table_index, config) in configs.into_iter().enumerate() {
            let mode_options = mapping_mode_options(supports_truncate);
            let selected_mode_index = mode_options
                .iter()
                .position(|(_, mode)| *mode == config.mapping_mode);
            let mode_items: Vec<DropdownItem> = mode_options
                .iter()
                .map(|(label, _)| DropdownItem::new(label.clone()))
                .collect();

            let mapping_mode_dropdown = cx.new(|_cx| {
                Dropdown::new(SharedString::from(format!("import-mode-{table_index}")))
                    .items(mode_items)
                    .selected_index(selected_mode_index)
                    .placeholder(dbflux_i18n::t!(
                        "document.import_wizard.configure.mode_placeholder"
                    ))
            });

            let target_items: Vec<DropdownItem> = config
                .target_columns
                .iter()
                .map(|c| DropdownItem::new(c.name.clone()))
                .collect();
            let rebind_target_dropdown = cx.new(|_cx| {
                Dropdown::new(SharedString::from(format!("import-target-{table_index}")))
                    .items(target_items)
                    .placeholder(dbflux_i18n::t!(
                        "document.import_wizard.configure.target_placeholder"
                    ))
            });

            let mut source_items = vec![DropdownItem::new(dbflux_i18n::t!(
                "document.import_wizard.configure.source_unset"
            ))];
            source_items.extend(
                config
                    .source_columns
                    .iter()
                    .map(|c| DropdownItem::new(c.name.clone())),
            );
            let rebind_source_dropdown = cx.new(|_cx| {
                Dropdown::new(SharedString::from(format!("import-source-{table_index}")))
                    .items(source_items)
                    .placeholder(dbflux_i18n::t!(
                        "document.import_wizard.configure.source_placeholder"
                    ))
            });

            let mode_sub = cx.subscribe(
                &mapping_mode_dropdown,
                move |this, _entity, event: &DropdownSelectionChanged, cx| {
                    let mode_options = mapping_mode_options(this.supports_truncate);
                    if let Some((_, mode)) = mode_options.get(event.index)
                        && let Some(row) = this.rows.get_mut(table_index)
                    {
                        row.config.mapping_mode = *mode;
                        cx.notify();
                    }
                },
            );

            self.rows.push(TableImportRow {
                config,
                mapping_mode_dropdown,
                rebind_target_dropdown,
                rebind_source_dropdown,
            });
            self._row_subscriptions.push(mode_sub);
        }
    }

    fn apply_rebind(&mut self, table_index: usize, cx: &mut Context<Self>) {
        let Some(row) = self.rows.get(table_index) else {
            return;
        };

        let Some(target_index) = row
            .rebind_target_dropdown
            .read(cx)
            .selected_value()
            .and_then(|value| {
                row.config
                    .target_columns
                    .iter()
                    .position(|c| c.name.as_str() == value.as_ref())
            })
        else {
            return;
        };

        let source_index = row
            .rebind_source_dropdown
            .read(cx)
            .selected_value()
            .and_then(|value| {
                row.config
                    .source_columns
                    .iter()
                    .position(|c| c.name.as_str() == value.as_ref())
            });

        if let Some(row) = self.rows.get_mut(table_index) {
            row.config.set_binding(target_index, source_index);
        }
        cx.notify();
    }

    fn continue_from_configure(&mut self, cx: &mut Context<Self>) {
        if self.script.is_some() {
            self.continue_script(cx);
            return;
        }
        if self.defer_continue_for_typed_table(cx) {
            cx.notify();
            return;
        }
        let has_destructive = self.rows.iter().any(|row| row.config.is_destructive());
        if has_destructive {
            self.step = WizardStep::Confirm;
        } else {
            self.start_import(cx);
        }
        cx.notify();
    }

    fn confirm_destructive_and_run(&mut self, cx: &mut Context<Self>) {
        self.confirmed_destructive = true;
        self.start_import(cx);
        cx.notify();
    }

    /// Starts the import run. The wizard enters `Running` only once the run's
    /// task and cancel token exist, so the running step's Cancel always has a
    /// token to trip. When the run cannot start (the connection went away, or
    /// no bundle is loaded) the wizard returns to `Configure` with the
    /// destructive confirmation cleared, as a Back from `Confirm` would.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn start_import(&mut self, cx: &mut Context<Self>) {
        let Some(connection) = self.resolve_connection(cx) else {
            report_error(
                UserFacingError::new(
                    ErrorKind::Storage,
                    dbflux_i18n::t!("document.import_wizard.error.no_connection"),
                ),
                cx,
            );
            self.return_to_configure();
            return;
        };
        let Some(job) = self.import_job() else {
            self.return_to_configure();
            return;
        };
        let classes = import_classes(self.rows.iter().map(|row| row.config.mapping_mode));
        let allowed = self.profile_id.is_none_or(|profile_id| {
            crate::data_grid_panel::environment_write::environment_allows_classes(
                &self.app_state,
                profile_id,
                &classes,
                &self.import_subject(),
                cx,
            )
        });
        if !allowed {
            self.return_to_configure();
            cx.notify();
            return;
        }
        let target_database = self.target_database(&connection);
        let profile_id = self.profile_id;
        let database = self.database.clone();

        let plans: Vec<ImportTablePlan> = self
            .rows
            .iter()
            .map(|row| ImportTablePlan {
                source_table: row.config.source_table.clone(),
                target_schema: row.config.target_schema.clone(),
                target_table: row.config.target_table.clone(),
                mapping_mode: row.config.mapping_mode,
                column_overrides: Some(row.config.to_overrides()),
            })
            .collect();
        let destructive_confirmed = self.confirmed_destructive;

        self.running = true;
        self.result_summary = None;
        self.result_rows.clear();
        self.result_notes.clear();
        *self.progress.lock().unwrap_or_else(|p| p.into_inner()) = (0, None);

        let description = crate::labels::import_wizard_task_label(plans.len());
        let (task_id, cancel_token) = self.app_state.update(cx, |state, cx| {
            let pair = state.start_task_for_target(
                TaskKind::Import,
                description,
                profile_id.map(|profile_id| TaskTarget {
                    profile_id,
                    database: database.clone(),
                }),
            );
            cx.emit(AppStateChanged);
            pair
        });
        self.active_task_id = Some(task_id);
        self.cancel_token = Some(cancel_token.clone());
        self.step = WizardStep::Running;

        let app_state = self.app_state.clone();
        let progress = Arc::clone(&self.progress);
        let ticker_progress = Arc::clone(&self.progress);

        spawn_task_progress_forwarder(
            app_state.clone(),
            task_id,
            move || {
                *ticker_progress
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
            },
            cx,
        );

        cx.spawn(async move |this, cx| {
            let import_result = cx
                .background_executor()
                .spawn(async move {
                    let options = ImportOptions {
                        segment_size: 500,
                        target_database,
                        destructive_confirmed,
                    };

                    job.run(
                        &connection,
                        &plans,
                        &options,
                        &cancel_token,
                        move |rows_done, estimated_total| {
                            if let Ok(mut guard) = progress.lock() {
                                *guard = (rows_done, estimated_total);
                            }
                        },
                    )
                })
                .await;

            let RunResolution {
                task_action,
                report,
                toast_success,
                summary,
                rows,
                notes,
            } = resolve_run_outcome(import_result);

            // The task must reach a terminal state and any failure must reach
            // the foreground even if the wizard entity was dropped, so
            // finalize through the app directly, never gated on `this`.
            cx.update(|cx| {
                app_state.update(cx, |state, cx| {
                    match &task_action {
                        RunTaskAction::Complete => state.complete_task(task_id),
                        RunTaskAction::Cancel => {
                            state.tasks_mut().cancel(task_id);
                        }
                        RunTaskAction::Fail(message) => state.fail_task(task_id, message.clone()),
                    }
                    cx.emit(AppStateChanged);
                });

                if let Some(message) = &report {
                    report_error(UserFacingError::new(ErrorKind::Driver, message.clone()), cx);
                }
                if toast_success {
                    Toast::success(dbflux_i18n::t!("document.import_wizard.toast.completed"))
                        .push(cx);
                }
            });

            this.update(cx, |this, cx| {
                this.running = false;
                this.cancel_token = None;
                this.step = WizardStep::Done;
                this.result_summary = Some(summary);
                this.result_rows = rows;
                this.result_notes = notes;
                cx.notify();
            })
            .ok();
        })
        .detach();
    }

    /// What the typed-confirmation check names for this run.
    fn import_subject(&self) -> String {
        self.rows
            .iter()
            .map(|row| row.config.target_table.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn return_to_configure(&mut self) {
        self.step = WizardStep::Configure;
        self.confirmed_destructive = false;
    }

    /// Requests cancellation of the running import. The engine checks the
    /// token before each chunk, so the chunk already in flight is written and
    /// committed, and no later chunk or table is started.
    fn cancel_run(&mut self, cx: &mut Context<Self>) {
        if let Some(token) = &self.cancel_token {
            token.cancel();
        }
        self.interrupt_script_statement(cx);
        cx.notify();
    }

    fn summarize(outcome: &ImportOutcome) -> String {
        let completed = outcome
            .tables
            .iter()
            .filter(|t| matches!(t.status, TableTransferStatus::Completed { .. }))
            .count();
        let skipped = outcome
            .tables
            .iter()
            .filter(|t| matches!(t.status, TableTransferStatus::Skipped))
            .count();
        let failed = outcome
            .tables
            .iter()
            .filter(|t| matches!(t.status, TableTransferStatus::Failed { .. }))
            .count();
        let rows = imported_row_count(&outcome.tables);

        crate::labels::import_summary_label(completed, rows, skipped, failed)
    }
}

/// One result row per planned table, so the user sees which tables
/// succeeded, which one failed with what error, which one a cancel stopped
/// partway, and which were never attempted (R4-002/B-007). A table never
/// attempted because an earlier one failed says so.
fn result_rows(tables: &[ImportedTable]) -> Vec<ResultRow> {
    let stopped_by_failure = tables
        .iter()
        .any(|table| matches!(table.status, TableTransferStatus::Failed { .. }));

    tables
        .iter()
        .map(|table| {
            let kind = ResultKind::of(&table.status);
            let text = if kind == ResultKind::NotAttempted && stopped_by_failure {
                crate::labels::import_not_attempted_after_failure_line(&table.source_table)
            } else {
                crate::labels::import_table_status_line(table)
            };

            ResultRow { kind, text }
        })
        .collect()
}

impl Render for ImportWizard {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.visible {
            return div().into_any_element();
        }
        self.apply_pending_file_inputs(window, cx);

        let close_entity = cx.entity().downgrade();
        let close = move |_window: &mut Window, cx: &mut App| {
            close_entity.update(cx, |this, cx| this.close(cx)).ok();
        };

        let frame = Modal::new(self.dialog_title())
            .id("import-wizard")
            .focus_handle(&self.focus_handle)
            .on_close(close)
            .key_context(ContextId::ImportWizard.as_gpui_context())
            .defer_keys_to_owner()
            .icon(AppIcon::Download)
            .width(IMPORT_WIZARD_WIDTH)
            .body(self.render_body(cx))
            .footer(self.render_footer(cx));

        // The keymap's `ImportWizard` context runs its commands through this
        // handler; the dialog hands Escape and Enter to it as well.
        div()
            .absolute()
            .inset_0()
            .on_action(cx.listener(|this, action: &RunCommand, window, cx| {
                if let Some(command) = run_command(action) {
                    this.run_import_command(command, window, cx);
                }
            }))
            .child(frame)
            .into_any_element()
    }
}

#[cfg(test)]
mod tests {
    // `use super::*` would re-glob the parent module's `use gpui::*`, and
    // combining that wildcard with `#[gpui::test]` blows rustc's macro
    // recursion limit in this crate — import only what the tests need.
    use super::{
        AppStateEntity, ImportWizard, ResultKind, RunTaskAction, TableImportConfig, WizardStep,
        resolve_run_outcome, result_rows,
    };
    use crate::migrate_wizard::source_target::shared_coordinator_tests::{
        PickerFakeConnection, connect_profile,
    };
    use dbflux_core::{CancelToken, SchemaLoadingStrategy};
    use dbflux_transfer::import::{ImportOutcome, ImportedTable};
    use dbflux_transfer::manifest::ManifestTable;
    use dbflux_transfer::{TableMappingMode, TableTransferStatus, TransferError};
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{AppContext, Entity, px};
    use uuid::Uuid;

    fn isolated_test_app_state(cx: &mut gpui::TestAppContext) -> Entity<AppStateEntity> {
        cx.update(|cx| {
            cx.new(|_| {
                let storage_runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                    .expect("isolated storage runtime");
                AppStateEntity::new_with_storage_runtime(storage_runtime)
                    .expect("test storage setup")
            })
        })
    }

    fn init_test_runtime(cx: &mut gpui::TestAppContext) {
        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(|cx| {
            let host = cx.new(|_cx| ToastHost::new());
            cx.set_global(ToastGlobal { host });
        });
    }

    /// A single-column table plan named `name` that targets an existing
    /// table, so it runs without the destructive confirmation.
    fn table_config(name: &str) -> TableImportConfig {
        let manifest_table = ManifestTable {
            schema: None,
            name: name.to_string(),
            file: format!("{name}.csv"),
            format: "csv".to_string(),
            columns: vec![dbflux_core::TransferColumn {
                name: "id".to_string(),
                type_name: Some("integer".to_string()),
                nullable: false,
                is_primary_key: true,
                kind: dbflux_core::ColumnKind::Unknown,
            }],
            row_count: 0,
            fk_order_index: 0,
            options: Default::default(),
        };
        let mut config = TableImportConfig::new(&manifest_table, true, Vec::new());
        config.mapping_mode = TableMappingMode::Existing;
        config
    }

    /// One destructive (`Recreate`) table plan — the shape that must route
    /// through the Confirm step before `confirmed_destructive` may become
    /// `true`.
    fn destructive_table_config() -> TableImportConfig {
        let manifest_table = ManifestTable {
            schema: None,
            name: "users".to_string(),
            file: "users.csv".to_string(),
            format: "csv".to_string(),
            columns: vec![dbflux_core::TransferColumn {
                name: "id".to_string(),
                type_name: Some("integer".to_string()),
                nullable: false,
                is_primary_key: true,
                kind: dbflux_core::ColumnKind::Unknown,
            }],
            row_count: 0,
            fk_order_index: 0,
            options: Default::default(),
        };
        let mut config = TableImportConfig::new(&manifest_table, true, Vec::new());
        config.mapping_mode = TableMappingMode::Recreate;
        config
    }

    /// B-003/JD-W2 regression: a destructive plan routes to the Confirm step
    /// — merely reaching it (without clicking "Yes, proceed") must NOT set
    /// `confirmed_destructive`. Before the fix this flag didn't exist and the
    /// engine gate was fed `rows.any(is_destructive)`, which is trivially
    /// true for exactly this scenario — an always-satisfied (inert) gate.
    #[gpui::test]
    fn continue_from_configure_with_a_destructive_plan_leaves_the_confirm_flag_false(
        cx: &mut gpui::TestAppContext,
    ) {
        init_test_runtime(cx);
        let app_state = isolated_test_app_state(cx);
        let wizard = cx.update(|cx| cx.new(|cx| ImportWizard::new(app_state, cx)));

        wizard.update(cx, |this, cx| {
            this.build_rows(vec![destructive_table_config()], cx);
        });
        wizard.update(cx, |this, cx| this.continue_from_configure(cx));

        let (step, confirmed) =
            cx.update(|cx| (wizard.read(cx).step, wizard.read(cx).confirmed_destructive));

        assert!(
            matches!(step, WizardStep::Confirm),
            "a destructive plan must route to the Confirm step, not start immediately"
        );
        assert!(
            !confirmed,
            "reaching the Confirm step must not itself set the confirm flag"
        );
    }

    /// B-003/JD-W2 regression: only the explicit "Yes, proceed" action may
    /// set `confirmed_destructive` — this is what `start_import` reads into
    /// `ImportOptions::destructive_confirmed`. With a live connection the run
    /// starts, and the wizard enters `Running` holding the run's task and
    /// cancel token.
    #[gpui::test]
    fn confirm_destructive_and_run_sets_the_confirm_flag_and_starts_the_run(
        cx: &mut gpui::TestAppContext,
    ) {
        init_test_runtime(cx);
        let app_state = isolated_test_app_state(cx);
        let profile_id = Uuid::new_v4();
        connect_profile(
            &app_state,
            cx,
            profile_id,
            PickerFakeConnection::new(SchemaLoadingStrategy::SingleDatabase),
            None,
        );
        let wizard = cx.update(|cx| cx.new(|cx| ImportWizard::new(app_state, cx)));

        wizard.update(cx, |this, cx| {
            this.profile_id = Some(profile_id);
            this.manifest_dir = Some(std::env::temp_dir().join("dbflux-import-wizard-no-bundle"));
            this.build_rows(vec![destructive_table_config()], cx);
            this.step = WizardStep::Confirm;
        });
        wizard.update(cx, |this, cx| this.confirm_destructive_and_run(cx));

        cx.update(|cx| {
            let wizard = wizard.read(cx);
            assert!(
                wizard.confirmed_destructive,
                "the explicit Yes-proceed action must set the confirm flag"
            );
            assert!(matches!(wizard.step, WizardStep::Running));
            assert!(wizard.cancel_token.is_some());
            assert!(wizard.active_task_id.is_some());
        });
    }

    /// When the connection is gone by the time the run starts, the wizard
    /// never enters `Running` without a task or cancel token (where Cancel
    /// would do nothing): it reports the error and returns to `Configure`.
    #[gpui::test]
    fn continue_from_configure_without_a_connection_returns_to_configure(
        cx: &mut gpui::TestAppContext,
    ) {
        init_test_runtime(cx);
        let app_state = isolated_test_app_state(cx);
        let wizard = cx.update(|cx| cx.new(|cx| ImportWizard::new(app_state.clone(), cx)));

        wizard.update(cx, |this, cx| {
            this.profile_id = Some(Uuid::new_v4());
            this.manifest_dir = Some(std::env::temp_dir());
            this.build_rows(vec![table_config("users")], cx);
            this.step = WizardStep::Configure;
        });
        wizard.update(cx, |this, cx| this.continue_from_configure(cx));

        cx.update(|cx| {
            let wizard = wizard.read(cx);
            assert!(matches!(wizard.step, WizardStep::Configure));
            assert!(!wizard.running);
            assert!(wizard.cancel_token.is_none());
            assert!(wizard.active_task_id.is_none());
            assert!(
                app_state.read(cx).tasks().recent_tasks(10).is_empty(),
                "no task may be registered for a run that never started"
            );
        });
    }

    /// The destructive path loses its connection the same way: back to
    /// `Configure`, with the confirmation cleared so the next run must be
    /// confirmed again.
    #[gpui::test]
    fn confirm_destructive_and_run_without_a_connection_returns_to_configure(
        cx: &mut gpui::TestAppContext,
    ) {
        init_test_runtime(cx);
        let app_state = isolated_test_app_state(cx);
        let wizard = cx.update(|cx| cx.new(|cx| ImportWizard::new(app_state, cx)));

        wizard.update(cx, |this, cx| {
            this.profile_id = Some(Uuid::new_v4());
            this.manifest_dir = Some(std::env::temp_dir());
            this.build_rows(vec![destructive_table_config()], cx);
            this.step = WizardStep::Confirm;
        });
        wizard.update(cx, |this, cx| this.confirm_destructive_and_run(cx));

        cx.update(|cx| {
            let wizard = wizard.read(cx);
            assert!(matches!(wizard.step, WizardStep::Configure));
            assert!(!wizard.confirmed_destructive);
            assert!(wizard.cancel_token.is_none());
            assert!(wizard.active_task_id.is_none());
        });
    }

    /// A bundle with more tables than fit in the modal keeps the table list
    /// inside a bounded scroll container that ends inside the window, rather
    /// than growing past the modal with every row.
    #[gpui::test]
    fn configure_step_scrolls_a_long_table_list(cx: &mut gpui::TestAppContext) {
        init_test_runtime(cx);
        let app_state = isolated_test_app_state(cx);

        let (_root, window) = cx.add_window_view(|window, cx| {
            let wizard = cx.new(|cx| ImportWizard::new(app_state, cx));
            wizard.update(cx, |this, cx| {
                this.open(Uuid::new_v4(), None, window, cx);
                let configs = (0..60)
                    .map(|index| table_config(&format!("table_{index}")))
                    .collect();
                this.build_rows(configs, cx);
                this.step = WizardStep::Configure;
            });
            gpui_component::Root::new(wizard, window, cx)
        });
        window.run_until_parked();

        let viewport = window.update(|window, _| window.viewport_size());
        let list = window
            .debug_bounds("import-wizard-tables")
            .expect("the configure step should render its table list");

        assert!(
            list.bottom() <= viewport.height,
            "the table list {list:?} must end inside the window {viewport:?}"
        );
        assert!(
            list.size.height < px(60.0 * 40.0),
            "sixty table rows cannot fit in {list:?}, so the list must be clipped and scroll"
        );
    }

    fn imported(name: &str, status: TableTransferStatus) -> ImportedTable {
        ImportedTable {
            source_table: name.to_string(),
            target_table: name.to_string(),
            status,
        }
    }

    fn outcome(tables: Vec<ImportedTable>, cancelled: bool) -> ImportOutcome {
        ImportOutcome {
            tables,
            warnings: Vec::new(),
            cancelled,
        }
    }

    /// A cancelled run ends its task as cancelled, never as a failure or a
    /// success, tells the user how many rows were already written, and lists
    /// each table's status with the one the cancel stopped as `Cancelled`.
    #[test]
    fn resolve_run_outcome_cancelled_run_cancels_the_task_and_reports_rows_written() {
        let result = Ok(outcome(
            vec![
                imported("users", TableTransferStatus::Completed { rows: 500 }),
                imported("orders", TableTransferStatus::Cancelled { rows: 20 }),
                imported("line_items", TableTransferStatus::NotStarted),
            ],
            true,
        ));

        let resolution = resolve_run_outcome(result);

        assert!(matches!(resolution.task_action, RunTaskAction::Cancel));
        assert!(resolution.report.is_none());
        assert!(!resolution.toast_success);
        assert_eq!(resolution.summary, "Import cancelled");
        assert_eq!(
            resolution.notes,
            vec!["520 row(s) were imported before the import stopped.".to_string()]
        );
        assert_eq!(
            resolution
                .rows
                .iter()
                .map(|row| (row.kind, row.text.as_str()))
                .collect::<Vec<_>>(),
            vec![
                (ResultKind::Completed, "users: completed (500 row(s))"),
                (ResultKind::Cancelled, "orders: cancelled after 20 row(s)"),
                (ResultKind::NotAttempted, "line_items: not attempted"),
            ],
            "the table the cancel stopped must be listed as cancelled, not completed"
        );
    }

    #[test]
    fn resolve_run_outcome_all_success_completes_the_task_and_toasts() {
        let result = Ok(outcome(
            vec![imported(
                "users",
                TableTransferStatus::Completed { rows: 3 },
            )],
            false,
        ));

        let resolution = resolve_run_outcome(result);

        assert!(matches!(resolution.task_action, RunTaskAction::Complete));
        assert!(resolution.report.is_none());
        assert!(resolution.toast_success);
        assert_eq!(
            resolution.summary,
            "Imported 1 table(s), 3 row(s) total (0 skipped)"
        );
    }

    #[test]
    fn resolve_run_outcome_table_failure_fails_the_task_and_reports_once() {
        let result = Ok(outcome(
            vec![
                imported("users", TableTransferStatus::Completed { rows: 3 }),
                imported(
                    "orders",
                    TableTransferStatus::Failed {
                        error: "constraint violation".to_string(),
                    },
                ),
            ],
            false,
        ));

        let resolution = resolve_run_outcome(result);

        match resolution.task_action {
            RunTaskAction::Fail(ref message) => {
                assert_eq!(message, "orders: constraint violation");
            }
            _ => panic!("a per-table failure must fail the task"),
        }
        assert_eq!(
            resolution.report.as_deref(),
            Some("Import failed on table 'orders': constraint violation")
        );
        assert!(!resolution.toast_success);
    }

    /// A table the run never reached after a failure says why; without a
    /// failure (a cancel) it keeps the plain line.
    #[test]
    fn result_rows_explain_a_table_the_failure_stopped_the_run_before() {
        let tables = vec![
            imported("users", TableTransferStatus::Completed { rows: 3 }),
            imported(
                "orders",
                TableTransferStatus::Failed {
                    error: "constraint violation".to_string(),
                },
            ),
            imported("items", TableTransferStatus::NotStarted),
        ];

        let rows = result_rows(&tables);

        assert_eq!(
            rows.iter().map(|row| row.kind).collect::<Vec<_>>(),
            vec![
                ResultKind::Completed,
                ResultKind::Failed,
                ResultKind::NotAttempted
            ]
        );
        assert_eq!(rows[0].text, "users: completed (3 row(s))");
        assert_eq!(rows[1].text, "orders: FAILED — constraint violation");
        assert_eq!(
            rows[2].text,
            "items: not attempted: the import stopped at the failed table"
        );

        let cancelled = result_rows(&[imported("items", TableTransferStatus::NotStarted)]);
        assert_eq!(cancelled[0].text, "items: not attempted");
    }

    #[test]
    fn resolve_run_outcome_engine_error_fails_the_task_and_reports_once() {
        let result: Result<ImportOutcome, TransferError> =
            Err(TransferError::Sink("disk full".to_string()));

        let resolution = resolve_run_outcome(result);

        assert!(matches!(resolution.task_action, RunTaskAction::Fail(_)));
        assert_eq!(
            resolution.report.as_deref(),
            Some("Import failed: sink error: disk full")
        );
        assert!(!resolution.toast_success);
    }

    /// The running step's Cancel trips the same token the engine and the
    /// Tasks panel entry share.
    #[gpui::test]
    fn cancel_run_cancels_the_running_import_token(cx: &mut gpui::TestAppContext) {
        init_test_runtime(cx);
        let app_state = isolated_test_app_state(cx);
        let wizard = cx.update(|cx| cx.new(|cx| ImportWizard::new(app_state, cx)));
        let token = CancelToken::new();

        wizard.update(cx, |this, cx| {
            this.cancel_token = Some(token.clone());
            this.cancel_run(cx);
        });

        assert!(token.is_cancelled());
    }
}
