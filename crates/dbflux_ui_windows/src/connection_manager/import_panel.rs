use std::collections::{HashMap, HashSet};

use dbflux_app::portability::{
    ConfirmSummary, ExternalPersistOutcome, ImportOutcome, OwnedDestSnapshot, confirm_summary,
    default_candidate_includes, mapto_candidates, persist_external_candidate,
    toggle_candidate_include,
};
use dbflux_components::controls::{Button, Checkbox, Input, InputEvent, InputState};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::modal::{Modal, ModalFocus};
use dbflux_components::primitives::{
    BannerBlock, BannerVariant, SegmentedControl, SegmentedItem, SurfaceRole, Text, surface,
};
use dbflux_components::tokens::{FontSizes, Spacing};
use dbflux_core::secrecy::SecretString;
use dbflux_core::{AuthProfile, LocalAccess, LogErr};
use dbflux_portability::external::{
    ExternalImportCandidate, ExternalImportOutcome, ExternalImportSkip, ImportInput, ImportSource,
    importers,
};
use dbflux_portability::review::{ConnectionReview, escape};
use dbflux_portability::{
    ConflictChoice, EntryKey, ImportPlan, ParsedBundle, RequiredResolutionKind, ResolutionChoices,
};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;
use uuid::Uuid;

/// Event emitted by [`ImportConnectionsPanel`] so the connection manager can
/// switch its view back to the driver picker and refresh the sidebar.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ImportConnectionsPanelEvent {
    /// The user cancelled or pressed Back from the first step.
    Cancelled,
    /// An import run finished (fully or partially) and the user dismissed it.
    Completed,
}

/// Segment ids for the per-conflict choice control.
const CHOICE_REUSE: &str = "reuse";
const CHOICE_CREATE: &str = "create";
/// Prefix for "Map to <id>" segment ids; the destination UUID is appended.
const CHOICE_MAP_PREFIX: &str = "map:";

/// Sentinel segment id for "skip" on auth-profile required references.
const AUTH_SKIP: &str = "skip";
/// Prefix for "use destination auth profile <id>" segment ids.
const AUTH_USE_PREFIX: &str = "use:";

/// Segment id for the native DBflux bundle option in the source picker.
/// External-client options use the importer's own `id()` as their segment id.
const SOURCE_BUNDLE: &str = "bundle";

/// Which source the SelectFile step is currently configured for: the native
/// DBflux bundle format, or one of `dbflux_portability::external::importers()`
/// (identified by that importer's `id()`).
#[derive(Clone, PartialEq, Debug)]
enum ImportSourceSelection {
    Bundle,
    External(String),
}

/// Steps of the import flow. Mirrors the previous wizard's state machine, minus
/// the window chrome.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Step {
    SelectFile,
    Preview,
    Conflicts,
    RequiredReferences,
    /// Review checklist for a parsed external-client import (DBeaver, Beekeeper
    /// Studio, ...), shown instead of Preview/Conflicts/RequiredReferences since
    /// those candidates carry no conflict-resolution or required-reference state.
    ExternalReview,
    Outcome,
}

/// Result of a completed import run, rendered by reference (never `.take()`n)
/// so failure details survive every frame.
enum ImportRunResult {
    Outcome(ImportOutcome),
    Failed(String),
    /// Outcome of persisting a confirmed selection from an external-client import.
    External(ExternalPersistOutcome),
}

/// In-window connection import panel.
///
/// Lives INSIDE the connection manager window (rendered when the manager's view
/// is `View::Import`). It owns the parse -> plan -> resolve -> apply pipeline and
/// reuses the same leaf components as the export modal. All disk and crypto work
/// runs on the background executor.
pub struct ImportConnectionsPanel {
    app_state: Entity<AppStateEntity>,

    step: Step,

    // Step 1: source picker, shared by both the bundle and external flows.
    source_selection: ImportSourceSelection,

    // Step 1: external-client file(s). Plain path strings rather than
    // `InputState` entities, since these fields are Browse-only (no manual
    // path typing) and the round-trip only ever needs to store the last pick.
    external_primary_path: Option<String>,
    external_secondary_path: Option<String>,
    pending_external_primary_path: Option<String>,
    pending_external_secondary_path: Option<String>,
    external_parse_error: Option<String>,
    is_parsing_external: bool,

    // External-review products: the parsed candidates/skips and one include
    // flag per candidate, defaulting to included.
    external_candidates: Vec<ExternalImportCandidate>,
    external_skips: Vec<ExternalImportSkip>,
    external_includes: Vec<bool>,
    is_applying_external: bool,

    // Step 1: file + passphrase.
    file_input: Entity<InputState>,
    pending_file_path: Option<String>,
    /// Set when a Browse attempt found no native picker; drives a one-line muted
    /// hint so the user types the path instead of seeing a blocking error.
    native_picker_unavailable: bool,
    bundle_encrypted: bool,
    show_passphrase: bool,
    passphrase_input: Entity<InputState>,
    parse_error: Option<String>,
    is_parsing: bool,

    // Plan products. Consumed by `do_apply`; counts survive via `confirm_summary`.
    parsed_bundle: Option<ParsedBundle>,
    import_plan: Option<ImportPlan>,
    confirm_summary: Option<ConfirmSummary>,

    // Conflict resolution choices, keyed by bundle entry.
    conflict_choices: HashMap<EntryKey, ConflictChoice>,

    // Required-secret inputs, keyed by `(owner, field)`. Created in render via
    // the pending flag (needs `&mut Window`).
    secret_inputs: HashMap<(EntryKey, String), Entity<InputState>>,
    secret_values: HashMap<(EntryKey, String), String>,
    pending_provision_secrets: bool,
    // Auth-profile picks for AwsReference / AuthProfileRef resolutions.
    auth_profile_choices: HashMap<(EntryKey, String), Uuid>,
    /// The bundle connections the user allowed to reach this machine.
    allowed_connections: HashSet<EntryKey>,

    // Apply.
    is_applying: bool,
    run_result: Option<ImportRunResult>,

    dest_auth_profiles: Vec<AuthProfile>,
    /// The ones a required reference can be bound to.
    pickable_auth_profiles: Vec<AuthProfile>,

    focus: ModalFocus,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<ImportConnectionsPanelEvent> for ImportConnectionsPanel {}

impl ImportConnectionsPanel {
    pub fn new(
        app_state: Entity<AppStateEntity>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let passphrase_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder(dbflux_i18n::t!(
                    "connection_manager.import.placeholder.bundle_passphrase"
                ))
                .masked(true)
        });

        let passphrase_sub = cx.subscribe(&passphrase_input, |this, _, event: &InputEvent, cx| {
            if matches!(event, InputEvent::Change | InputEvent::Blur) {
                this.parse_error = None;
                cx.notify();
            }
        });

        let file_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder(dbflux_i18n::t!(
                "connection_manager.import.placeholder.bundle_path"
            ))
        });

        let file_sub = cx.subscribe(&file_input, |this, _, event: &InputEvent, cx| {
            if matches!(event, InputEvent::Change | InputEvent::Blur) {
                this.parse_error = None;
                cx.notify();
            }
        });

        let dest_auth_profiles = app_state.read(cx).list_auth_profiles();
        let pickable_auth_profiles = app_state.read(cx).selectable_auth_profiles();

        Self {
            app_state,
            step: Step::SelectFile,
            source_selection: ImportSourceSelection::Bundle,
            external_primary_path: None,
            external_secondary_path: None,
            pending_external_primary_path: None,
            pending_external_secondary_path: None,
            external_parse_error: None,
            is_parsing_external: false,
            external_candidates: Vec::new(),
            external_skips: Vec::new(),
            external_includes: Vec::new(),
            is_applying_external: false,
            file_input,
            pending_file_path: None,
            native_picker_unavailable: false,
            bundle_encrypted: false,
            show_passphrase: false,
            passphrase_input,
            parse_error: None,
            is_parsing: false,
            parsed_bundle: None,
            import_plan: None,
            confirm_summary: None,
            conflict_choices: HashMap::new(),
            secret_inputs: HashMap::new(),
            secret_values: HashMap::new(),
            pending_provision_secrets: false,
            auth_profile_choices: HashMap::new(),
            allowed_connections: HashSet::new(),
            is_applying: false,
            run_result: None,
            dest_auth_profiles,
            pickable_auth_profiles,
            focus: ModalFocus::new(cx),
            _subscriptions: vec![passphrase_sub, file_sub],
        }
    }

    /// Reset the panel to its first step and focus it. Called by the connection
    /// manager when switching into the import view.
    pub fn reset(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.step = Step::SelectFile;
        self.source_selection = ImportSourceSelection::Bundle;
        self.external_primary_path = None;
        self.external_secondary_path = None;
        self.pending_external_primary_path = None;
        self.pending_external_secondary_path = None;
        self.external_parse_error = None;
        self.is_parsing_external = false;
        self.external_candidates.clear();
        self.external_skips.clear();
        self.external_includes.clear();
        self.is_applying_external = false;
        self.pending_file_path = None;
        self.native_picker_unavailable = false;
        self.bundle_encrypted = false;
        self.show_passphrase = false;
        self.parse_error = None;
        self.is_parsing = false;
        self.parsed_bundle = None;
        self.import_plan = None;
        self.confirm_summary = None;
        self.forget_bundle_choices();
        self.pending_provision_secrets = false;
        self.is_applying = false;
        self.run_result = None;
        self.dest_auth_profiles = self.app_state.read(cx).list_auth_profiles();
        self.pickable_auth_profiles = self.app_state.read(cx).selectable_auth_profiles();

        self.passphrase_input
            .update(cx, |state, cx| state.set_value("", window, cx));
        self.file_input
            .update(cx, |state, cx| state.set_value("", window, cx));

        self.focus.focus(None, window, cx);
        cx.notify();
    }

    /// Drops everything the user entered or picked for one bundle.
    fn forget_bundle_choices(&mut self) {
        self.conflict_choices.clear();
        self.secret_inputs.clear();
        self.secret_values.clear();
        self.auth_profile_choices.clear();
        self.allowed_connections.clear();
    }

    /// Whether a load or an import is running. The panel cannot be dismissed
    /// until it finishes.
    fn is_busy(&self) -> bool {
        self.is_parsing || self.is_parsing_external || self.is_applying || self.is_applying_external
    }

    /// Whether the current step's primary action may run, the same condition
    /// that enables its button. On the outcome step the action is Done.
    fn can_advance(&self, cx: &App) -> bool {
        match self.step {
            Step::SelectFile => match &self.source_selection {
                ImportSourceSelection::Bundle => {
                    !self.file_input.read(cx).value().trim().is_empty() && !self.is_parsing
                }
                ImportSourceSelection::External(_) => {
                    self.external_primary_path.is_some() && !self.is_parsing_external
                }
            },
            Step::Preview | Step::Outcome => true,
            Step::Conflicts => self.all_conflicts_resolved(),
            Step::RequiredReferences => !self.is_applying,
            Step::ExternalReview => {
                !self.is_applying_external && self.external_includes.iter().any(|&v| v)
            }
        }
    }

    /// Run the current step's primary action, as its button does. Does
    /// nothing while [`Self::can_advance`] is false.
    fn advance(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.can_advance(cx) {
            return;
        }

        match self.step {
            Step::SelectFile => match self.source_selection {
                ImportSourceSelection::Bundle => self.do_parse_and_plan(window, cx),
                ImportSourceSelection::External(_) => self.do_parse_external(window, cx),
            },
            Step::Preview => self.advance_from_preview(window, cx),
            Step::Conflicts => self.advance_from_conflicts(window, cx),
            Step::RequiredReferences => self.do_apply(window, cx),
            Step::ExternalReview => self.do_apply_external(window, cx),
            Step::Outcome => self.dismiss(ImportConnectionsPanelEvent::Completed, cx),
        }
    }

    /// Dismiss the panel without importing anything more. Does nothing while
    /// a load or an import is running.
    pub fn cancel(&mut self, cx: &mut Context<Self>) {
        if self.is_busy() {
            return;
        }

        self.dismiss(ImportConnectionsPanelEvent::Cancelled, cx);
    }

    /// Hands focus back and tells the host to hide the panel.
    fn dismiss(&mut self, event: ImportConnectionsPanelEvent, cx: &mut Context<Self>) {
        self.focus.restore(cx);
        cx.emit(event);
    }

    /// Switches the source picker to the first registered external-client
    /// importer. Called by the connection manager's "Import from another
    /// client" footer button, right after `reset`.
    /// Whether another client, rather than a DBFlux bundle, is the source.
    #[cfg(test)]
    pub(super) fn external_source_selected(&self) -> bool {
        matches!(self.source_selection, ImportSourceSelection::External(_))
    }

    pub fn preselect_external_source(&mut self, cx: &mut Context<Self>) {
        if let Some(importer) = importers().into_iter().next() {
            self.source_selection = ImportSourceSelection::External(importer.id().to_string());
            cx.notify();
        }
    }

    /// Whether `importer_id`'s primary input must be read from a filesystem
    /// path rather than in-memory bytes. Beekeeper Studio's format is a SQLite
    /// database, so `rusqlite` needs to open it directly from disk (see
    /// `dbflux_portability::external::beekeeper`).
    ///
    /// `ConnectionImporter` does not expose this as trait metadata: it is a
    /// property of the format, not something a caller can discover generically,
    /// so the UI's file-picking behavior branches on the (small, fixed) set of
    /// known importer ids rather than on driver identity.
    fn external_format_uses_path_primary(importer_id: &str) -> bool {
        importer_id == "beekeeper"
    }

    /// Whether `importer_id` accepts an optional secondary file. DBeaver splits
    /// saved credentials into a companion `credentials-config.json`.
    fn external_format_has_secondary(importer_id: &str) -> bool {
        importer_id == "dbeaver"
    }

    fn selected_external_importer_id(&self) -> Option<String> {
        match &self.source_selection {
            ImportSourceSelection::External(id) => Some(id.clone()),
            ImportSourceSelection::Bundle => None,
        }
    }

    fn browse_external_file(&mut self, is_secondary: bool, cx: &mut Context<Self>) {
        if !dbflux_ui_base::file_dialog::is_native_file_dialog_available() {
            self.native_picker_unavailable = true;
            cx.notify();
            return;
        }

        let this = cx.entity().clone();
        let task = cx.background_executor().spawn(async move {
            let filter_label = if is_secondary {
                dbflux_i18n::t!("connection_manager.import.external.filter.secondary")
            } else {
                dbflux_i18n::t!("connection_manager.import.external.filter.primary")
            };

            rfd::FileDialog::new()
                .set_title(dbflux_i18n::t!(
                    "connection_manager.import.external.dialog.open_title"
                ))
                .add_filter(filter_label, &["*"])
                .pick_file()
        });

        cx.spawn(async move |_this, cx| {
            if let Some(path) = task.await {
                cx.update(|cx| {
                    this.update(cx, |this, cx| {
                        let path = path.to_string_lossy().to_string();
                        if is_secondary {
                            this.pending_external_secondary_path = Some(path);
                        } else {
                            this.pending_external_primary_path = Some(path);
                        }
                        this.external_parse_error = None;
                        cx.notify();
                    });
                });
            }
        })
        .detach();
    }

    /// Parse the selected external-client file(s) on the background executor,
    /// then advance to the review checklist.
    fn do_parse_external(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(importer_id) = self.selected_external_importer_id() else {
            return;
        };
        let Some(primary_path) = self.external_primary_path.clone() else {
            self.external_parse_error = Some(dbflux_i18n::t!(
                "connection_manager.import.external.error.choose_primary_file"
            ));
            cx.notify();
            return;
        };
        let secondary_path = self.external_secondary_path.clone();

        self.is_parsing_external = true;
        self.external_parse_error = None;
        self.run_result = None;
        window.focus(self.focus.handle(), cx);
        cx.notify();

        let this = cx.entity().clone();

        cx.spawn(async move |_this, cx| {
            let result: Result<ExternalImportOutcome, String> = cx
                .background_executor()
                .spawn(async move {
                    let primary_source = if Self::external_format_uses_path_primary(&importer_id) {
                        ImportSource::Path(std::path::PathBuf::from(&primary_path))
                    } else {
                        match std::fs::read(&primary_path) {
                            Ok(bytes) => ImportSource::Bytes(bytes),
                            Err(e) => {
                                return Err(crate::labels::import_error_cannot_read_file(
                                    &e.to_string(),
                                ));
                            }
                        }
                    };

                    let secondary_source = if Self::external_format_has_secondary(&importer_id) {
                        match secondary_path.as_ref().map(std::fs::read).transpose() {
                            Ok(bytes) => bytes.map(ImportSource::Bytes),
                            Err(e) => {
                                return Err(crate::labels::import_error_cannot_read_file(
                                    &e.to_string(),
                                ));
                            }
                        }
                    } else {
                        None
                    };

                    let input = match &secondary_source {
                        Some(secondary) => ImportInput::with_secondary(&primary_source, secondary),
                        None => ImportInput::new(&primary_source),
                    };

                    let Some(importer) = importers().into_iter().find(|i| i.id() == importer_id)
                    else {
                        return Err(crate::labels::import_error_parse_error(
                            "unknown import source",
                        ));
                    };

                    importer
                        .parse(&input)
                        .map_err(|e| crate::labels::import_error_parse_error(&e.to_string()))
                })
                .await;

            cx.update(|cx| {
                this.update(cx, |this, cx| {
                    this.is_parsing_external = false;

                    match result {
                        Ok(outcome) => {
                            this.external_includes =
                                default_candidate_includes(outcome.candidates.len());
                            this.external_candidates = outcome.candidates;
                            this.external_skips = outcome.skips;
                            this.step = Step::ExternalReview;
                        }
                        Err(e) => {
                            this.external_parse_error = Some(e);
                        }
                    }
                    cx.notify();
                });
            });
        })
        .detach();
    }

    /// Persist the user-confirmed selection of external-import candidates
    /// through the same `AppStatePersistence` seam bundle import uses, then
    /// move to the outcome step.
    fn do_apply_external(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let includes = std::mem::take(&mut self.external_includes);
        let selected: Vec<ExternalImportCandidate> = std::mem::take(&mut self.external_candidates)
            .into_iter()
            .zip(includes)
            .filter_map(|(candidate, include)| include.then_some(candidate))
            .collect();

        let app_state_entity = self.app_state.clone();
        let this = cx.entity().clone();

        self.is_applying_external = true;
        window.focus(self.focus.handle(), cx);
        cx.notify();

        cx.spawn(async move |_this, cx| {
            cx.update(|cx| {
                let outcome = app_state_entity.update(cx, |state, cx| {
                    let mut outcome = ExternalPersistOutcome::default();
                    for candidate in selected {
                        persist_external_candidate(candidate, &mut **state, &mut outcome);
                    }
                    cx.emit(dbflux_ui_base::AppStateChanged);
                    cx.notify();
                    outcome
                });

                if !outcome.secret_failures.is_empty() {
                    let count = outcome.secret_failures.len();
                    let msg = crate::labels::import_error_secret_failures_toast(count);
                    report_error(UserFacingError::new(ErrorKind::Storage, msg), cx);
                }

                this.update(cx, |this, cx| {
                    this.is_applying_external = false;
                    let succeeded = outcome.succeeded.len();
                    let has_failures = !outcome.secret_failures.is_empty()
                        || !outcome.needs_driver.is_empty()
                        || !outcome.config_failures.is_empty();

                    if !has_failures && succeeded > 0 {
                        dbflux_ui_base::toast::Toast::success(
                            crate::labels::import_status_imported_toast(succeeded),
                        )
                        .push(cx);
                    }

                    this.run_result = Some(ImportRunResult::External(outcome));
                    this.step = Step::Outcome;
                    cx.notify();
                });
            });
        })
        .detach();
    }

    fn browse_input_path(&mut self, cx: &mut Context<Self>) {
        if dbflux_ui_base::file_dialog::is_native_file_dialog_available() {
            let this = cx.entity().clone();
            let task = cx.background_executor().spawn(async move {
                rfd::FileDialog::new()
                    .set_title(dbflux_i18n::t!(
                        "connection_manager.import.dialog.open_title"
                    ))
                    .add_filter(
                        dbflux_i18n::t!("connection_manager.import.filter.toml"),
                        &["toml"],
                    )
                    .add_filter(
                        dbflux_i18n::t!("connection_manager.import.filter.all"),
                        &["*"],
                    )
                    .pick_file()
            });

            cx.spawn(async move |_this, cx| {
                if let Some(path) = task.await {
                    cx.update(|cx| {
                        this.update(cx, |this, cx| {
                            this.pending_file_path = Some(path.to_string_lossy().to_string());
                            cx.notify();
                        });
                    });
                }
            })
            .detach();
        } else {
            // No native picker: do not block with a red error — the user can
            // type the path directly. Surface only a one-line muted hint.
            self.native_picker_unavailable = true;
            cx.notify();
        }
    }

    fn dest_snapshot(&self, cx: &Context<Self>) -> OwnedDestSnapshot {
        let state = self.app_state.read(cx);
        OwnedDestSnapshot {
            auth_profiles: state.list_auth_profiles(),
            ssh_tunnels: state.ssh_tunnels().to_vec(),
            proxies: state.proxies().to_vec(),
            connections: state
                .connections()
                .values()
                .map(|c| c.profile.clone())
                .collect(),
        }
    }

    /// Parse + decrypt + plan the selected bundle on the background executor,
    /// then advance to the preview step.
    fn do_parse_and_plan(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let path = self.file_input.read(cx).value().trim().to_string();
        if path.is_empty() {
            self.parse_error = Some(dbflux_i18n::t!(
                "connection_manager.import.error.choose_file"
            ));
            cx.notify();
            return;
        }

        let passphrase = SecretString::from(self.passphrase_input.read(cx).value().to_string());
        let dest = self.dest_snapshot(cx);

        let this = cx.entity().clone();
        self.is_parsing = true;
        self.parse_error = None;
        self.run_result = None;
        window.focus(self.focus.handle(), cx);
        cx.notify();

        cx.spawn(async move |_this, cx| {
            let result: (bool, Result<(ParsedBundle, ImportPlan), String>) = cx
                .background_executor()
                .spawn(async move {
                    let bytes = match std::fs::read(&path) {
                        Ok(b) => b,
                        Err(e) => {
                            return (
                                false,
                                Err(crate::labels::import_error_cannot_read_file(&e.to_string())),
                            );
                        }
                    };

                    let mut parsed = match dbflux_portability::import::parse(&bytes) {
                        Ok(p) => p,
                        Err(e) => {
                            return (
                                false,
                                Err(crate::labels::import_error_parse_error(&e.to_string())),
                            );
                        }
                    };

                    use dbflux_portability::bundle::EncryptionMode;
                    let is_encrypted =
                        parsed.bundle.bundle.encryption == EncryptionMode::AgePassphrase;

                    use dbflux_core::secrecy::ExposeSecret;
                    if is_encrypted && passphrase.expose_secret().is_empty() {
                        return (
                            true,
                            Err(dbflux_i18n::t!(
                                "connection_manager.import.error.encrypted_needs_passphrase"
                            )),
                        );
                    }

                    if let Err(e) = dbflux_portability::import::decrypt(&mut parsed, &passphrase) {
                        use dbflux_portability::PortabilityError;
                        let msg = if e.is_encryption_unavailable() {
                            dbflux_i18n::t!(
                                "connection_manager.import.error.encryption_unavailable"
                            )
                        } else if matches!(&e, PortabilityError::Decryption(_)) {
                            dbflux_i18n::t!("connection_manager.import.error.wrong_passphrase")
                        } else {
                            crate::labels::import_error_decryption_error(&e.to_string())
                        };
                        return (is_encrypted, Err(msg));
                    }

                    let plan = dbflux_portability::import::plan(&parsed, &dest.as_ref_snapshot());
                    (is_encrypted, Ok((parsed, plan)))
                })
                .await;

            let (is_encrypted, outcome) = result;

            cx.update(|cx| {
                this.update(cx, |this, cx| {
                    this.is_parsing = false;
                    this.bundle_encrypted = is_encrypted;

                    match outcome {
                        Ok((parsed, plan)) => {
                            this.forget_bundle_choices();
                            this.confirm_summary = Some(confirm_summary(
                                &parsed,
                                &plan,
                                this.app_state.read(cx).drivers(),
                            ));

                            this.parsed_bundle = Some(parsed);
                            this.import_plan = Some(plan);
                            this.pending_provision_secrets = true;
                            this.step = Step::Preview;
                        }
                        Err(e) => {
                            this.parse_error = Some(e);
                        }
                    }
                    cx.notify();
                });
            });
        })
        .detach();
    }

    /// Create one masked input per required-secret resolution. Called from render
    /// via `pending_provision_secrets`, the only path with `&mut Window` after the
    /// async parse completes.
    fn provision_secret_inputs(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(plan) = &self.import_plan else {
            return;
        };

        let secret_keys: Vec<(EntryKey, String)> = plan
            .required_resolutions
            .iter()
            .filter(|r| matches!(r.kind, RequiredResolutionKind::Secret))
            .map(|r| (r.owner.clone(), r.field.clone()))
            .collect();

        self.secret_inputs.clear();

        for key in secret_keys {
            let key_for_sub = key.clone();

            let input = cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder(dbflux_i18n::t!(
                        "connection_manager.import.placeholder.secret_value"
                    ))
                    .masked(true)
            });

            let sub = cx.subscribe(&input, move |this, _, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change | InputEvent::Blur) {
                    let value = this
                        .secret_inputs
                        .get(&key_for_sub)
                        .map(|inp| inp.read(cx).value().to_string())
                        .unwrap_or_default();
                    this.secret_values.insert(key_for_sub.clone(), value);
                    cx.notify();
                }
            });

            self._subscriptions.push(sub);
            self.secret_inputs.insert(key, input);
        }
    }

    fn has_conflicts(&self) -> bool {
        self.import_plan
            .as_ref()
            .map(|p| !p.conflicts.is_empty())
            .unwrap_or(false)
    }

    fn has_required(&self) -> bool {
        self.import_plan
            .as_ref()
            .map(|p| !p.required_resolutions.is_empty())
            .unwrap_or(false)
    }

    fn all_conflicts_resolved(&self) -> bool {
        let Some(plan) = &self.import_plan else {
            return true;
        };
        plan.conflicts
            .iter()
            .all(|c| self.conflict_choices.contains_key(&c.key()))
    }

    /// Advance from preview to the first applicable resolution step, or straight
    /// to apply when nothing needs resolving.
    fn advance_from_preview(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.has_conflicts() {
            self.step = Step::Conflicts;
            cx.notify();
        } else if self.has_required() {
            self.step = Step::RequiredReferences;
            cx.notify();
        } else {
            self.do_apply(window, cx);
        }
    }

    fn advance_from_conflicts(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.has_required() {
            self.step = Step::RequiredReferences;
            cx.notify();
        } else {
            self.do_apply(window, cx);
        }
    }

    fn build_resolution_choices(&self) -> ResolutionChoices {
        let secret_values = self
            .secret_values
            .iter()
            .filter(|(_, value)| !value.is_empty())
            .map(|((owner, field), value)| {
                (
                    (owner.clone(), field.clone()),
                    SecretString::from(value.clone()),
                )
            })
            .collect();

        ResolutionChoices {
            conflict_choices: self.conflict_choices.clone(),
            secret_values,
            auth_profile_choices: self.auth_profile_choices.clone(),
            allowed_connections: self.allowed_connections.clone(),
        }
    }

    /// Run `apply()` on the background executor, persist through `AppState`, and
    /// move to the outcome step.
    fn do_apply(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(parsed) = self.parsed_bundle.take() else {
            return;
        };
        let Some(plan) = self.import_plan.take() else {
            return;
        };
        let choices = self.build_resolution_choices();
        let app_state_entity = self.app_state.clone();
        let this = cx.entity().clone();

        self.is_applying = true;
        window.focus(self.focus.handle(), cx);
        cx.notify();

        cx.spawn(async move |_this, cx| {
            let apply_result = cx
                .background_executor()
                .spawn(async move { dbflux_portability::import::apply(&parsed, &plan, &choices) })
                .await;

            cx.update(|cx| match apply_result {
                Err(e) => {
                    this.update(cx, |this, cx| {
                        this.is_applying = false;
                        this.run_result = Some(ImportRunResult::Failed(
                            crate::labels::import_error_import_failed(&e.to_string()),
                        ));
                        this.step = Step::Outcome;
                        cx.notify();
                    });
                }
                Ok(actions) => {
                    let outcome = app_state_entity.update(cx, |state, cx| {
                        let result =
                            dbflux_app::portability::persist_import_actions(actions, &mut **state);
                        cx.emit(dbflux_ui_base::AppStateChanged);
                        cx.notify();
                        result
                    });

                    // Only the first catch site reports through the user-error seam.
                    if !outcome.secret_failures.is_empty() {
                        let count = outcome.secret_failures.len();
                        let msg = crate::labels::import_error_secret_failures_toast(count);
                        report_error(UserFacingError::new(ErrorKind::Storage, msg), cx);
                    }

                    this.update(cx, |this, cx| {
                        this.is_applying = false;
                        let succeeded = outcome.succeeded.len();
                        let has_failures = !outcome.secret_failures.is_empty()
                            || !outcome.needs_driver.is_empty()
                            || !outcome.config_failures.is_empty()
                            || !outcome.unresolved_refs.is_empty();

                        if !has_failures {
                            dbflux_ui_base::toast::Toast::success(
                                crate::labels::import_status_imported_toast(succeeded),
                            )
                            .push(cx);
                        }

                        this.run_result = Some(ImportRunResult::Outcome(outcome));
                        this.step = Step::Outcome;
                        cx.notify();
                    });
                }
            });
        })
        .detach();
    }
}

// ---------------------------------------------------------------------------
// Render
// ---------------------------------------------------------------------------

impl Render for ImportConnectionsPanel {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if let Some(path) = self.pending_file_path.take() {
            self.file_input
                .update(cx, |state, cx| state.set_value(path, window, cx));
        }

        if let Some(path) = self.pending_external_primary_path.take() {
            self.external_primary_path = Some(path);
        }
        if let Some(path) = self.pending_external_secondary_path.take() {
            self.external_secondary_path = Some(path);
        }

        if self.pending_provision_secrets {
            self.pending_provision_secrets = false;
            self.provision_secret_inputs(window, cx);
        }

        // Masking is render-driven so the eye toggle can reveal the passphrase.
        let show_passphrase = self.show_passphrase;
        self.passphrase_input.update(cx, |state, cx| {
            state.set_masked(!show_passphrase, window, cx);
        });

        let body_content: AnyElement = match self.step {
            Step::SelectFile => self.render_select_file(cx),
            Step::Preview => self.render_preview(cx),
            Step::Conflicts => self.render_conflicts(cx),
            Step::RequiredReferences => self.render_required_references(cx),
            Step::ExternalReview => self.render_external_review(cx),
            Step::Outcome => self.render_outcome(cx),
        };

        let body = div()
            .flex()
            .flex_col()
            .gap(Spacing::MD)
            .child(body_content)
            .into_any_element();

        let shell = Modal::new(dbflux_i18n::t!("connection_manager.import.modal_title"))
            .body(body)
            .footer(self.render_footer(cx))
            .icon(AppIcon::Download)
            .width(px(640.0))
            .focus_handle(self.focus.handle())
            .on_confirm({
                let entity = cx.entity().downgrade();
                move |window, cx| {
                    entity
                        .update(cx, |this, cx| this.advance(window, cx))
                        .log_err();
                }
            })
            .confirm_enabled(self.can_advance(cx));

        // A running load or import cannot be cancelled, so the shell draws no
        // close button and ignores Escape and backdrop clicks until it ends.
        let shell = if self.is_busy() {
            shell
        } else {
            shell.on_close({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.cancel(cx)).log_err();
                }
            })
        };

        shell.into_any_element()
    }
}

impl ImportConnectionsPanel {
    /// Renders the source picker shared by the bundle and external-client
    /// flows, followed by that source's own fields.
    fn render_select_file(&self, cx: &Context<Self>) -> AnyElement {
        let theme = cx.theme().clone();

        let mut source_items = vec![SegmentedItem::new(
            SOURCE_BUNDLE,
            dbflux_i18n::t!("connection_manager.import.source.bundle"),
        )];
        for importer in importers() {
            source_items.push(SegmentedItem::new(
                importer.id().to_string(),
                importer.display_name().to_string(),
            ));
        }

        let active_source = match &self.source_selection {
            ImportSourceSelection::Bundle => SOURCE_BUNDLE.to_string(),
            ImportSourceSelection::External(id) => id.clone(),
        };

        let entity = cx.entity().clone();
        let source_control =
            SegmentedControl::new(source_items, active_source, move |selected, _window, cx| {
                let selection = if selected.as_ref() == SOURCE_BUNDLE {
                    ImportSourceSelection::Bundle
                } else {
                    ImportSourceSelection::External(selected.to_string())
                };
                entity.update(cx, |this, cx| {
                    this.source_selection = selection;
                    this.parse_error = None;
                    this.external_parse_error = None;
                    this.native_picker_unavailable = false;
                    cx.notify();
                });
            });

        let col = div().flex().flex_col().gap(Spacing::MD).child(
            div()
                .flex()
                .flex_col()
                .gap(Spacing::XS)
                .child(
                    Text::body(dbflux_i18n::t!("connection_manager.import.source.label"))
                        .color(theme.muted_foreground),
                )
                .child(source_control),
        );

        let col = match &self.source_selection {
            ImportSourceSelection::Bundle => col.child(self.render_bundle_fields(cx)),
            ImportSourceSelection::External(id) => col.child(self.render_external_fields(id, cx)),
        };

        col.into_any_element()
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render_bundle_fields(&self, cx: &Context<Self>) -> AnyElement {
        let theme = cx.theme().clone();
        let entity = cx.entity().clone();

        let browse = Button::new(
            "import-input-browse",
            dbflux_i18n::t!("connection_manager.action.browse"),
        )
        .ghost()
        .icon(AppIcon::Folder)
        .icon_only()
        .on_click(move |_event, _window, cx| {
            entity.update(cx, |this, cx| this.browse_input_path(cx));
        });

        let bundle_file_label = dbflux_i18n::t!("connection_manager.import.field.bundle_file");

        let file_row = div()
            .flex()
            .items_center()
            .gap(Spacing::XS)
            .child(
                div().flex_1().child(
                    Input::new(&self.file_input)
                        .id("import-field-bundle_file")
                        .aria_label(bundle_file_label.clone()),
                ),
            )
            .child(browse);

        let mut file_block = div()
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .child(Text::body(bundle_file_label).color(theme.muted_foreground))
            .child(file_row);

        if self.native_picker_unavailable {
            file_block = file_block.child(
                Text::caption(dbflux_i18n::t!(
                    "connection_manager.import.hint.no_native_picker"
                ))
                .font_size(FontSizes::XS),
            );
        }

        let mut col = div()
            .flex()
            .flex_col()
            .gap(Spacing::MD)
            .child(file_block)
            .child(
                Checkbox::new("import-encrypted-toggle")
                    .checked(self.bundle_encrypted)
                    .label(dbflux_i18n::t!(
                        "connection_manager.import.field.bundle_encrypted"
                    ))
                    .on_click(cx.listener(|this, checked: &bool, _, cx| {
                        this.bundle_encrypted = *checked;
                        cx.notify();
                    })),
            );

        if self.bundle_encrypted {
            let eye_icon = if self.show_passphrase {
                AppIcon::EyeOff
            } else {
                AppIcon::Eye
            };

            let toggle = Button::new("import-passphrase-eye", "")
                .ghost()
                .icon(eye_icon)
                .icon_only()
                .aria_label(if self.show_passphrase {
                    dbflux_i18n::t!("connection_manager.import.field.hide_passphrase")
                } else {
                    dbflux_i18n::t!("connection_manager.import.field.show_passphrase")
                })
                .on_click({
                    let entity = cx.entity().clone();
                    move |_event, _window, cx| {
                        entity.update(cx, |this, cx| {
                            this.show_passphrase = !this.show_passphrase;
                            cx.notify();
                        });
                    }
                });

            let passphrase_label = dbflux_i18n::t!("connection_manager.import.field.passphrase");

            col = col.child(
                div()
                    .flex()
                    .flex_col()
                    .gap(Spacing::XS)
                    .child(Text::body(passphrase_label.clone()).color(theme.muted_foreground))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(Spacing::XS)
                            .child(
                                div().flex_1().child(
                                    Input::new(&self.passphrase_input)
                                        .id("import-field-passphrase")
                                        .aria_label(passphrase_label)
                                        .secret(true),
                                ),
                            )
                            .child(toggle),
                    ),
            );
        }

        if let Some(err) = self.parse_error.clone() {
            col = col.child(BannerBlock::new(BannerVariant::Danger, err));
        }

        col.into_any_element()
    }

    fn render_external_fields(&self, importer_id: &str, cx: &Context<Self>) -> AnyElement {
        let theme = cx.theme().clone();
        let has_secondary = Self::external_format_has_secondary(importer_id);

        let primary_label = self.external_primary_path.clone().unwrap_or_else(|| {
            dbflux_i18n::t!("connection_manager.import.external.field.primary_file")
        });

        let entity = cx.entity().clone();
        let primary_browse = Button::new(
            "import-external-primary-browse",
            dbflux_i18n::t!("connection_manager.action.browse"),
        )
        .ghost()
        .icon(AppIcon::Folder)
        .icon_only()
        .on_click(move |_event, _window, cx| {
            entity.update(cx, |this, cx| this.browse_external_file(false, cx));
        });

        let mut col = div()
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .child(
                Text::body(dbflux_i18n::t!(
                    "connection_manager.import.external.field.primary_file"
                ))
                .color(theme.muted_foreground),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::XS)
                    .child(
                        div()
                            .flex_1()
                            .text_size(FontSizes::SM)
                            .text_color(theme.foreground)
                            .child(primary_label),
                    )
                    .child(primary_browse),
            );

        if has_secondary {
            let secondary_label = self.external_secondary_path.clone().unwrap_or_else(|| {
                dbflux_i18n::t!("connection_manager.import.external.field.secondary_file")
            });

            let entity = cx.entity().clone();
            let secondary_browse = Button::new(
                "import-external-secondary-browse",
                dbflux_i18n::t!("connection_manager.action.browse"),
            )
            .ghost()
            .icon(AppIcon::Folder)
            .icon_only()
            .on_click(move |_event, _window, cx| {
                entity.update(cx, |this, cx| this.browse_external_file(true, cx));
            });

            col = col
                .child(
                    Text::body(dbflux_i18n::t!(
                        "connection_manager.import.external.field.secondary_file"
                    ))
                    .color(theme.muted_foreground),
                )
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap(Spacing::XS)
                        .child(
                            div()
                                .flex_1()
                                .text_size(FontSizes::SM)
                                .text_color(theme.foreground)
                                .child(secondary_label),
                        )
                        .child(secondary_browse),
                )
                .child(
                    Text::caption(dbflux_i18n::t!(
                        "connection_manager.import.external.hint.secondary_optional"
                    ))
                    .font_size(FontSizes::XS),
                );
        }

        if self.native_picker_unavailable {
            col = col.child(
                Text::caption(dbflux_i18n::t!(
                    "connection_manager.import.hint.no_native_picker"
                ))
                .font_size(FontSizes::XS),
            );
        }

        if let Some(err) = self.external_parse_error.clone() {
            col = col.child(BannerBlock::new(BannerVariant::Danger, err));
        }

        col.into_any_element()
    }

    fn render_external_review(&self, cx: &Context<Self>) -> AnyElement {
        let theme = cx.theme().clone();

        let mut col = div().flex().flex_col().gap(Spacing::SM).child(
            Text::body(dbflux_i18n::t!(
                "connection_manager.import.external.review.intro"
            ))
            .color(theme.muted_foreground),
        );

        if !self.external_skips.is_empty() {
            let body = self
                .external_skips
                .iter()
                .map(|skip| {
                    if skip.name.is_empty() {
                        skip.reason.clone()
                    } else {
                        format!("\"{}\": {}", skip.name, skip.reason)
                    }
                })
                .collect::<Vec<_>>()
                .join("\n");

            col = col.child(
                BannerBlock::new(
                    BannerVariant::Warning,
                    crate::labels::import_external_review_skips_intro(self.external_skips.len()),
                )
                .with_body(body),
            );
        }

        for (index, candidate) in self.external_candidates.iter().enumerate() {
            col = col.child(self.render_external_candidate_row(index, candidate, cx));
        }

        col.into_any_element()
    }

    fn render_external_candidate_row(
        &self,
        index: usize,
        candidate: &ExternalImportCandidate,
        cx: &Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme().clone();
        let included = self.external_includes.get(index).copied().unwrap_or(false);

        let host_summary = crate::labels::import_external_host_summary(&candidate.config);
        let kind_label = candidate.kind.display_name();
        let candidate_label = format!("{} — {kind_label}", candidate.name);

        let secret_status = if let Some(reason) = &candidate.secret_skip_reason {
            reason.clone()
        } else if candidate.secret.is_some() {
            dbflux_i18n::t!("connection_manager.import.external.secret.will_store")
        } else {
            dbflux_i18n::t!("connection_manager.import.external.secret.none")
        };

        surface(SurfaceRole::Raised, cx)
            .w_full()
            .px(Spacing::SM)
            .py(Spacing::XS)
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .id(SharedString::from(format!(
                "import-external-candidate-{index}"
            )))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::XS)
                    .child(
                        Checkbox::new(SharedString::from(format!(
                            "import-external-candidate-toggle-{index}"
                        )))
                        .checked(included)
                        .aria_label(candidate_label.clone())
                        .on_click(cx.listener(
                            move |this, _checked: &bool, _, cx| {
                                toggle_candidate_include(&mut this.external_includes, index);
                                cx.notify();
                            },
                        )),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .child(
                                div()
                                    .text_size(FontSizes::SM)
                                    .text_color(theme.foreground)
                                    .child(candidate_label),
                            )
                            .child(Text::caption(host_summary).font_size(FontSizes::XS)),
                    ),
            )
            .child(Text::caption(secret_status).font_size(FontSizes::XS))
            .into_any_element()
    }

    fn render_preview(&self, cx: &Context<Self>) -> AnyElement {
        let theme = cx.theme().clone();
        let Some(summary) = self.confirm_summary.as_ref() else {
            return div().into_any_element();
        };

        let mut counts = surface(SurfaceRole::Raised, cx)
            .w_full()
            .px(Spacing::SM)
            .py(Spacing::XS)
            .flex()
            .flex_col()
            .gap(Spacing::XS);

        for line in [
            crate::labels::import_preview_count_connections(summary.connection_count),
            crate::labels::import_preview_count_auth_profiles(summary.auth_profile_count),
            crate::labels::import_preview_count_ssh_tunnels(summary.ssh_tunnel_count),
            crate::labels::import_preview_count_proxies(summary.proxy_count),
        ] {
            counts = counts.child(
                div()
                    .text_size(FontSizes::SM)
                    .text_color(theme.foreground)
                    .child(line),
            );
        }

        let mut col = div()
            .flex()
            .flex_col()
            .gap(Spacing::SM)
            .child(
                Text::body(dbflux_i18n::t!("connection_manager.import.preview.intro"))
                    .color(theme.muted_foreground),
            )
            .child(counts);

        if summary.conflict_count > 0 {
            col = col.child(BannerBlock::new(
                BannerVariant::Warning,
                crate::labels::import_preview_conflicts_banner(summary.conflict_count),
            ));
        }

        if summary.required_resolution_count > 0 {
            col = col.child(BannerBlock::new(
                BannerVariant::Info,
                crate::labels::import_preview_required_banner(summary.required_resolution_count),
            ));
        }

        if summary.has_driver_not_installed {
            col = col.child(BannerBlock::new(
                BannerVariant::Warning,
                dbflux_i18n::t!("connection_manager.import.preview.driver_not_installed_banner"),
            ));
        }

        col = self.render_review_banners(col, &summary.reviews, cx);

        col.into_any_element()
    }

    /// Names every hook and outside value reference the bundle carries, per
    /// connection, so nothing that runs or reads local data on connect is
    /// imported unseen, and offers each connection's opt-in under its list.
    fn render_review_banners(
        &self,
        mut col: gpui::Div,
        reviews: &[ConnectionReview],
        cx: &Context<Self>,
    ) -> gpui::Div {
        if reviews.iter().any(|review| !review.hooks.is_empty()) {
            col = col.child(
                BannerBlock::new(
                    BannerVariant::Warning,
                    dbflux_i18n::t!("connection_manager.import.preview.hooks_disabled_banner"),
                )
                .with_body(dbflux_i18n::t!(
                    "connection_manager.import.preview.hooks_disabled_body"
                )),
            );
        }

        if reviews
            .iter()
            .any(|review| !permission_lines(review, &self.dest_auth_profiles).is_empty())
        {
            col = col.child(
                Text::caption(dbflux_i18n::t!(
                    "connection_manager.import.preview.value_refs_hint"
                ))
                .font_size(FontSizes::XS),
            );
        }

        for (position, review) in reviews.iter().enumerate() {
            if !review.hooks.is_empty() {
                let lines = review
                    .hooks
                    .iter()
                    .map(|hook| format!("{} · {} · {}", hook.phase, hook.kind, hook.detail))
                    .collect::<Vec<_>>()
                    .join("\n");

                col = col.child(
                    BannerBlock::new(
                        BannerVariant::Warning,
                        dbflux_i18n::t!(
                            "connection_manager.import.preview.hooks_title",
                            name = review.name.as_str()
                        ),
                    )
                    .with_pre(lines),
                );
            }

            col = self.render_value_ref_choice(col, position, review, cx);
        }

        col
    }

    fn render_value_ref_choice(
        &self,
        col: gpui::Div,
        position: usize,
        review: &ConnectionReview,
        cx: &Context<Self>,
    ) -> gpui::Div {
        let lines = permission_lines(review, &self.dest_auth_profiles);
        if lines.is_empty() {
            return col;
        }

        let title = match review.host.as_deref() {
            Some(host) => dbflux_i18n::t!(
                "connection_manager.import.preview.value_refs_title_host",
                name = review.name.as_str(),
                host = host
            ),
            None => dbflux_i18n::t!(
                "connection_manager.import.preview.value_refs_title",
                name = review.name.as_str()
            ),
        };
        let key = review.key.clone();

        col.child(BannerBlock::new(BannerVariant::Warning, title).with_pre(lines))
            .child(
                Checkbox::new(SharedString::from(format!("import-allow-refs-{position}")))
                    .checked(self.allowed_connections.contains(&key))
                    .label(dbflux_i18n::t!(
                        "connection_manager.import.preview.allow_value_refs",
                        name = review.name.as_str()
                    ))
                    .on_click(cx.listener(move |this, checked: &bool, _, cx| {
                        if *checked {
                            this.allowed_connections.insert(key.clone());
                        } else {
                            this.allowed_connections.remove(&key);
                        }
                        cx.notify();
                    })),
            )
    }

    fn render_conflicts(&self, cx: &Context<Self>) -> AnyElement {
        let theme = cx.theme().clone();
        let Some(plan) = &self.import_plan else {
            return div().into_any_element();
        };

        let dest = self.dest_snapshot(cx);

        let mut col = div().flex().flex_col().gap(Spacing::SM).child(
            Text::body(dbflux_i18n::t!("connection_manager.import.conflicts.intro"))
                .color(theme.muted_foreground),
        );

        for conflict in &plan.conflicts {
            col = col.child(self.render_conflict_row(conflict, &dest, cx));
        }

        col.into_any_element()
    }

    fn render_conflict_row(
        &self,
        conflict: &dbflux_portability::ProfileConflict,
        dest: &OwnedDestSnapshot,
        cx: &Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme().clone();

        let kind_label = crate::labels::import_conflict_kind_label(conflict.kind);

        let candidates = mapto_candidates(conflict.kind, dest);
        let current = self.conflict_choices.get(&conflict.key()).cloned();

        let mut items = vec![
            SegmentedItem::new(
                CHOICE_REUSE,
                dbflux_i18n::t!("connection_manager.import.action.reuse_existing"),
            ),
            SegmentedItem::new(
                CHOICE_CREATE,
                dbflux_i18n::t!("connection_manager.import.action.create_new"),
            ),
        ];
        for (candidate_id, candidate_name) in &candidates {
            items.push(SegmentedItem::new(
                format!("{CHOICE_MAP_PREFIX}{candidate_id}"),
                crate::labels::import_action_map_to(candidate_name),
            ));
        }

        let active = match &current {
            Some(ConflictChoice::Reuse) => CHOICE_REUSE.to_string(),
            Some(ConflictChoice::CreateNew) => CHOICE_CREATE.to_string(),
            Some(ConflictChoice::MapTo(id)) => format!("{CHOICE_MAP_PREFIX}{id}"),
            None => String::new(),
        };

        let conflict_key = conflict.key();
        let entity = cx.entity().clone();
        let control = SegmentedControl::new(items, active, move |selected, _window, cx| {
            let choice = parse_conflict_choice(selected.as_ref());
            let conflict_key = conflict_key.clone();
            entity.update(cx, |this, cx| {
                if let Some(choice) = choice {
                    this.conflict_choices.insert(conflict_key, choice);
                    cx.notify();
                }
            });
        });

        surface(SurfaceRole::Raised, cx)
            .w_full()
            .px(Spacing::SM)
            .py(Spacing::XS)
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .id(SharedString::from(format!(
                "import-conflict-{:?}-{}",
                conflict.kind, conflict.bundle_local_id
            )))
            .child(
                div()
                    .text_size(FontSizes::SM)
                    .text_color(theme.foreground)
                    .child(crate::labels::import_conflicts_row_label(
                        &kind_label,
                        &conflict.bundle_name,
                        &conflict.existing_name,
                    )),
            )
            .child(control)
            .into_any_element()
    }

    fn render_required_references(&self, cx: &Context<Self>) -> AnyElement {
        let theme = cx.theme().clone();
        let Some(plan) = &self.import_plan else {
            return div().into_any_element();
        };

        let mut col = div().flex().flex_col().gap(Spacing::SM).child(
            Text::body(dbflux_i18n::t!("connection_manager.import.required.intro"))
                .color(theme.muted_foreground),
        );

        for resolution in &plan.required_resolutions {
            col = col.child(self.render_required_row(resolution, cx));
        }

        col.into_any_element()
    }

    fn render_required_row(
        &self,
        resolution: &dbflux_portability::RequiredResolution,
        cx: &Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme().clone();
        let key = (resolution.owner.clone(), resolution.field.clone());

        let mut row = surface(SurfaceRole::Raised, cx)
            .w_full()
            .px(Spacing::SM)
            .py(Spacing::XS)
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .id(SharedString::from(format!(
                "import-required-{:?}-{}-{}",
                resolution.owner.kind, resolution.owner.local_id, resolution.field
            )));

        match &resolution.kind {
            RequiredResolutionKind::Secret => {
                let secret_label = crate::labels::import_required_secret_label(
                    &resolution.owner_name,
                    &resolution.field,
                );

                row = row
                    .child(
                        div()
                            .text_size(FontSizes::SM)
                            .text_color(theme.foreground)
                            .child(secret_label.clone()),
                    )
                    .child(
                        Text::caption(dbflux_i18n::t!(
                            "connection_manager.import.hint.leave_empty_skip"
                        ))
                        .font_size(FontSizes::XS),
                    );

                if let Some(input) = self.secret_inputs.get(&key) {
                    row = row.child(
                        Input::new(input)
                            .id(SharedString::from(format!(
                                "import-field-secret-{:?}-{}-{}",
                                resolution.owner.kind, resolution.owner.local_id, resolution.field
                            )))
                            .aria_label(secret_label)
                            .secret(true),
                    );
                }
            }

            RequiredResolutionKind::AwsReference { provider_id, name } => {
                let matching: Vec<(Uuid, String)> = self
                    .pickable_auth_profiles
                    .iter()
                    .filter(|p| &p.provider_id == provider_id)
                    .map(|p| (p.id, p.name.clone()))
                    .collect();

                row = row.child(
                    div()
                        .text_size(FontSizes::SM)
                        .text_color(theme.foreground)
                        .child(crate::labels::import_required_aws_reference_label(
                            name,
                            provider_id,
                            &resolution.owner_name,
                        )),
                );

                row = row.child(self.auth_choice_block(&key, &matching, cx));
            }

            RequiredResolutionKind::AuthProfileRef => {
                let all_dest: Vec<(Uuid, String)> = self
                    .pickable_auth_profiles
                    .iter()
                    .map(|p| (p.id, p.name.clone()))
                    .collect();

                row = row.child(
                    div()
                        .text_size(FontSizes::SM)
                        .text_color(theme.foreground)
                        .child(crate::labels::import_required_auth_profile_ref_label(
                            &resolution.owner_name,
                            &resolution.field,
                        )),
                );

                row = row.child(self.auth_choice_block(&key, &all_dest, cx));
            }
        }

        row.into_any_element()
    }

    /// Build a "Skip / Use <profile>" picker block for an auth-profile resolution.
    fn auth_choice_block(
        &self,
        key: &(EntryKey, String),
        candidates: &[(Uuid, String)],
        cx: &Context<Self>,
    ) -> AnyElement {
        if candidates.is_empty() {
            return Text::caption(dbflux_i18n::t!(
                "connection_manager.import.required.no_matching_auth_profile"
            ))
            .font_size(FontSizes::XS)
            .into_any_element();
        }

        let current = self.auth_profile_choices.get(key).copied();

        let mut items = vec![SegmentedItem::new(
            AUTH_SKIP,
            dbflux_i18n::t!("connection_manager.import.action.skip"),
        )];
        for (id, name) in candidates {
            items.push(SegmentedItem::new(
                format!("{AUTH_USE_PREFIX}{id}"),
                crate::labels::import_action_use_profile(name),
            ));
        }

        let active = match current {
            Some(id) => format!("{AUTH_USE_PREFIX}{id}"),
            None => AUTH_SKIP.to_string(),
        };

        let key_for_cb = key.clone();
        let entity = cx.entity().clone();
        let control = SegmentedControl::new(items, active, move |selected, _window, cx| {
            let key = key_for_cb.clone();
            let pick = parse_auth_choice(selected.as_ref());
            entity.update(cx, |this, cx| {
                match pick {
                    Some(id) => {
                        this.auth_profile_choices.insert(key, id);
                    }
                    None => {
                        this.auth_profile_choices.remove(&key);
                    }
                }
                cx.notify();
            });
        });

        div()
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .child(
                Text::caption(dbflux_i18n::t!(
                    "connection_manager.import.hint.select_profile_or_skip"
                ))
                .font_size(FontSizes::XS),
            )
            .child(control)
            .into_any_element()
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render_outcome(&self, cx: &Context<Self>) -> AnyElement {
        let theme = cx.theme().clone();

        let mut col = div().flex().flex_col().gap(Spacing::SM);

        match self.run_result.as_ref() {
            None => {
                col = col.child(
                    Text::body(dbflux_i18n::t!("connection_manager.import.status.complete"))
                        .color(theme.foreground),
                );
            }
            Some(ImportRunResult::Failed(msg)) => {
                col = col.child(
                    BannerBlock::new(
                        BannerVariant::Danger,
                        dbflux_i18n::t!("connection_manager.import.banner.failed"),
                    )
                    .with_body(msg.clone()),
                );
            }
            Some(ImportRunResult::Outcome(outcome)) => {
                if !outcome.succeeded.is_empty() {
                    col = col.child(BannerBlock::new(
                        BannerVariant::Success,
                        crate::labels::import_outcome_succeeded(outcome.succeeded.len()),
                    ));
                }

                if let Some(banner) = adjusted_connections_banner(outcome) {
                    col = col.child(banner);
                }

                if !outcome.needs_driver.is_empty() {
                    let body = outcome
                        .needs_driver
                        .iter()
                        .map(|(name, driver)| {
                            format!("\"{}\" (driver: {})", escape(name), escape(driver))
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    col = col.child(
                        BannerBlock::new(
                            BannerVariant::Warning,
                            crate::labels::import_outcome_needs_driver(outcome.needs_driver.len()),
                        )
                        .with_body(body),
                    );
                }

                if !outcome.config_failures.is_empty() {
                    let body = outcome
                        .config_failures
                        .iter()
                        .map(|(name, reason)| format!("\"{}\": {}", escape(name), escape(reason)))
                        .collect::<Vec<_>>()
                        .join("\n");
                    col = col.child(
                        BannerBlock::new(
                            BannerVariant::Warning,
                            crate::labels::import_outcome_config_failures(
                                outcome.config_failures.len(),
                            ),
                        )
                        .with_body(body),
                    );
                }

                if !outcome.unresolved_refs.is_empty() {
                    let body = outcome
                        .unresolved_refs
                        .iter()
                        .map(|name| format!("\"{}\"", escape(name)))
                        .collect::<Vec<_>>()
                        .join("\n");
                    col = col.child(
                        BannerBlock::new(
                            BannerVariant::Warning,
                            crate::labels::import_outcome_unresolved_refs(
                                outcome.unresolved_refs.len(),
                            ),
                        )
                        .with_body(body),
                    );
                }

                if !outcome.secret_failures.is_empty() {
                    col = col.child(BannerBlock::new(
                        BannerVariant::Warning,
                        crate::labels::import_outcome_secret_failures(
                            outcome.secret_failures.len(),
                        ),
                    ));
                }
            }
            Some(ImportRunResult::External(outcome)) => {
                if !outcome.succeeded.is_empty() {
                    col = col.child(BannerBlock::new(
                        BannerVariant::Success,
                        crate::labels::import_outcome_succeeded(outcome.succeeded.len()),
                    ));
                }

                if !outcome.needs_driver.is_empty() {
                    let body = outcome
                        .needs_driver
                        .iter()
                        .map(|(name, driver)| {
                            format!("\"{}\" (driver: {})", escape(name), escape(driver))
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    col = col.child(
                        BannerBlock::new(
                            BannerVariant::Warning,
                            crate::labels::import_outcome_needs_driver(outcome.needs_driver.len()),
                        )
                        .with_body(body),
                    );
                }

                if !outcome.config_failures.is_empty() {
                    let body = outcome
                        .config_failures
                        .iter()
                        .map(|(name, reason)| format!("\"{}\": {}", escape(name), escape(reason)))
                        .collect::<Vec<_>>()
                        .join("\n");
                    col = col.child(
                        BannerBlock::new(
                            BannerVariant::Warning,
                            crate::labels::import_outcome_config_failures(
                                outcome.config_failures.len(),
                            ),
                        )
                        .with_body(body),
                    );
                }

                if !outcome.secret_failures.is_empty() {
                    col = col.child(BannerBlock::new(
                        BannerVariant::Warning,
                        crate::labels::import_outcome_secret_failures(
                            outcome.secret_failures.len(),
                        ),
                    ));
                }
            }
        }

        col.into_any_element()
    }

    fn render_footer(&self, cx: &Context<Self>) -> AnyElement {
        let left = match self.step {
            Step::SelectFile => Button::new(
                "import-cancel",
                dbflux_i18n::t!("connection_manager.import.action.cancel"),
            )
            .ghost()
            .disabled(self.is_busy())
            .on_click(cx.listener(|this, _: &gpui::ClickEvent, _, cx| {
                this.cancel(cx);
            })),
            Step::Preview => Button::new(
                "import-back",
                dbflux_i18n::t!("connection_manager.import.action.back"),
            )
            .ghost()
            .on_click(cx.listener(|this, _: &gpui::ClickEvent, _, cx| {
                this.step = Step::SelectFile;
                cx.notify();
            })),
            Step::Conflicts => Button::new(
                "import-back",
                dbflux_i18n::t!("connection_manager.import.action.back"),
            )
            .ghost()
            .on_click(cx.listener(|this, _: &gpui::ClickEvent, _, cx| {
                this.step = Step::Preview;
                cx.notify();
            })),
            Step::RequiredReferences => Button::new(
                "import-back",
                dbflux_i18n::t!("connection_manager.import.action.back"),
            )
            .ghost()
            .on_click(cx.listener(|this, _: &gpui::ClickEvent, _, cx| {
                this.step = if this.has_conflicts() {
                    Step::Conflicts
                } else {
                    Step::Preview
                };
                cx.notify();
            })),
            Step::ExternalReview => Button::new(
                "import-back",
                dbflux_i18n::t!("connection_manager.import.action.back"),
            )
            .ghost()
            .on_click(cx.listener(|this, _: &gpui::ClickEvent, _, cx| {
                this.step = Step::SelectFile;
                cx.notify();
            })),
            Step::Outcome => Button::new(
                "import-done",
                dbflux_i18n::t!("connection_manager.import.action.done"),
            )
            .ghost()
            .on_click(cx.listener(|this, _: &gpui::ClickEvent, _, cx| {
                this.dismiss(ImportConnectionsPanelEvent::Completed, cx);
            })),
        };

        let primary = self.render_primary_button(cx);

        div()
            .flex()
            .w_full()
            .items_center()
            .justify_between()
            .child(left)
            .when_some(primary, |el, btn| el.child(btn))
            .into_any_element()
    }

    fn render_primary_button(&self, cx: &Context<Self>) -> Option<AnyElement> {
        let (id, label) = match self.step {
            Step::SelectFile => {
                let is_busy = match &self.source_selection {
                    ImportSourceSelection::Bundle => self.is_parsing,
                    ImportSourceSelection::External(_) => self.is_parsing_external,
                };
                let label = if is_busy {
                    dbflux_i18n::t!("connection_manager.import.status.loading")
                } else {
                    dbflux_i18n::t!("connection_manager.import.action.load")
                };
                ("import-load", label)
            }
            Step::Preview => (
                "import-preview-next",
                dbflux_i18n::t!("connection_manager.import.action.continue_"),
            ),
            Step::Conflicts => (
                "import-conflicts-next",
                dbflux_i18n::t!("connection_manager.import.action.continue_"),
            ),
            Step::RequiredReferences => {
                let label = if self.is_applying {
                    dbflux_i18n::t!("connection_manager.import.status.importing")
                } else {
                    dbflux_i18n::t!("connection_manager.import.action.import")
                };
                ("import-required-apply", label)
            }
            Step::ExternalReview => {
                let included_count = self.external_includes.iter().filter(|&&v| v).count();
                let label = if self.is_applying_external {
                    dbflux_i18n::t!("connection_manager.import.status.importing")
                } else {
                    crate::labels::import_external_action_import_selected(included_count)
                };
                ("import-external-apply", label)
            }
            Step::Outcome => return None,
        };

        Some(
            Button::new(id, label)
                .primary()
                .disabled(!self.can_advance(cx))
                .on_click(cx.listener(|this, _: &gpui::ClickEvent, window, cx| {
                    this.advance(window, cx);
                }))
                .into_any_element(),
        )
    }
}

/// What the user is asked to allow for one connection, a line per field.
fn permission_lines(review: &ConnectionReview, auth_profiles: &[AuthProfile]) -> String {
    let references = review
        .value_refs
        .iter()
        .filter(|value_ref| value_ref.reads_outside_bundle)
        .map(|value_ref| {
            format!(
                "{} ← {}: {}",
                value_ref.key, value_ref.source, value_ref.target
            )
        });
    let local_access = review.local_access.iter().map(|line| {
        let (source, text) = match line.access {
            LocalAccess::RunsOnConnect => (
                dbflux_i18n::t!("connection_manager.import.preview.source_runs_on_connect"),
                line.text.clone(),
            ),
            LocalAccess::MachineCredentials => (
                dbflux_i18n::t!("connection_manager.import.preview.source_machine_credentials"),
                line.text.clone(),
            ),
            LocalAccess::CustomEndpoint => (
                dbflux_i18n::t!("connection_manager.import.preview.source_custom_endpoint"),
                line.text.clone(),
            ),
            LocalAccess::NotALocalFile => (
                dbflux_i18n::t!("connection_manager.import.preview.source_not_a_local_file"),
                line.text.clone(),
            ),
            // A profile bound by id reads better by its name.
            LocalAccess::AuthProfile => (
                dbflux_i18n::t!("connection_manager.import.preview.source_auth_profile"),
                auth_profiles
                    .iter()
                    .find(|profile| profile.id.to_string() == line.text)
                    .map_or_else(|| line.text.clone(), |profile| escape(&profile.name)),
            ),
        };
        format!("{} ← {source}: {text}", line.key)
    });

    references
        .chain(local_access)
        .collect::<Vec<_>>()
        .join("\n")
}

/// One line per connection that was imported with less than the bundle asked
/// for: fields left empty, driver defaults used and unreadable references.
fn adjusted_connection_lines(outcome: &ImportOutcome) -> Vec<String> {
    let line = |name: &str, detail: String| format!("\"{}\": {}", escape(name), escape(&detail));

    let empty = outcome.omitted_value_refs.iter().map(|(name, fields)| {
        let fields = fields.join(", ");
        line(
            name,
            dbflux_i18n::t!(
                "connection_manager.import.outcome.omitted_refs.left_empty",
                fields = fields.as_str()
            ),
        )
    });
    let defaulted = outcome.defaulted_fields.iter().map(|(name, fields)| {
        let fields = fields
            .iter()
            .map(|(field, value)| format!("{field} = {value}"))
            .collect::<Vec<_>>()
            .join(", ");
        line(
            name,
            dbflux_i18n::t!(
                "connection_manager.import.outcome.omitted_refs.defaulted",
                fields = fields.as_str()
            ),
        )
    });
    let malformed = outcome.malformed_value_refs.iter().map(|(name, fields)| {
        let fields = fields.join(", ");
        line(
            name,
            dbflux_i18n::t!(
                "connection_manager.import.outcome.omitted_refs.malformed",
                fields = fields.as_str()
            ),
        )
    });

    empty.chain(defaulted).chain(malformed).collect()
}

/// Names the connections imported with less than the bundle asked for.
fn adjusted_connections_title(outcome: &ImportOutcome) -> String {
    let count = outcome.adjusted_connections.len();
    if count == 1 {
        dbflux_i18n::t!(
            "connection_manager.import.outcome.omitted_refs.one",
            count = count
        )
    } else {
        dbflux_i18n::t!(
            "connection_manager.import.outcome.omitted_refs.many",
            count = count
        )
    }
}

fn adjusted_connections_banner(outcome: &ImportOutcome) -> Option<BannerBlock> {
    let mut lines = adjusted_connection_lines(outcome);
    if lines.is_empty() {
        return None;
    }

    let title = adjusted_connections_title(outcome);
    lines.push(dbflux_i18n::t!(
        "connection_manager.import.outcome.omitted_refs.fill_fields"
    ));

    Some(BannerBlock::new(BannerVariant::Info, title).with_body(lines.join("\n")))
}

/// Parse a conflict-choice segment id back into a `ConflictChoice`.
fn parse_conflict_choice(id: &str) -> Option<ConflictChoice> {
    if id == CHOICE_REUSE {
        return Some(ConflictChoice::Reuse);
    }
    if id == CHOICE_CREATE {
        return Some(ConflictChoice::CreateNew);
    }
    if let Some(uuid_str) = id.strip_prefix(CHOICE_MAP_PREFIX)
        && let Ok(uuid) = Uuid::parse_str(uuid_str)
    {
        return Some(ConflictChoice::MapTo(uuid));
    }
    None
}

/// Parse an auth-choice segment id; `None` means "skip".
fn parse_auth_choice(id: &str) -> Option<Uuid> {
    id.strip_prefix(AUTH_USE_PREFIX)
        .and_then(|uuid_str| Uuid::parse_str(uuid_str).ok())
}

#[cfg(test)]
mod tests {
    /// Every `connection_manager.import.*` key this panel resolves directly via
    /// `dbflux_i18n::t!`, including the plural `.one`/`.many` variants. Keys backed
    /// by `crate::labels` helpers are exercised separately by `labels.rs`'s own
    /// test module, but every leaf key they resolve is still listed here so this
    /// slice's key coverage is self-contained in one place.
    const IMPORT_PANEL_KEYS: &[&str] = &[
        "connection_manager.import.placeholder.bundle_passphrase",
        "connection_manager.import.placeholder.bundle_path",
        "connection_manager.import.placeholder.secret_value",
        "connection_manager.import.dialog.open_title",
        "connection_manager.import.filter.toml",
        "connection_manager.import.filter.all",
        "connection_manager.import.error.choose_file",
        "connection_manager.import.error.cannot_read_file",
        "connection_manager.import.error.parse_error",
        "connection_manager.import.error.encrypted_needs_passphrase",
        "connection_manager.import.error.encryption_unavailable",
        "connection_manager.import.error.wrong_passphrase",
        "connection_manager.import.error.decryption_error",
        "connection_manager.import.error.import_failed",
        "connection_manager.import.error.secret_failures_toast.one",
        "connection_manager.import.error.secret_failures_toast.many",
        "connection_manager.import.field.bundle_file",
        "connection_manager.import.field.bundle_encrypted",
        "connection_manager.import.field.passphrase",
        "connection_manager.import.field.show_passphrase",
        "connection_manager.import.field.hide_passphrase",
        "connection_manager.import.hint.no_native_picker",
        "connection_manager.import.preview.value_refs_title",
        "connection_manager.import.preview.value_refs_title_host",
        "connection_manager.import.preview.value_refs_hint",
        "connection_manager.import.preview.allow_value_refs",
        "connection_manager.import.outcome.omitted_refs.one",
        "connection_manager.import.outcome.omitted_refs.many",
        "connection_manager.import.outcome.omitted_refs.fill_fields",
        "connection_manager.import.outcome.omitted_refs.left_empty",
        "connection_manager.import.outcome.omitted_refs.defaulted",
        "connection_manager.import.outcome.omitted_refs.malformed",
        "connection_manager.import.preview.source_runs_on_connect",
        "connection_manager.import.preview.source_auth_profile",
        "connection_manager.import.preview.source_machine_credentials",
        "connection_manager.import.preview.source_custom_endpoint",
        "connection_manager.import.preview.source_not_a_local_file",
        "connection_manager.import.hint.leave_empty_skip",
        "connection_manager.import.hint.select_profile_or_skip",
        "connection_manager.import.modal_title",
        "connection_manager.import.preview.intro",
        "connection_manager.import.preview.count.connections.one",
        "connection_manager.import.preview.count.connections.many",
        "connection_manager.import.preview.count.auth_profiles.one",
        "connection_manager.import.preview.count.auth_profiles.many",
        "connection_manager.import.preview.count.ssh_tunnels.one",
        "connection_manager.import.preview.count.ssh_tunnels.many",
        "connection_manager.import.preview.count.proxies.one",
        "connection_manager.import.preview.count.proxies.many",
        "connection_manager.import.preview.conflicts_banner.one",
        "connection_manager.import.preview.conflicts_banner.many",
        "connection_manager.import.preview.required_banner.one",
        "connection_manager.import.preview.required_banner.many",
        "connection_manager.import.preview.driver_not_installed_banner",
        "connection_manager.import.conflict_kind.auth_profile",
        "connection_manager.import.conflict_kind.ssh_tunnel",
        "connection_manager.import.conflict_kind.proxy",
        "connection_manager.import.conflict_kind.connection",
        "connection_manager.import.conflicts.intro",
        "connection_manager.import.conflicts.row_label",
        "connection_manager.import.required.intro",
        "connection_manager.import.required.secret_label",
        "connection_manager.import.required.aws_reference_label",
        "connection_manager.import.required.auth_profile_ref_label",
        "connection_manager.import.required.no_matching_auth_profile",
        "connection_manager.import.status.complete",
        "connection_manager.import.status.loading",
        "connection_manager.import.status.importing",
        "connection_manager.import.status.imported_toast.one",
        "connection_manager.import.status.imported_toast.many",
        "connection_manager.import.banner.failed",
        "connection_manager.import.outcome.succeeded.one",
        "connection_manager.import.outcome.succeeded.many",
        "connection_manager.import.outcome.needs_driver.one",
        "connection_manager.import.outcome.needs_driver.many",
        "connection_manager.import.outcome.config_failures.one",
        "connection_manager.import.outcome.config_failures.many",
        "connection_manager.import.outcome.unresolved_refs.one",
        "connection_manager.import.outcome.unresolved_refs.many",
        "connection_manager.import.outcome.secret_failures.one",
        "connection_manager.import.outcome.secret_failures.many",
        "connection_manager.import.action.reuse_existing",
        "connection_manager.import.action.create_new",
        "connection_manager.import.action.map_to",
        "connection_manager.import.action.skip",
        "connection_manager.import.action.use_profile",
        "connection_manager.import.action.cancel",
        "connection_manager.import.action.back",
        "connection_manager.import.action.done",
        "connection_manager.import.action.load",
        "connection_manager.import.action.continue_",
        "connection_manager.import.action.import",
        "connection_manager.import.source.label",
        "connection_manager.import.source.bundle",
        "connection_manager.import.external.dialog.open_title",
        "connection_manager.import.external.filter.primary",
        "connection_manager.import.external.filter.secondary",
        "connection_manager.import.external.field.primary_file",
        "connection_manager.import.external.field.secondary_file",
        "connection_manager.import.external.hint.secondary_optional",
        "connection_manager.import.external.error.choose_primary_file",
        "connection_manager.import.external.review.intro",
        "connection_manager.import.external.review.skips_intro.one",
        "connection_manager.import.external.review.skips_intro.many",
        "connection_manager.import.external.secret.will_store",
        "connection_manager.import.external.secret.none",
        "connection_manager.import.external.action.import_selected.one",
        "connection_manager.import.external.action.import_selected.many",
    ];

    #[test]
    fn import_panel_keys_resolve_in_both_locales() {
        for locale in ["en", "es"] {
            for key in IMPORT_PANEL_KEYS {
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
    fn import_panel_keys_diverge_between_locales() {
        // "Proxy" is a proper noun kept identical in both locales, matching the
        // convention already used for other proxy-facing keys in this catalog.
        const UNTRANSLATED: &[&str] = &["connection_manager.import.conflict_kind.proxy"];

        for key in IMPORT_PANEL_KEYS {
            if UNTRANSLATED.contains(key) {
                continue;
            }

            let english = dbflux_i18n::t!(key, locale = "en");
            let spanish = dbflux_i18n::t!(key, locale = "es");

            assert_ne!(
                english, spanish,
                "key {key} did not diverge between locales"
            );
        }
    }

    #[test]
    fn conflict_kind_labels_are_exhaustive_over_the_enum() {
        use dbflux_portability::ConflictKind;

        for kind in [
            ConflictKind::AuthProfile,
            ConflictKind::SshTunnel,
            ConflictKind::Proxy,
            ConflictKind::Connection,
        ] {
            let label = crate::labels::import_conflict_kind_label(kind);
            assert!(!label.is_empty(), "{kind:?} resolved an empty label");
        }
    }
}

#[cfg(test)]
mod keyboard_tests {
    // Explicit imports rather than the parent glob: combining `use super::*`
    // with `#[gpui::test]` sends the gpui_macros expansion into unbounded
    // recursion.
    use super::{ImportConnectionsPanel, ImportConnectionsPanelEvent, Step};
    use dbflux_portability::EntryKey;
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::modals::test_host::{click_backdrop, has_focus, host_modal};
    use gpui::{AppContext as _, Entity, FocusHandle, TestAppContext, VisualTestContext};
    use std::cell::RefCell;
    use std::rc::Rc;

    #[gpui::test]
    fn parsing_another_bundle_forgets_secrets_and_choices(cx: &mut TestAppContext) {
        let path =
            std::env::temp_dir().join(format!("dbflux-import-test-{}.toml", uuid::Uuid::new_v4()));
        std::fs::write(
            &path,
            "[bundle]\ncreated_at = \"2026-11-03T00:00:00Z\"\ndbflux_version = \"t\"\n\
             encryption = \"none\"\nformat_version = 1\n",
        )
        .expect("write bundle");
        let (panel, _, window, _) = open_panel(cx);

        window.update(|window, cx| {
            panel.update(cx, |panel, cx| {
                let owner = EntryKey::connection("c");
                let key = (owner.clone(), "password".to_string());
                panel.secret_values.insert(key.clone(), "typed".to_string());
                panel.auth_profile_choices.insert(key, uuid::Uuid::new_v4());
                panel
                    .conflict_choices
                    .insert(owner.clone(), dbflux_portability::ConflictChoice::Reuse);
                panel.allowed_connections.insert(owner);
                panel.file_input.update(cx, |input, cx| {
                    input.set_value(path.display().to_string(), window, cx)
                });
                panel.do_parse_and_plan(window, cx);
            });
        });
        window.run_until_parked();
        std::fs::remove_file(&path).expect("remove bundle");

        window.update(|_, cx| {
            let panel = panel.read(cx);
            assert!(panel.parsed_bundle.is_some(), "{:?}", panel.parse_error);
            assert!(panel.secret_values.is_empty());
            assert!(panel.auth_profile_choices.is_empty());
            assert!(panel.conflict_choices.is_empty());
            assert!(panel.allowed_connections.is_empty());
        });
    }

    type Events = Rc<RefCell<Vec<ImportConnectionsPanelEvent>>>;

    /// Shows the panel on its first step, as the connection manager does.
    fn open_panel(
        cx: &mut TestAppContext,
    ) -> (
        Entity<ImportConnectionsPanel>,
        FocusHandle,
        &mut VisualTestContext,
        Events,
    ) {
        cx.update(dbflux_components::theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let app_state = cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("in-memory storage"),
            )
            .expect("app state")
        });

        let (panel, outside, window) = host_modal(cx, move |window, cx| {
            ImportConnectionsPanel::new(app_state, window, cx)
        });

        let events: Events = Rc::default();
        window.update(|window, cx| {
            let sink = events.clone();
            cx.subscribe(&panel, move |_, event: &ImportConnectionsPanelEvent, _| {
                sink.borrow_mut().push(event.clone());
            })
            .detach();

            panel.update(cx, |panel, cx| panel.reset(window, cx));
        });
        window.run_until_parked();

        (panel, outside, window, events)
    }

    fn update_panel(
        window: &mut VisualTestContext,
        panel: &Entity<ImportConnectionsPanel>,
        change: impl FnOnce(&mut ImportConnectionsPanel),
    ) {
        window.update(|_, cx| {
            panel.update(cx, |panel, cx| {
                change(panel);
                cx.notify();
            });
        });
        window.run_until_parked();
    }

    #[gpui::test]
    fn enter_loads_only_once_a_file_is_chosen(cx: &mut TestAppContext) {
        let (panel, _outside, window, events) = open_panel(cx);

        window.simulate_keystrokes("enter");
        assert!(window.update(|_, cx| panel.read(cx).parse_error.is_none()));

        window.update(|window, cx| {
            let input = panel.read(cx).file_input.clone();
            input.update(cx, |state, cx| {
                state.set_value("/nonexistent/bundle.toml", window, cx)
            });
        });
        window.run_until_parked();
        window.simulate_keystrokes("enter");
        window.run_until_parked();

        // The file does not exist, so loading fails; the error proves Enter
        // started the load.
        let (step, parse_error) = window.update(|_, cx| {
            let panel = panel.read(cx);
            (panel.step, panel.parse_error.clone())
        });
        assert_eq!(step, Step::SelectFile);
        assert!(parse_error.is_some());
        assert!(events.borrow().is_empty());
    }

    #[gpui::test]
    fn enter_on_the_outcome_step_is_done(cx: &mut TestAppContext) {
        let (panel, _outside, window, events) = open_panel(cx);
        update_panel(window, &panel, |panel| panel.step = Step::Outcome);

        window.simulate_keystrokes("enter");

        assert_eq!(
            events.borrow().as_slice(),
            [ImportConnectionsPanelEvent::Completed]
        );
    }

    #[gpui::test]
    fn escape_cancels_and_gives_focus_back(cx: &mut TestAppContext) {
        let (_panel, outside, window, events) = open_panel(cx);

        window.simulate_keystrokes("escape");

        assert_eq!(
            events.borrow().as_slice(),
            [ImportConnectionsPanelEvent::Cancelled]
        );
        assert!(has_focus(window, &outside));
    }

    #[gpui::test]
    fn a_backdrop_click_cancels(cx: &mut TestAppContext) {
        let (_panel, _outside, window, events) = open_panel(cx);

        click_backdrop(window);

        assert_eq!(
            events.borrow().as_slice(),
            [ImportConnectionsPanelEvent::Cancelled]
        );
    }

    #[gpui::test]
    fn a_running_load_ignores_escape_and_the_backdrop(cx: &mut TestAppContext) {
        let (panel, _outside, window, events) = open_panel(cx);
        update_panel(window, &panel, |panel| panel.is_parsing = true);

        window.simulate_keystrokes("escape");
        click_backdrop(window);

        assert!(events.borrow().is_empty());
    }
}

/// The per-connection opt-in for bundle references that read this machine.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod value_ref_choice {
    // Explicit imports rather than a parent glob: combining `use super::*` with
    // `#[gpui::test]` sends the gpui_macros expansion into unbounded recursion.
    use super::{ImportConnectionsPanel, ImportRunResult, Step};
    use crate::connection_manager::ConnectionManagerWindow;
    use crate::keyboard_coverage::CONNECTION_MANAGER;
    use dbflux_components::accessibility::accessible_name;
    use dbflux_core::{ConnectionProfile, DbConfig};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::keyboard_coverage::{
        Coverage, FrameCapture, KeyboardPath, MODAL_CHROME, SurfaceRegistry,
    };
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
    use std::cell::OnceCell;
    use std::path::PathBuf;
    use uuid::Uuid;

    const IMPORT_PREVIEW: SurfaceRegistry = SurfaceRegistry {
        name: "import preview",
        contexts: &[dbflux_app::keymap::ContextId::Modal],
        entries: &[
            ("import-allow-refs-*", KeyboardPath::TabStop),
            ("import-back", KeyboardPath::TabStop),
            (
                "import-preview-next",
                KeyboardPath::Command(dbflux_app::keymap::Command::Execute),
            ),
        ],
    };

    /// A bundle file in its own temporary directory, removed when dropped.
    struct BundleFile {
        directory: PathBuf,
    }

    impl BundleFile {
        fn new() -> Self {
            let connection = |name: &str, extra: &str| {
                format!(
                    r#"
    [[connections]]
    driver_id = "postgres"
    include_hooks = false
    include_settings_overrides = false
    kind = "Postgres"
    local_id = "{name}"
    name = "{name}"

    [connections.fields]
    database = "app"
    host = "HOST_VAR"
    port = "5432"
    user = "USER_VAR"

    [connections.value_refs.password]
    source = "file"
    path = "/nonexistent/dbflux-import-test"
    {extra}"#
                )
            };
            let host_ref =
                "\n[connections.value_refs.host]\nsource = \"env\"\nkey = \"HOST_VAR\"\n";
            let text = format!(
                "[bundle]\ncreated_at = \"2026-11-03T00:00:00Z\"\ndbflux_version = \"test\"\n\
                 encryption = \"none\"\nformat_version = 1\n{}{}",
                connection("first", host_ref),
                connection("second", ""),
            );

            let directory =
                std::env::temp_dir().join(format!("dbflux-import-refs-{}", Uuid::new_v4()));
            std::fs::create_dir(&directory).expect("temp directory");
            std::fs::write(directory.join("bundle.toml"), text).expect("write bundle");

            Self { directory }
        }

        fn path(&self) -> String {
            self.directory.join("bundle.toml").display().to_string()
        }
    }

    impl Drop for BundleFile {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.directory) {
                log::warn!("could not remove the test bundle directory: {error}");
            }
        }
    }

    /// The connection manager under the component `Root`, as the app opens it:
    /// `Root` is what answers Tab.
    fn open_manager(
        cx: &mut TestAppContext,
    ) -> (Entity<ConnectionManagerWindow>, &mut VisualTestContext) {
        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host });
        });
        let app_state = cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("in-memory storage"),
            )
            .expect("app state")
        });

        let opened = OnceCell::new();
        let (_root, window) = cx.add_window_view(|window, cx| {
            let manager = cx.new(|cx| ConnectionManagerWindow::new(app_state, window, cx));
            assert!(opened.set(manager.clone()).is_ok(), "one window");
            gpui_component::Root::new(manager, window, cx)
        });
        let manager = opened.get().expect("manager").clone();
        window.update(|window, cx| {
            let handle = manager.read(cx).focus_handle.clone();
            window.focus(&handle, cx);
        });
        window.run_until_parked();

        (manager, window)
    }

    /// A whole key press: GPUI activates a focused control when the key is released.
    fn press_space(window: &mut VisualTestContext) {
        let keystroke = gpui::Keystroke::parse("space").expect("keystroke");
        window.simulate_event(gpui::KeyDownEvent {
            keystroke: keystroke.clone(),
            is_held: false,
            prefer_character_input: false,
        });
        window.simulate_event(gpui::KeyUpEvent { keystroke });
        window.run_until_parked();
    }

    fn preview<'a>(
        cx: &'a mut TestAppContext,
        bundle: &BundleFile,
    ) -> (
        Entity<ConnectionManagerWindow>,
        Entity<ImportConnectionsPanel>,
        &'a mut VisualTestContext,
    ) {
        let (manager, window) = open_manager(cx);
        window.simulate_keystrokes("i");
        window.run_until_parked();

        let panel = window.update(|_, cx| manager.read(cx).import_panel.clone());
        let path = bundle.path();
        window.update(|window, cx| {
            let input = panel.read(cx).file_input.clone();
            input.update(cx, |state, cx| state.set_value(path, window, cx));
        });
        window.run_until_parked();
        window.simulate_keystrokes("enter");
        window.run_until_parked();
        assert!(window.update(|_, cx| panel.read(cx).step == Step::Preview));

        (manager, panel, window)
    }

    fn imported(
        panel: &Entity<ImportConnectionsPanel>,
        window: &mut VisualTestContext,
    ) -> Vec<ConnectionProfile> {
        let mut profiles =
            window.update(|_, cx| panel.read(cx).app_state.read(cx).profiles().to_vec());
        profiles.sort_by(|a, b| a.name.cmp(&b.name));
        profiles
    }

    fn host(profile: &ConnectionProfile) -> &str {
        let DbConfig::Postgres { host, .. } = &profile.config else {
            panic!("a postgres profile, got {:?}", profile.config);
        };
        host
    }

    fn continue_import(panel: &Entity<ImportConnectionsPanel>, window: &mut VisualTestContext) {
        window.update(|window, cx| {
            panel.update(cx, |panel, cx| panel.advance(window, cx));
        });
        window.run_until_parked();
        assert!(window.update(|_, cx| panel.read(cx).step == Step::Outcome));
    }

    #[gpui::test]
    fn without_a_choice_the_connections_import_with_those_fields_empty(cx: &mut TestAppContext) {
        let bundle = BundleFile::new();
        let (_manager, panel, window) = preview(cx, &bundle);
        assert!(window.update(|_, cx| panel.read(cx).allowed_connections.is_empty()));

        continue_import(&panel, window);

        let omitted = window.update(|_, cx| match &panel.read(cx).run_result {
            Some(ImportRunResult::Outcome(outcome)) => outcome.omitted_value_refs.clone(),
            _ => panic!("a bundle import outcome"),
        });
        assert_eq!(
            omitted,
            [
                (
                    "first".to_string(),
                    vec!["host".to_string(), "password".to_string()]
                ),
                ("second".to_string(), vec!["password".to_string()]),
            ]
        );

        let profiles = imported(&panel, window);
        assert_eq!(profiles.len(), 2);
        assert!(profiles.iter().all(|profile| profile.value_refs.is_empty()));
        assert_eq!(host(&profiles[0]), "", "the host reference was not allowed");
        assert_eq!(
            host(&profiles[1]),
            "HOST_VAR",
            "a plain field is unaffected"
        );
    }

    #[gpui::test]
    fn each_checkbox_is_named_and_toggles_from_the_keyboard(cx: &mut TestAppContext) {
        let bundle = BundleFile::new();
        let (_manager, panel, window) = preview(cx, &bundle);
        let capture = FrameCapture::observe(window);
        let frame = capture.frame(window);

        for (index, name) in ["first", "second"].into_iter().enumerate() {
            assert_eq!(
                accessible_name(&frame, &format!("import-allow-refs-{index}")),
                Some(dbflux_i18n::t!(
                    "connection_manager.import.preview.allow_value_refs",
                    name = name
                )),
            );
        }
        // The driver list stays drawn behind the dialog.
        Coverage::new(IMPORT_PREVIEW)
            .with_surface(MODAL_CHROME)
            .with_surface(CONNECTION_MANAGER)
            .assert_covered(&frame);

        let allowed = |window: &mut VisualTestContext| {
            window.update(|_, cx| {
                let mut allowed: Vec<String> = panel
                    .read(cx)
                    .allowed_connections
                    .iter()
                    .map(|key| key.local_id.clone())
                    .collect();
                allowed.sort_unstable();
                allowed
            })
        };

        // Focus order: the close button in the header, then the list top to bottom.
        window.simulate_keystrokes("tab");
        window.simulate_keystrokes("tab");
        press_space(window);
        assert_eq!(allowed(window), ["first"]);

        window.simulate_keystrokes("tab");
        press_space(window);
        assert_eq!(allowed(window), ["first", "second"]);

        press_space(window);
        assert_eq!(allowed(window), ["first"]);

        continue_import(&panel, window);

        let profiles = imported(&panel, window);
        assert_eq!(profiles.len(), 2);
        assert_eq!(profiles[0].value_refs.len(), 2);
        assert_eq!(host(&profiles[0]), "HOST_VAR");
        assert!(profiles[1].value_refs.is_empty());
    }
}

#[cfg(test)]
mod outcome_tests {
    use super::{adjusted_connection_lines, adjusted_connections_title, permission_lines};
    use dbflux_app::portability::ImportOutcome;
    use dbflux_core::LocalAccess;
    use dbflux_portability::review::{ConnectionReview, LocalAccessReview};

    #[test]
    fn permission_lines_name_startup_text_and_the_local_auth_profile() {
        let profile = dbflux_core::AuthProfile {
            id: uuid::Uuid::new_v4(),
            name: "work".to_string(),
            provider_id: "p".to_string(),
            fields: Default::default(),
            secret_fields: Default::default(),
            enabled: true,
            read_only: true,
            dangling_origin: None,
        };
        let line = |key: &str, access, text: String| LocalAccessReview {
            key: key.to_string(),
            access,
            text,
        };
        let review = ConnectionReview {
            key: dbflux_portability::EntryKey::connection("c"),
            name: "n".to_string(),
            host: None,
            hooks: Vec::new(),
            value_refs: Vec::new(),
            local_access: vec![
                line("init_sql", LocalAccess::RunsOnConnect, "SELECT 1".into()),
                line(
                    "auth_profile_id",
                    LocalAccess::AuthProfile,
                    profile.id.to_string(),
                ),
            ],
        };

        let lines = permission_lines(&review, std::slice::from_ref(&profile));

        assert_eq!(
            lines,
            "init_sql ← runs on connect: SELECT 1\nauth_profile_id ← auth profile: work"
        );
    }

    #[test]
    fn the_banner_counts_connections_that_share_a_name_apart() {
        let same = || ("same".to_string(), vec!["host".to_string()]);
        let outcome = ImportOutcome {
            omitted_value_refs: vec![same(), same()],
            adjusted_connections: [uuid::Uuid::new_v4(), uuid::Uuid::new_v4()].into(),
            ..Default::default()
        };

        let title = dbflux_i18n::t!(
            "connection_manager.import.outcome.omitted_refs.many",
            count = 2
        );
        assert_eq!(adjusted_connections_title(&outcome), title);
    }

    #[test]
    fn result_lines_escape_text_from_the_bundle() {
        let hostile = "a\nb\u{202e}".to_string();
        let outcome = ImportOutcome {
            omitted_value_refs: vec![(hostile.clone(), vec![hostile.clone()])],
            defaulted_fields: vec![(hostile.clone(), vec![(hostile.clone(), hostile.clone())])],
            malformed_value_refs: vec![(hostile.clone(), vec![hostile])],
            ..Default::default()
        };

        let lines = adjusted_connection_lines(&outcome);

        assert_eq!(lines.len(), 3);
        for line in lines {
            assert!(!line.contains(['\n', '\u{202e}']), "{line:?}");
            assert!(line.contains("a\\u{a}b\\u{202e}"), "{line:?}");
        }
    }
}
