use crate::controls::Button;
use crate::icons::AppIcon;
use crate::modals::modal::{Modal, ModalFocus, ModalVariant};
use crate::modals::parts::{modal_frame, modal_lead};
use crate::primitives::{Badge, BadgeTone};
use crate::tokens::{ChromeColors, ModalMetrics};
use dbflux_core::{
    CheckSnapshot, ColumnSnapshot, ForeignKeySnapshot, IndexSnapshot, LogErr, PrimaryKeyCheck,
    QueryTableRef, SchemaChange, UniqueSnapshot,
};
use gpui::*;
use gpui_component::ActiveTheme;

/// Width of the schema-drift dialog (P1Modals).
const SCHEMA_DRIFT_WIDTH: Pixels = px(640.0);

/// Width of the column and change-badge columns of the drift table.
const DRIFT_NAME_WIDTH: Pixels = px(140.0);
const DRIFT_NOTE_WIDTH: Pixels = px(150.0);

/// Event emitted when the user clicks "Reload table".
#[derive(Clone, Debug)]
pub struct SchemaDriftRefresh;

/// Event emitted when the user dismisses the modal (close button / ESC).
#[derive(Clone, Debug)]
pub struct SchemaDriftDismissed;

/// Modal shown when a save, delete or mutation was stopped because the
/// table's primary key changed (or the table is gone) since the grid loaded it.
///
/// It offers "Reload table" and "Cancel" only: nothing about the old key can
/// be trusted to run. Rendered as an `Entity<ModalSchemaDrift>` by the data
/// grid.
pub struct ModalSchemaDrift {
    edit: Option<EditDrift>,
    visible: bool,
    loading: bool,
    focus: ModalFocus,
}

/// Why the edit guard stopped a save, with the table it concerns.
struct EditDrift {
    table: QueryTableRef,
    change: EditDriftChange,
}

enum EditDriftChange {
    PrimaryKey {
        before: Vec<String>,
        after: Vec<String>,
    },
    TableGone,
}

impl ModalSchemaDrift {
    pub fn new(cx: &mut Context<Self>) -> Self {
        Self {
            edit: None,
            visible: false,
            loading: false,
            focus: ModalFocus::new(cx),
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    /// Open the modal: a save was stopped because `check` found
    /// the table's key changed or the table gone. Does nothing for
    /// [`PrimaryKeyCheck::Same`], which is not a drift.
    pub fn open_for_edit(
        &mut self,
        table: QueryTableRef,
        check: PrimaryKeyCheck,
        cx: &mut Context<Self>,
    ) {
        let change = match check {
            PrimaryKeyCheck::Same => return,
            PrimaryKeyCheck::Changed { before, after } => {
                EditDriftChange::PrimaryKey { before, after }
            }
            PrimaryKeyCheck::TableGone => EditDriftChange::TableGone,
        };

        self.edit = Some(EditDrift { table, change });
        self.visible = true;
        self.loading = false;
        self.focus.focus_on_next_render();
        cx.notify();
    }

    pub fn close(&mut self, cx: &mut Context<Self>) {
        self.visible = false;
        self.edit = None;
        self.loading = false;
        self.focus.restore(cx);
        cx.notify();
    }

    /// Start the reload, as the Reload table button does. Does nothing while a
    /// refresh is already running.
    pub fn refresh(&mut self, cx: &mut Context<Self>) {
        if self.loading {
            return;
        }

        self.set_loading(true, cx);
        cx.emit(SchemaDriftRefresh);
    }

    /// Dismiss the modal, as the close button and Escape do.
    pub fn dismiss(&mut self, cx: &mut Context<Self>) {
        cx.emit(SchemaDriftDismissed);
        self.close(cx);
    }

    /// Mark the modal as loading (while refresh is in progress).
    pub fn set_loading(&mut self, loading: bool, cx: &mut Context<Self>) {
        self.loading = loading;
        cx.notify();
    }
}

impl Render for ModalSchemaDrift {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.visible {
            return div().into_any_element();
        }

        self.focus.apply_pending(window, cx);

        let Some(edit) = &self.edit else {
            return div().into_any_element();
        };

        self.render_edit(edit, window, cx)
    }
}

impl ModalSchemaDrift {
    fn render_edit(
        &self,
        edit: &EditDrift,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let loading = self.loading;
        let table = format_table_ref(&edit.table);

        let mut body = div().flex().flex_col().gap(ModalMetrics::BODY_GAP);

        body = match &edit.change {
            EditDriftChange::PrimaryKey { before, after } => body
                .child(modal_lead(
                    dbflux_i18n::t!("modals.schema_drift.edit.pk_lead", table = table),
                    cx,
                ))
                .child(render_diff_table(
                    &[SchemaChange::PrimaryKeyChanged {
                        before: before.clone(),
                        after: after.clone(),
                        constraint_name: None,
                    }],
                    cx,
                )),
            EditDriftChange::TableGone => body.child(modal_lead(
                dbflux_i18n::t!("modals.schema_drift.edit.gone_lead", table = table),
                cx,
            )),
        };
        body = body.child(modal_lead(
            dbflux_i18n::t!("modals.schema_drift.edit.discard_note"),
            cx,
        ));

        let footer = div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .child(
                Button::new("drift-close", dbflux_i18n::t!("modals.schema_drift.cancel")).on_click(
                    cx.listener(|this, _event: &gpui::ClickEvent, _, cx| {
                        this.dismiss(cx);
                    }),
                ),
            )
            .child(
                Button::new(
                    "drift-reload",
                    dbflux_i18n::t!("modals.schema_drift.edit.reload"),
                )
                .primary()
                .icon(if loading {
                    AppIcon::Loader
                } else {
                    AppIcon::RefreshCcw
                })
                .disabled(loading)
                .on_click(cx.listener(|this, _event: &gpui::ClickEvent, _, cx| {
                    this.refresh(cx);
                })),
            );

        Modal::new(dbflux_i18n::t!("modals.schema_drift.edit.title"))
            .body(body)
            .footer(footer)
            .icon(AppIcon::CircleAlert)
            .icon_color(cx.theme().warning)
            .variant(ModalVariant::Default)
            .width(SCHEMA_DRIFT_WIDTH)
            .focus_handle(self.focus.handle())
            .on_close({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.dismiss(cx)).log_err();
                }
            })
            .on_confirm({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.refresh(cx)).log_err();
                }
            })
            .confirm_enabled(!loading)
            .into_any_element()
    }
}

impl EventEmitter<SchemaDriftRefresh> for ModalSchemaDrift {}
impl EventEmitter<SchemaDriftDismissed> for ModalSchemaDrift {}

fn format_table_ref(table_ref: &QueryTableRef) -> String {
    match (&table_ref.database, &table_ref.schema) {
        (Some(db), Some(schema)) => format!("{}.{}.{}", db, schema, table_ref.table),
        (None, Some(schema)) => format!("{}.{}", schema, table_ref.table),
        _ => table_ref.table.clone(),
    }
}

/// Tone of a change's badge: additions read as success, removals as danger,
/// every other change as a warning.
fn change_tone(change: &SchemaChange) -> BadgeTone {
    match change {
        SchemaChange::ColumnAdded(_)
        | SchemaChange::IndexAdded(_)
        | SchemaChange::ForeignKeyAdded(_)
        | SchemaChange::UniqueAdded(_)
        | SchemaChange::CheckAdded(_) => BadgeTone::Success,
        SchemaChange::ColumnRemoved(_)
        | SchemaChange::IndexRemoved(_)
        | SchemaChange::ForeignKeyRemoved(_)
        | SchemaChange::UniqueRemoved(_)
        | SchemaChange::CheckRemoved(_) => BadgeTone::Danger,
        SchemaChange::ColumnRenamed { .. }
        | SchemaChange::ColumnTypeChanged { .. }
        | SchemaChange::NullabilityChanged { .. }
        | SchemaChange::PrimaryKeyChanged { .. }
        | SchemaChange::ForeignKeyModified { .. }
        | SchemaChange::UniqueModified { .. }
        | SchemaChange::CheckModified { .. }
        | SchemaChange::DefaultChanged { .. } => BadgeTone::Warning,
    }
}

/// The name, cached value, current value and note of one change.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn change_cells(change: &SchemaChange) -> (String, String, String, String) {
    let dash = "\u{2014}".to_string();

    match change {
        SchemaChange::ColumnAdded(snap) => (
            snap.name.clone(),
            dash,
            snap_label(snap),
            dbflux_i18n::t!("modals.schema_drift.change.new_column"),
        ),
        SchemaChange::ColumnRemoved(snap) => (
            snap.name.clone(),
            snap_label(snap),
            dash,
            dbflux_i18n::t!("modals.schema_drift.change.removed"),
        ),
        SchemaChange::ColumnRenamed { from, to } => (
            from.clone(),
            from.clone(),
            to.clone(),
            dbflux_i18n::t!("modals.schema_drift.change.renamed"),
        ),
        SchemaChange::ColumnTypeChanged { before, after } => (
            before.name.clone(),
            snap_label(before),
            snap_label(after),
            dbflux_i18n::t!("modals.schema_drift.change.type_changed"),
        ),
        SchemaChange::NullabilityChanged {
            column,
            before,
            after,
        } => {
            let nullability = |nullable: bool| {
                if nullable {
                    dbflux_i18n::t!("modals.schema_drift.change.nullable")
                } else {
                    "NOT NULL".to_string()
                }
            };

            (
                column.clone(),
                nullability(*before),
                nullability(*after),
                dbflux_i18n::t!("modals.schema_drift.change.nullability_changed"),
            )
        }
        SchemaChange::PrimaryKeyChanged { before, after, .. } => (
            dbflux_i18n::t!("modals.schema_drift.change.primary_key"),
            before.join(", "),
            after.join(", "),
            dbflux_i18n::t!("modals.schema_drift.change.pk_changed"),
        ),
        SchemaChange::ForeignKeyAdded(fk) => (
            fk.name.clone(),
            dash,
            foreign_key_label(fk),
            dbflux_i18n::t!("modals.schema_drift.change.fk_added"),
        ),
        SchemaChange::ForeignKeyRemoved(fk) => (
            fk.name.clone(),
            foreign_key_label(fk),
            dash,
            dbflux_i18n::t!("modals.schema_drift.change.fk_removed"),
        ),
        SchemaChange::ForeignKeyModified { before, after } => (
            after.name.clone(),
            foreign_key_label(before),
            foreign_key_label(after),
            dbflux_i18n::t!("modals.schema_drift.change.fk_modified"),
        ),
        SchemaChange::UniqueAdded(unique) => (
            unique.name.clone(),
            dash,
            unique_label(unique),
            dbflux_i18n::t!("modals.schema_drift.change.unique_added"),
        ),
        SchemaChange::UniqueRemoved(unique) => (
            unique.name.clone(),
            unique_label(unique),
            dash,
            dbflux_i18n::t!("modals.schema_drift.change.unique_removed"),
        ),
        SchemaChange::UniqueModified { before, after } => (
            after.name.clone(),
            unique_label(before),
            unique_label(after),
            dbflux_i18n::t!("modals.schema_drift.change.unique_modified"),
        ),
        SchemaChange::CheckAdded(check) => (
            check.name.clone(),
            dash,
            check_label(check),
            dbflux_i18n::t!("modals.schema_drift.change.check_added"),
        ),
        SchemaChange::CheckRemoved(check) => (
            check.name.clone(),
            check_label(check),
            dash,
            dbflux_i18n::t!("modals.schema_drift.change.check_removed"),
        ),
        SchemaChange::CheckModified { before, after } => (
            after.name.clone(),
            check_label(before),
            check_label(after),
            dbflux_i18n::t!("modals.schema_drift.change.check_modified"),
        ),
        SchemaChange::DefaultChanged {
            column,
            before,
            after,
        } => (
            column.clone(),
            before.clone().unwrap_or_else(|| dash.clone()),
            after.clone().unwrap_or(dash),
            dbflux_i18n::t!("modals.schema_drift.change.default_changed"),
        ),
        SchemaChange::IndexAdded(snap) => (
            snap.name.clone(),
            dash,
            index_label(snap),
            dbflux_i18n::t!("modals.schema_drift.change.index_added"),
        ),
        SchemaChange::IndexRemoved(snap) => (
            snap.name.clone(),
            index_label(snap),
            dash,
            dbflux_i18n::t!("modals.schema_drift.change.index_removed"),
        ),
    }
}

/// One table's changes in a cut-8 frame (P1Modals): a header row over a
/// 30 px row per change with the column, its cached and current definition
/// and a badge naming the change.
fn render_diff_table(changes: &[SchemaChange], cx: &App) -> Div {
    let theme = cx.theme();
    let strong = ChromeColors::strong(theme);
    let muted = theme.muted_foreground;

    let columns =
        |row: Div, name: AnyElement, cached: AnyElement, now: AnyElement, note: AnyElement| {
            row.flex()
                .items_center()
                .h(ModalMetrics::TABLE_ROW_HEIGHT)
                .px(ModalMetrics::LIST_ROW_PADDING_X)
                .child(div().w(DRIFT_NAME_WIDTH).min_w_0().truncate().child(name))
                .child(div().flex_1().min_w_0().truncate().child(cached))
                .child(div().flex_1().min_w_0().truncate().child(now))
                .child(div().w(DRIFT_NOTE_WIDTH).flex().child(note))
        };

    let header = columns(
        div()
            .border_b_1()
            .border_color(theme.input)
            .text_size(ModalMetrics::TABLE_HEADER_FONT)
            .text_color(muted),
        dbflux_i18n::t!("modals.schema_drift.column_header").into_any_element(),
        dbflux_i18n::t!("modals.schema_drift.local_header").into_any_element(),
        dbflux_i18n::t!("modals.schema_drift.remote_header").into_any_element(),
        div().into_any_element(),
    );

    let rows = changes.iter().map(|change| {
        let (name, cached, now, note) = change_cells(change);

        columns(
            div()
                .border_b_1()
                .border_color(theme.table_row_border)
                .font_family(crate::fonts::editor_family(cx))
                .text_size(ModalMetrics::CODE_FONT),
            div().text_color(strong).child(name).into_any_element(),
            div().text_color(muted).child(cached).into_any_element(),
            div().text_color(strong).child(now).into_any_element(),
            Badge::new(note, change_tone(change)).into_any_element(),
        )
    });

    modal_frame(cx).child(header).children(rows)
}

fn snap_label(snap: &ColumnSnapshot) -> String {
    let pk = if snap.is_primary_key { " PK" } else { "" };
    let null_mark = if snap.nullable { "" } else { " NOT NULL" };
    format!("{}{}{}", snap.type_name, pk, null_mark)
}

fn foreign_key_label(fk: &ForeignKeySnapshot) -> String {
    let mut label = format!(
        "({}) \u{2192} {}({})",
        fk.columns.join(", "),
        fk.referenced_table,
        fk.referenced_columns.join(", ")
    );
    if let Some(action) = &fk.on_delete {
        label.push_str(&format!(" ON DELETE {action}"));
    }
    if let Some(action) = &fk.on_update {
        label.push_str(&format!(" ON UPDATE {action}"));
    }
    label
}

fn unique_label(unique: &UniqueSnapshot) -> String {
    format!("({})", unique.columns.join(", "))
}

fn check_label(check: &CheckSnapshot) -> String {
    check.expression.clone().unwrap_or_default()
}

fn index_label(snap: &IndexSnapshot) -> String {
    let unique = if snap.is_unique { " UNIQUE" } else { "" };
    format!("({}){}", snap.columns.join(", "), unique)
}

// ---------------------------------------------------------------------------
// Tests — catalog key resolution
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    #[test]
    fn schema_drift_keys_resolve_in_both_locales() {
        let keys = [
            "modals.schema_drift.column_header",
            "modals.schema_drift.local_header",
            "modals.schema_drift.remote_header",
            "modals.schema_drift.change.new_column",
            "modals.schema_drift.change.removed",
            "modals.schema_drift.change.type_changed",
            "modals.schema_drift.change.nullability_changed",
            "modals.schema_drift.change.pk_changed",
            "modals.schema_drift.change.fk_added",
            "modals.schema_drift.change.fk_modified",
            "modals.schema_drift.change.fk_removed",
            "modals.schema_drift.change.unique_added",
            "modals.schema_drift.change.unique_modified",
            "modals.schema_drift.change.unique_removed",
            "modals.schema_drift.change.check_added",
            "modals.schema_drift.change.check_modified",
            "modals.schema_drift.change.check_removed",
            "modals.schema_drift.change.default_changed",
            "modals.schema_drift.change.index_added",
            "modals.schema_drift.change.index_removed",
            "modals.schema_drift.change.cached",
            "modals.schema_drift.change.changed",
            "modals.schema_drift.change.primary_key",
            "modals.schema_drift.change.foreign_keys",
            "modals.schema_drift.change.nullable",
            "modals.schema_drift.cancel",
            "modals.schema_drift.edit.title",
            "modals.schema_drift.edit.pk_lead",
            "modals.schema_drift.edit.gone_lead",
            "modals.schema_drift.edit.discard_note",
            "modals.schema_drift.edit.reload",
        ];

        for key in keys {
            let en = dbflux_i18n::t!(key, locale = "en");
            let es = dbflux_i18n::t!(key, locale = "es");
            assert!(
                !en.is_empty() && !en.starts_with("en."),
                "en missing for {key}, got {en:?}"
            );
            assert!(
                !es.is_empty() && !es.starts_with("es."),
                "es missing for {key}, got {es:?}"
            );
        }
    }

    #[test]
    fn schema_drift_nullable_label_diverges_between_locales() {
        let en = dbflux_i18n::t!("modals.schema_drift.change.nullable", locale = "en");
        let es = dbflux_i18n::t!("modals.schema_drift.change.nullable", locale = "es");
        assert_eq!(en, "nullable");
        assert_eq!(es, "admite NULL");
        assert_ne!(en, es);
    }
}
