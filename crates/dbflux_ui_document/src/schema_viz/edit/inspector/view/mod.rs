//! The inspector island of the schema designer, mounted in the workspace
//! rail while the diagram is in Edit mode. It draws the table the diagram has
//! selected from the document's designer session and sends every edit back to
//! the document; the cursor, the open edits and the form live there, so the
//! keyboard and the pointer drive the same state.

use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use dbflux_app::keymap::{Command, ContextId};
use dbflux_components::controls::{
    Button, Checkbox, Dropdown, DropdownItem, DropdownSelectionChanged, Input, InputEvent,
    InputState,
};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Icon, Text};
use dbflux_components::tokens::{ChromeColors, FontSizes, SchemaInspectorMetrics, Spacing, ui};
use dbflux_schema_viz::designer::{PendingMarker, REFERENTIAL_ACTIONS};
use dbflux_ui_base::keymap::shortcut_label;

use super::form::{ConstraintForm, FormField, action_index};
use super::gating::ColumnControl;
use super::keyboard::CHOOSER_KINDS;
use super::model::{ColumnRow, ConstraintClass, ConstraintRow, TableModel};
use super::state::{CellField, RowTarget};
use crate::schema_viz::SchemaVizDocument;
use crate::schema_viz::edit::{marker_chip, marker_color, marker_label};
use crate::schema_viz::inspector::SchemaInspectorEvent;

pub(super) fn key_hint(command: Command) -> Option<SharedString> {
    shortcut_label(ContextId::SchemaInspector, command)
}

pub(in crate::schema_viz) struct EditInspector {
    document: WeakEntity<SchemaVizDocument>,
    focus_handle: FocusHandle,
    cell_input: Option<Entity<InputState>>,
    name_input: Option<Entity<InputState>>,
    expression_input: Option<Entity<InputState>>,
    ref_table: Entity<Dropdown>,
    ref_table_labels: Vec<String>,
    on_delete: Entity<Dropdown>,
    on_update: Entity<Dropdown>,
    synced_serial: u64,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<SchemaInspectorEvent> for EditInspector {}

impl Focusable for EditInspector {
    fn focus_handle(&self, _cx: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

fn action_dropdown(id: &'static str) -> Dropdown {
    Dropdown::new(id)
        .items(
            REFERENTIAL_ACTIONS
                .iter()
                .map(|action| DropdownItem::new(*action))
                .collect(),
        )
        .mono_label(true)
}

impl EditInspector {
    pub(in crate::schema_viz) fn new(
        document: WeakEntity<SchemaVizDocument>,
        cx: &mut Context<Self>,
    ) -> Self {
        let ref_table = cx.new(|_| Dropdown::new("schema-inspector-form-table").mono_label(true));
        let on_delete = cx.new(|_| action_dropdown("schema-inspector-form-on-delete"));
        let on_update = cx.new(|_| action_dropdown("schema-inspector-form-on-update"));

        let mut subscriptions = Vec::new();
        subscriptions.push(cx.subscribe(
            &ref_table,
            |this, _, event: &DropdownSelectionChanged, cx| {
                this.update_document(cx, |document, cx| {
                    document.form_set_ref_table(event.index, cx);
                });
            },
        ));
        subscriptions.push(cx.subscribe(
            &on_delete,
            |this, _, event: &DropdownSelectionChanged, cx| {
                this.update_document(cx, |document, cx| {
                    document.form_set_action(true, event.index, cx);
                });
            },
        ));
        subscriptions.push(cx.subscribe(
            &on_update,
            |this, _, event: &DropdownSelectionChanged, cx| {
                this.update_document(cx, |document, cx| {
                    document.form_set_action(false, event.index, cx);
                });
            },
        ));

        Self {
            document,
            focus_handle: cx.focus_handle(),
            cell_input: None,
            name_input: None,
            expression_input: None,
            ref_table,
            ref_table_labels: Vec::new(),
            on_delete,
            on_update,
            synced_serial: u64::MAX,
            _subscriptions: subscriptions,
        }
    }

    fn update_document(
        &self,
        cx: &mut Context<Self>,
        update: impl FnOnce(&mut SchemaVizDocument, &mut Context<SchemaVizDocument>),
    ) {
        if let Some(document) = self.document.upgrade() {
            document.update(cx, update);
        }
    }

    fn ensure_inputs(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.cell_input.is_some() {
            return;
        }
        let mut keep = Vec::new();
        let mut make =
            |window: &mut Window,
             cx: &mut Context<Self>,
             on_text: fn(&mut SchemaVizDocument, &str, &mut Context<SchemaVizDocument>),
             placeholder: String| {
                let input = cx.new(|cx| InputState::new(window, cx).placeholder(placeholder));
                let watched = input.clone();
                keep.push(cx.subscribe_in(
                    &input,
                    window,
                    move |this: &mut Self, _, event: &InputEvent, _window, cx| match event {
                        InputEvent::Change => {
                            // The widget still holds the text of the edit that
                            // just ended until the next render moves it; what
                            // it reports now is not what the user typed into
                            // the edit that is open.
                            let synced = this.document.upgrade().is_some_and(|document| {
                                document.read(cx).edit.inspector.text_serial == this.synced_serial
                            });
                            if !synced {
                                return;
                            }
                            let text = watched.read(cx).value().to_string();
                            this.update_document(cx, |document, cx| on_text(document, &text, cx));
                        }
                        InputEvent::PressEnter {
                            secondary: false, ..
                        } => {
                            this.update_document(cx, |document, cx| {
                                document.press_enter_in_text(cx)
                            });
                        }
                        InputEvent::Blur => {
                            this.update_document(cx, |document, cx| document.blur_text(cx));
                        }
                        _ => {}
                    },
                ));
                input
            };

        let cell = make(
            window,
            cx,
            |document, text, _| document.set_cell_text(text),
            dbflux_i18n::t!("document.schema_viz.edit.inspector.placeholder.value"),
        );
        let name = make(
            window,
            cx,
            |document, text, cx| document.form_set_text(text, cx),
            dbflux_i18n::t!("document.schema_viz.edit.inspector.form.name"),
        );
        let expression = make(
            window,
            cx,
            |document, text, cx| document.form_set_text(text, cx),
            dbflux_i18n::t!("document.schema_viz.edit.inspector.form.expression_placeholder"),
        );
        self.cell_input = Some(cell);
        self.name_input = Some(name);
        self.expression_input = Some(expression);
        self._subscriptions.extend(keep);
    }

    /// Moves the text widgets and the keyboard focus to what the document
    /// says is open.
    fn sync_with_document(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(document) = self.document.upgrade() else {
            return;
        };
        let (serial, pending_focus, edit_text, form, text_focus) = {
            let state = &document.read(cx).edit.inspector;
            (
                state.text_serial,
                state.pending_focus,
                state.editing.as_ref().map(|edit| edit.text.clone()),
                state
                    .form
                    .as_ref()
                    .map(|form| (form.name.clone(), form.expression.clone(), form.focus)),
                state.editing.is_some()
                    || state.form.as_ref().is_some_and(|form| form.focus.is_text()),
            )
        };

        let (Some(cell), Some(name), Some(expression)) = (
            self.cell_input.clone(),
            self.name_input.clone(),
            self.expression_input.clone(),
        ) else {
            return;
        };

        if self.synced_serial != serial {
            self.synced_serial = serial;
            if let Some(text) = edit_text {
                cell.update(cx, |input, cx| {
                    input.set_value(text, window, cx);
                    input.select_all(window, cx);
                });
            } else if let Some((name_text, expression_text, _)) = &form {
                name.update(cx, |input, cx| {
                    input.set_value(name_text.clone(), window, cx)
                });
                expression.update(cx, |input, cx| {
                    input.set_value(expression_text.clone(), window, cx)
                });
            }
        }

        if pending_focus {
            document.update(cx, |document, _| {
                document.edit.inspector.pending_focus = false
            });
            let target = match (&form, text_focus) {
                (Some((_, _, FormField::Name)), _) => Some(name),
                (Some((_, _, FormField::Expression)), _) => Some(expression),
                (None, true) => Some(cell),
                _ => None,
            };
            match target {
                Some(input) => input.update(cx, |input, cx| input.focus(window, cx)),
                None => self.focus_handle.focus(window, cx),
            }
        }
    }

    fn sync_dropdowns(
        &mut self,
        form: &ConstraintForm,
        tables: &[String],
        selected_table: Option<usize>,
        cx: &mut Context<Self>,
    ) {
        if self.ref_table_labels != tables {
            self.ref_table_labels = tables.to_vec();
            let items: Vec<DropdownItem> = tables
                .iter()
                .map(|label| DropdownItem::new(label.clone()))
                .collect();
            self.ref_table
                .update(cx, |dropdown, cx| dropdown.set_items(items, cx));
        }
        if self.ref_table.read(cx).selected() != selected_table {
            self.ref_table.update(cx, |dropdown, cx| {
                dropdown.set_selected_index(selected_table, cx)
            });
        }
        for (dropdown, action) in [
            (&self.on_delete, form.on_delete.as_deref()),
            (&self.on_update, form.on_update.as_deref()),
        ] {
            let index = Some(action_index(action));
            if dropdown.read(cx).selected() != index {
                dropdown.update(cx, |dropdown, cx| dropdown.set_selected_index(index, cx));
            }
        }
    }
}

// ── Rendering ────────────────────────────────────────────────────────────

pub(super) fn section_label(label: String) -> Div {
    div().child(Text::label(label).font_size(SchemaInspectorMetrics::LABEL_FONT))
}

impl Render for EditInspector {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.ensure_inputs(window, cx);
        self.sync_with_document(window, cx);

        let theme = cx.theme().clone();
        let Some(document) = self.document.upgrade() else {
            return div()
                .id("schema-edit-inspector")
                .size_full()
                .into_any_element();
        };

        let (model, form, row_cursor, cell_cursor, focused, editing, confirm, chooser, show_schema) = {
            let doc = document.read(cx);
            let state = &doc.edit.inspector;
            (
                doc.inspector_model(),
                state.form.clone(),
                state.row,
                state.cell,
                state.focused,
                state.editing.clone(),
                state.confirm_drop.clone(),
                state.chooser,
                doc.shows_schema_prefix(),
            )
        };
        let Some(model) = model else {
            return div()
                .id("schema-edit-inspector")
                .size_full()
                .into_any_element();
        };

        let header = match &form {
            Some(form) => self.render_form_header(form, &theme, cx),
            None => self.render_header(&model, show_schema, editing.as_ref(), &theme, cx),
        };
        let footer = form.is_none().then(|| self.render_footer(&theme));
        let body = match form {
            Some(form) => self.render_form(&model, &form, &theme, cx),
            None => self.render_grids(
                &model,
                row_cursor.min(model.row_count().saturating_sub(1)),
                cell_cursor,
                focused,
                editing.as_ref(),
                confirm.as_ref(),
                chooser,
                &document,
                &theme,
                cx,
            ),
        };

        div()
            .id("schema-edit-inspector")
            .debug_selector(|| "schema-edit-inspector".to_string())
            .size_full()
            .flex()
            .flex_col()
            .track_focus(&self.focus_handle)
            // The text widget keeps Escape for itself once it holds the
            // keyboard, so the cell it edits has to be cancelled from here.
            .on_key_down(cx.listener(|this, event: &KeyDownEvent, _, cx| {
                if event.keystroke.key != "escape" || event.keystroke.modifiers.modified() {
                    return;
                }
                let editing = this
                    .document
                    .upgrade()
                    .is_some_and(|document| document.read(cx).edit.inspector.editing.is_some());
                if editing {
                    this.update_document(cx, |document, cx| document.cancel_cell_edit(cx));
                    cx.stop_propagation();
                }
            }))
            .child(header)
            .child(body)
            .children(footer)
            .into_any_element()
    }
}

mod form;
mod grid;
