//! "Find table": a picker that lists the tables of the diagram, filters them
//! as the user types and reports the chosen one. The document selects it,
//! centers it and opens its inspector when the rail is open. It also reaches
//! the tables of a schema too large to read on the canvas.
//!
//! The keys are the history modal's (Up/Down, Enter, Escape); under the
//! workspace they arrive as commands the document hands to the picker.

use dbflux_app::keymap::ContextId;
use dbflux_components::actions::{Cancel, Execute, SelectNext, SelectPrev};
use dbflux_components::composites::ListRow;
use dbflux_components::controls::{GpuiInput as Input, InputEvent, InputState};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Icon, Text};
use dbflux_components::tokens::{self, Spacing};
use dbflux_core::TableRef;
use fuzzy_matcher::FuzzyMatcher;
use fuzzy_matcher::skim::SkimMatcherV2;
use gpui::prelude::*;
use gpui::*;
use gpui_component::{ActiveTheme, Sizable};

/// 07 draws the popover about 245 px wide, 12 px inside the canvas corner.
const POPOVER_WIDTH: f32 = 260.0;
const POPOVER_INSET: Pixels = Spacing::MD;

/// A table the picker lists: what is shown and what is reported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FindEntry {
    pub(super) label: String,
    pub(super) table: TableRef,
}

/// What the picker reports to the diagram that opened it.
#[derive(Clone, Debug)]
pub(super) enum TablePickerEvent {
    Chosen(TableRef),
    Closed,
}

/// The indexes of `entries` that match `query`, best match first. An empty
/// query keeps every entry in its given order.
pub(super) fn filter_entries(entries: &[FindEntry], query: &str) -> Vec<usize> {
    let query = query.trim();
    if query.is_empty() {
        return (0..entries.len()).collect();
    }
    let matcher = SkimMatcherV2::default();
    let mut scored: Vec<(usize, i64)> = entries
        .iter()
        .enumerate()
        .filter_map(|(index, entry)| {
            matcher
                .fuzzy_match(&entry.label, query)
                .map(|score| (index, score))
        })
        .collect();
    scored.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(&right.0)));
    scored.into_iter().map(|(index, _)| index).collect()
}

pub(super) struct TablePicker {
    entries: Vec<FindEntry>,
    matches: Vec<usize>,
    selected: usize,
    query: String,
    input: Entity<InputState>,
    focus_handle: FocusHandle,
    list_scroll: ScrollHandle,
    _subscription: Subscription,
}

impl EventEmitter<TablePickerEvent> for TablePicker {}

impl TablePicker {
    pub(super) fn new(
        entries: Vec<FindEntry>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let placeholder = dbflux_i18n::t!("document.schema_viz.find.placeholder");
        let input = cx.new(|cx| InputState::new(window, cx).placeholder(placeholder));
        let subscription = cx.subscribe_in(
            &input,
            window,
            |this, input, event: &InputEvent, _window, cx| {
                if let InputEvent::Change = event {
                    this.query = input.read(cx).value().to_string();
                    this.matches = filter_entries(&this.entries, &this.query);
                    this.select(0, cx);
                }
            },
        );
        input.update(cx, |state, cx| state.focus(window, cx));

        Self {
            matches: (0..entries.len()).collect(),
            entries,
            selected: 0,
            query: String::new(),
            input,
            focus_handle: cx.focus_handle(),
            list_scroll: ScrollHandle::new(),
            _subscription: subscription,
        }
    }

    #[cfg(test)]
    pub(super) fn listed(&self) -> Vec<String> {
        self.matches
            .iter()
            .filter_map(|index| self.entries.get(*index))
            .map(|entry| entry.label.clone())
            .collect()
    }

    #[cfg(test)]
    pub(super) fn highlighted(&self) -> Option<String> {
        self.matches
            .get(self.selected)
            .and_then(|index| self.entries.get(*index))
            .map(|entry| entry.label.clone())
    }

    pub(super) fn select_next(&mut self, cx: &mut Context<Self>) {
        if self.selected + 1 < self.matches.len() {
            self.select(self.selected + 1, cx);
        }
    }

    pub(super) fn select_prev(&mut self, cx: &mut Context<Self>) {
        if let Some(previous) = self.selected.checked_sub(1) {
            self.select(previous, cx);
        }
    }

    fn select(&mut self, index: usize, cx: &mut Context<Self>) {
        self.selected = index;
        self.list_scroll.scroll_to_item(index);
        cx.notify();
    }

    /// Reports the highlighted table; with no match there is nothing to
    /// choose, so Enter does nothing.
    pub(super) fn choose(&mut self, cx: &mut Context<Self>) {
        let chosen = self
            .matches
            .get(self.selected)
            .and_then(|index| self.entries.get(*index))
            .map(|entry| entry.table.clone());
        if let Some(table) = chosen {
            cx.emit(TablePickerEvent::Chosen(table));
        }
    }

    pub(super) fn close(&mut self, cx: &mut Context<Self>) {
        cx.emit(TablePickerEvent::Closed);
    }

    fn render_rows(&self, cx: &mut Context<Self>) -> Vec<Div> {
        let name_color = cx.theme().foreground;
        self.matches
            .iter()
            .enumerate()
            .filter_map(|(position, index)| {
                let entry = self.entries.get(*index)?;
                let row = ListRow::new(("schema-find-row", position))
                    .selected(position == self.selected)
                    .selection_bar(true)
                    .build(cx)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.select(position, cx);
                        this.choose(cx);
                    }))
                    .px(Spacing::MD)
                    .py(Spacing::XS)
                    .child(Text::body_sm(entry.label.clone()).text_color(name_color));
                Some(div().child(row))
            })
            .collect()
    }
}

impl Render for TablePicker {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let results = if self.matches.is_empty() {
            div()
                .id("schema-find-empty")
                .flex()
                .items_center()
                .justify_center()
                .h(tokens::ui(80.0))
                .child(Text::body(dbflux_i18n::t!(
                    "document.schema_viz.find.no_match",
                    query = self.query.trim()
                )))
                .into_any_element()
        } else {
            div()
                .id("schema-find-list")
                .max_h(tokens::ui(280.0))
                .overflow_y_scroll()
                .track_scroll(&self.list_scroll)
                .children(self.render_rows(cx))
                .into_any_element()
        };

        let body = div()
            .id("schema-find")
            .key_context(ContextId::HistoryModal.as_gpui_context())
            .flex()
            .flex_col()
            .on_action(cx.listener(|this, _: &SelectNext, _, cx| this.select_next(cx)))
            .on_action(cx.listener(|this, _: &SelectPrev, _, cx| this.select_prev(cx)))
            .on_action(cx.listener(|this, _: &Execute, _, cx| this.choose(cx)))
            .on_action(cx.listener(|this, _: &Cancel, _, cx| this.close(cx)))
            .child(
                div()
                    .id("schema-find-search")
                    .debug_selector(|| "schema-find-search".to_owned())
                    .flex()
                    .items_center()
                    .gap(Spacing::SM)
                    .p(Spacing::SM)
                    .border_b_1()
                    .border_color(cx.theme().border)
                    .child(
                        Icon::new(AppIcon::Search)
                            .size(tokens::SchemaMetrics::ROW_ICON)
                            .color(cx.theme().muted_foreground),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .child(Input::new(&self.input).small().w_full()),
                    ),
            )
            .child(results);

        // 07: a compact popover with the search field on top and the matches
        // under it; the document places it over the canvas.
        let theme = cx.theme();
        body.track_focus(&self.focus_handle)
            .bg(theme.popover)
            .border_1()
            .border_color(theme.border)
            .shadow_lg()
            .into_any_element()
    }
}

/// The open picker and the subscription that carries its choice back.
pub(super) struct OpenTablePicker {
    pub(super) picker: Entity<TablePicker>,
    _subscription: Subscription,
}

impl super::SchemaVizDocument {
    /// The tables on the canvas as the picker lists them, by name.
    fn find_entries(&self) -> Vec<FindEntry> {
        let Some(graph) = &self.graph else {
            return Vec::new();
        };
        let with_schema = self.shows_schema_prefix();
        let mut entries: Vec<FindEntry> = graph
            .nodes()
            .map(|(_, node)| FindEntry {
                label: match (&node.id.schema, with_schema) {
                    (Some(schema), true) => format!("{schema}.{}", node.id.name),
                    _ => node.id.name.clone(),
                },
                table: TableRef {
                    schema: node.id.schema.clone(),
                    name: node.id.name.clone(),
                },
            })
            .collect();
        entries.sort_by_key(|entry| entry.label.to_lowercase());
        entries
    }

    /// Opens the picker over the canvas. Returns whether the command was
    /// consumed: a diagram that has not loaded has nothing to find.
    pub(super) fn open_table_picker(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        if self.table_picker.is_some() {
            return true;
        }
        if self.load_status != super::LoadStatus::Ready || self.graph.is_none() {
            return false;
        }

        let entries = self.find_entries();
        let picker = cx.new(|cx| TablePicker::new(entries, window, cx));
        let subscription = cx.subscribe_in(
            &picker,
            window,
            |this, _picker, event: &TablePickerEvent, window, cx| match event {
                TablePickerEvent::Chosen(table) => this.focus_found_table(table, window, cx),
                TablePickerEvent::Closed => this.close_table_picker(window, cx),
            },
        );
        self.table_picker = Some(OpenTablePicker {
            picker,
            _subscription: subscription,
        });
        cx.notify();
        true
    }

    /// The picker over the canvas, with the listener for its arrow keys: they
    /// arrive as commands, and the viewport that answers the diagram's own is
    /// not above the popover.
    pub(super) fn render_table_picker(&self, cx: &mut Context<Self>) -> Option<Deferred> {
        use dbflux_ui_base::keymap::{RunCommand, run_command};

        let open = self.table_picker.as_ref()?;
        // 07 puts the popover just inside the top-left corner of the canvas.
        // The canvas is measured in window coordinates, the overlay is placed
        // in the document's.
        let left = self.viewport_origin.x - self.panel_origin.x + POPOVER_INSET;
        let top = self.viewport_origin.y - self.panel_origin.y + POPOVER_INSET;
        Some(
            deferred(
                div()
                    .id("schema-find-popover")
                    .debug_selector(|| "schema-find-popover".to_owned())
                    .absolute()
                    .left(left)
                    .top(top)
                    .w(tokens::ui(POPOVER_WIDTH))
                    .on_action(cx.listener(|this, action: &RunCommand, _, cx| {
                        let handled = run_command(action)
                            .is_some_and(|command| this.dispatch_to_table_picker(command, cx));
                        if !handled {
                            cx.propagate();
                        }
                    }))
                    .child(open.picker.clone()),
            )
            .with_priority(2),
        )
    }

    /// Routes the modal keys to the open picker; the keymap delivers them as
    /// commands to the document before any listener of the picker.
    pub(super) fn dispatch_to_table_picker(
        &mut self,
        command: dbflux_app::keymap::Command,
        cx: &mut Context<Self>,
    ) -> bool {
        use dbflux_app::keymap::Command;

        let Some(open) = self.table_picker.as_ref() else {
            return false;
        };
        let picker = open.picker.clone();
        match command {
            Command::Execute => picker.update(cx, |picker, cx| picker.choose(cx)),
            Command::Cancel => picker.update(cx, |picker, cx| picker.close(cx)),
            Command::SelectNext => picker.update(cx, |picker, cx| picker.select_next(cx)),
            Command::SelectPrev => picker.update(cx, |picker, cx| picker.select_prev(cx)),
            _ => return false,
        }
        true
    }

    fn close_table_picker(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.table_picker.take().is_some() {
            self.focus_handle.focus(window, cx);
            cx.notify();
        }
    }

    /// Selects `table`, zooms in when the diagram is zoomed out to titles,
    /// centers it and opens its inspector in Edit (in View, follows it when the
    /// inspector is open).
    fn focus_found_table(&mut self, table: &TableRef, window: &mut Window, cx: &mut Context<Self>) {
        self.close_table_picker(window, cx);
        let Some(node) = self.entry_node(table) else {
            return;
        };
        self.selected_node = Some(node);
        self.zoom = self.zoom.max(1.0);
        self.center_on_node(node);
        // In Edit the found table is there to be changed, so its inspector
        // opens even when none was open; in View the inspector only follows.
        if self.is_editing() {
            self.open_schema_inspector(node, cx);
        } else {
            self.follow_selection_in_inspector(node, cx);
        }
        cx.notify();
    }

    #[cfg(test)]
    pub(super) fn table_picker(&self) -> Option<Entity<TablePicker>> {
        self.table_picker.as_ref().map(|open| open.picker.clone())
    }
}
