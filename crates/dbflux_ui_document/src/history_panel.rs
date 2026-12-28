//! The query history island of a code document (IslEditor).
//!
//! A 300 px panel the document hands to the workspace as a side island. It
//! lists recent queries and saved queries, filters them, loads one into the
//! editor, saves a recent one, and renames, favorites or deletes a saved one.
//! Closed by default; the editor toolbar's History button and its shortcut
//! toggle it. It owns the keyboard only while focus is inside it, so the
//! editor keeps working next to an open history.

use dbflux_app::keymap::ContextId;
use dbflux_components::actions::{
    Cancel, Delete, Execute, FocusSearch, Rename, SaveQuery, SelectNext, SelectPrev, ToggleFavorite,
};
use dbflux_components::composites::PopoverState;
use dbflux_components::controls::{Button, GpuiInput as Input, InputEvent, InputState};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Icon, SegmentedControl, SegmentedItem, Text};
use dbflux_components::tokens::{ChromeColors, Heights, HistoryPanelMetrics, Radii};
use dbflux_components::typography::AppFonts;
use dbflux_core::observability::EventSeverity;
use dbflux_core::{HistoryEntry, SavedQuery};
use dbflux_storage::error::StorageError;
use dbflux_storage::{GateReason, SyncCollection};
use dbflux_ui_base::sync::{SyncReadOnly, read_only_banner, read_only_line};
use dbflux_ui_base::toast::{Toast, now_hms};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::FluentBuilder;
use gpui::*;
use gpui_component::ActiveTheme;
use gpui_component::Sizable;
use uuid::Uuid;

#[derive(Clone)]
pub struct HistoryQuerySelected {
    pub sql: String,
    pub name: Option<String>,
    pub saved_query_id: Option<Uuid>,
}

#[derive(Clone)]
pub struct HistoryPanelClosed;

#[allow(dead_code)]
#[derive(Clone)]
pub struct QuerySaved {
    pub id: Uuid,
    pub name: String,
}

#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub enum HistoryTab {
    #[default]
    Recent,
    Saved,
}

enum PanelMode {
    Browse,
    Save { sql: String },
}

// Type aliases for the callback closure signatures used in HistoryPanelCallbacks.
// These keep the struct field types short enough to satisfy the type_complexity lint.
type HistoryProviderFn = Box<dyn Fn(&App) -> Vec<HistoryEntry>>;
type SavedProviderFn = Box<dyn Fn(&App) -> Vec<SavedQuery>>;
type WriteResult = Result<(), StorageError>;
type OnSaveFn = Box<dyn Fn(SavedQuery, &mut App) -> WriteResult>;
type OnRenameFn = Box<dyn Fn(Uuid, String, &mut App) -> WriteResult>;
type OnDeleteFn = Box<dyn Fn(Uuid, &mut App) -> WriteResult>;
type OnSetFavoriteFn = Box<dyn Fn(Uuid, bool, &mut App) -> WriteResult>;
type OnMarkUsedFn = Box<dyn Fn(Uuid, &mut App) -> WriteResult>;

/// Injected callbacks that give `HistoryPanel` read and write access to the
/// owner's `AppStateEntity` without holding a direct entity reference.
pub struct HistoryPanelCallbacks {
    /// Returns a snapshot of the current query history.
    pub history_provider: HistoryProviderFn,
    /// Returns a snapshot of the current saved queries.
    pub saved_provider: SavedProviderFn,
    /// Persists a new saved query.
    pub on_save: OnSaveFn,
    /// Renames a saved query (id, new_name).
    pub on_rename: OnRenameFn,
    /// Deletes a saved query by id.
    pub on_delete: OnDeleteFn,
    /// Sets the favorite flag of a saved query to the given value.
    pub on_set_favorite: OnSetFavoriteFn,
    /// Records that a saved query was used (updates last-used timestamp).
    pub on_mark_used: OnMarkUsedFn,
}

pub struct HistoryPanel {
    callbacks: HistoryPanelCallbacks,
    visible: bool,
    /// Focus is on the panel or inside it; only then does it own the
    /// keyboard.
    focus_within: bool,
    /// The search field shows under the header (the header's search button,
    /// `FocusSearch`, or a filter still applied).
    search_open: bool,
    focus_handle: FocusHandle,
    active_tab: HistoryTab,
    selected_index: Option<usize>,
    /// The highlighted entry, so the highlight follows it when the list moves.
    selected_id: Option<Uuid>,
    search_query: String,
    search_input: Entity<InputState>,
    rename_input: Entity<InputState>,
    editing_id: Option<Uuid>,
    /// The name the open rename started from.
    rename_from: String,
    mode: PanelMode,
    save_name_input: Entity<InputState>,
    _focus_subscriptions: [Subscription; 2],
    read_only: Option<(Entity<SyncReadOnly>, Subscription)>,
    read_only_help: Entity<PopoverState>,
}

impl HistoryPanel {
    pub fn new(
        callbacks: HistoryPanelCallbacks,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let search_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder(dbflux_i18n::t!(
                "document.key_value.history_modal.search_placeholder"
            ))
        });
        let rename_input = cx.new(|cx| InputState::new(window, cx));
        let save_name_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder(dbflux_i18n::t!(
                "document.key_value.history_modal.save.name_placeholder"
            ))
        });

        cx.subscribe_in(
            &search_input,
            window,
            |this, entity, event: &InputEvent, _, cx| {
                if let InputEvent::Change = event {
                    this.search_query = entity.read(cx).value().to_string();
                    cx.notify();
                }
            },
        )
        .detach();

        for input in [&rename_input, &save_name_input] {
            cx.subscribe_in(input, window, |this, _, event: &InputEvent, window, cx| {
                // Plain Enter reaches `execute_selected` as a command.
                if let InputEvent::PressEnter {
                    secondary: false,
                    shift: true,
                } = event
                {
                    this.execute_selected(window, cx);
                }
            })
            .detach();
        }

        let focus_handle = cx.focus_handle();
        let focus_subscriptions = [
            cx.on_focus_in(&focus_handle, window, |this, _, cx| {
                this.focus_within = true;
                cx.notify();
            }),
            cx.on_focus_out(&focus_handle, window, |this, _, _, cx| {
                this.focus_within = false;
                cx.notify();
            }),
        ];

        Self {
            callbacks,
            visible: false,
            focus_within: false,
            search_open: false,
            focus_handle,
            active_tab: HistoryTab::default(),
            selected_index: None,
            selected_id: None,
            search_query: String::new(),
            search_input,
            rename_input,
            editing_id: None,
            rename_from: String::new(),
            mode: PanelMode::Browse,
            save_name_input,
            _focus_subscriptions: focus_subscriptions,
            read_only: None,
            read_only_help: cx.new(PopoverState::help),
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    /// The panel is open and focus is on it or inside it, so keys go to the
    /// history rather than the editor.
    pub fn owns_keyboard(&self) -> bool {
        self.visible && self.focus_within
    }

    /// The list shown: recent queries or saved ones.
    pub fn active_tab(&self) -> HistoryTab {
        self.active_tab
    }

    /// Returns true if the modal is in a mode where text input is expected
    /// (save mode or renaming). In this case, navigation keys should not be processed.
    #[allow(dead_code)]
    pub fn is_input_mode(&self) -> bool {
        matches!(self.mode, PanelMode::Save { .. }) || self.editing_id.is_some()
    }

    /// Opens the panel on the recent queries and gives it the keyboard.
    pub fn open(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.open_on(HistoryTab::Recent, window, cx);
    }

    /// Opens the panel on the saved queries and gives it the keyboard.
    pub fn open_saved_tab(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.open_on(HistoryTab::Saved, window, cx);
    }

    fn open_on(&mut self, tab: HistoryTab, window: &mut Window, cx: &mut Context<Self>) {
        self.visible = true;
        self.mode = PanelMode::Browse;
        self.active_tab = tab;
        self.search_open = false;
        self.search_input.update(cx, |state, cx| {
            state.set_value("", window, cx);
        });
        self.search_query.clear();
        self.select_at(0, cx);
        self.editing_id = None;
        self.focus_handle.focus(window, cx);
        cx.notify();
    }

    fn set_active_tab(&mut self, tab: HistoryTab, cx: &mut Context<Self>) {
        self.active_tab = tab;
        self.select_at(0, cx);
        self.editing_id = None;
        cx.notify();
    }

    /// Shows the other list (Recent or Saved), like its segmented control.
    /// The save form has no tabs, so it ignores the key.
    pub fn step_tab(&mut self, cx: &mut Context<Self>) {
        if !matches!(self.mode, PanelMode::Browse) {
            return;
        }

        let next = match self.active_tab {
            HistoryTab::Recent => HistoryTab::Saved,
            HistoryTab::Saved => HistoryTab::Recent,
        };
        self.set_active_tab(next, cx);
    }

    /// Shows the search field and focuses it, or hides it and clears the
    /// filter when it is already showing.
    fn toggle_search(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.search_open {
            self.search_open = false;
            self.search_query.clear();
            self.search_input.update(cx, |state, cx| {
                state.set_value("", window, cx);
            });
            self.focus_handle.focus(window, cx);
            cx.notify();
        } else {
            self.focus_search(window, cx);
        }
    }

    #[allow(dead_code)]
    pub fn open_save(&mut self, sql: String, window: &mut Window, cx: &mut Context<Self>) {
        self.visible = true;
        self.mode = PanelMode::Save { sql };
        self.save_name_input.update(cx, |state, cx| {
            state.set_value("", window, cx);
            state.focus(window, cx);
        });
        cx.notify();
    }

    /// Follows what sync makes read-only.
    pub fn watch_read_only(&mut self, monitor: Entity<SyncReadOnly>, cx: &mut Context<Self>) {
        let changes = cx.observe(&monitor, |_, _, cx| cx.notify());
        self.read_only = Some((monitor, changes));
        cx.notify();
    }

    /// Why the saved queries cannot be changed now.
    fn read_only_reason(&self, cx: &App) -> Option<GateReason> {
        let (monitor, _) = self.read_only.as_ref()?;
        monitor.read(cx).reason(SyncCollection::SavedSqlQuery)
    }

    pub fn close(&mut self, cx: &mut Context<Self>) {
        let was_visible = self.visible;
        self.visible = false;
        self.selected_index = None;
        self.editing_id = None;
        if was_visible {
            cx.emit(HistoryPanelClosed);
        }
        cx.notify();
    }

    /// The saved queries were read from the database again: the highlight and
    /// an open rename stay with their query, not with their row.
    pub fn saved_queries_reloaded(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(id) = self.editing_id
            && !(self.callbacks.saved_provider)(cx)
                .iter()
                .any(|query| query.id == id)
        {
            if self.rename_input.focus_handle(cx).is_focused(window) {
                self.focus_handle.focus(window, cx);
            }
            self.editing_id = None;
        }

        if let Some(index) = self.current_index(cx) {
            self.select_at(index, cx);
        }
        cx.notify();
    }

    fn list_ids(&self, cx: &Context<Self>) -> Vec<Uuid> {
        match self.active_tab {
            HistoryTab::Recent => self
                .filtered_history_entries(cx)
                .iter()
                .map(|entry| entry.id)
                .collect(),
            HistoryTab::Saved => self
                .filtered_saved_queries(cx)
                .iter()
                .map(|query| query.id)
                .collect(),
        }
    }

    /// The highlighted row: where the highlighted entry is now, or the closest
    /// row to where it was once it is gone.
    fn current_index(&self, cx: &Context<Self>) -> Option<usize> {
        let index = self.selected_index?;
        let ids = self.list_ids(cx);

        ids.iter()
            .position(|id| Some(*id) == self.selected_id)
            .or_else(|| ids.len().checked_sub(1).map(|last| index.min(last)))
    }

    fn select_at(&mut self, index: usize, cx: &Context<Self>) {
        self.selected_index = Some(index);
        self.selected_id = self.list_ids(cx).get(index).copied();
    }

    pub fn select_next(&mut self, cx: &mut Context<Self>) {
        let count = self.current_list_count(cx);
        if count == 0 {
            return;
        }

        let next = match self.current_index(cx) {
            Some(idx) => (idx + 1).min(count.saturating_sub(1)),
            None => 0,
        };
        self.select_at(next, cx);
        cx.notify();
    }

    pub fn select_prev(&mut self, cx: &mut Context<Self>) {
        let count = self.current_list_count(cx);
        if count == 0 {
            return;
        }

        let prev = match self.current_index(cx) {
            Some(idx) => idx.saturating_sub(1),
            None => count.saturating_sub(1),
        };
        self.select_at(prev, cx);
        cx.notify();
    }

    /// What `Command::Execute` does, and the only thing Enter does in this
    /// panel: an input lets Enter through to that command, so acting on its
    /// `PressEnter` too would run one key twice. Shift+Enter is bound to
    /// nothing, so the save and rename inputs hand it over.
    pub fn execute_selected(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.editing_id.is_some() && self.rename_input.focus_handle(cx).is_focused(window) {
            self.finish_rename(window, cx);
            return;
        }

        match self.mode {
            PanelMode::Browse => {
                let Some(idx) = self.current_index(cx) else {
                    return;
                };
                self.select_at(idx, cx);

                let (sql, name, saved_query_id) = match self.active_tab {
                    HistoryTab::Recent => {
                        let entries = self.filtered_history_entries(cx);
                        entries
                            .get(idx)
                            .map(|e| (e.sql.clone(), None, None))
                            .unwrap_or_default()
                    }
                    HistoryTab::Saved => {
                        let entries = self.filtered_saved_queries(cx);
                        if let Some(entry) = entries.get(idx) {
                            let id = entry.id;
                            let result = (entry.sql.clone(), Some(entry.name.clone()), Some(id));
                            self.mark_used(id, cx);
                            result
                        } else {
                            (String::new(), None, None)
                        }
                    }
                };

                if !sql.is_empty() {
                    cx.emit(HistoryQuerySelected {
                        sql,
                        name,
                        saved_query_id,
                    });
                }
            }
            PanelMode::Save { .. } => {
                self.confirm_save(window, cx);
            }
        }
    }

    /// The highlighted saved query, while the saved list is being browsed.
    fn highlighted_saved(&mut self, cx: &Context<Self>) -> Option<(usize, SavedQuery)> {
        if !matches!(self.mode, PanelMode::Browse) || self.active_tab != HistoryTab::Saved {
            return None;
        }

        let index = self.current_index(cx)?;
        self.select_at(index, cx);
        let entry = self.filtered_saved_queries(cx).into_iter().nth(index)?;
        Some((index, entry))
    }

    /// [`Self::highlighted_saved`], `None` while it is read-only.
    fn changeable_saved(&mut self, cx: &Context<Self>) -> Option<(usize, SavedQuery)> {
        match self.read_only_reason(cx) {
            Some(_) => None,
            None => self.highlighted_saved(cx),
        }
    }

    pub fn delete_selected(&mut self, cx: &mut Context<Self>) {
        let Some((index, entry)) = self.changeable_saved(cx) else {
            return;
        };

        let deleted = (self.callbacks.on_delete)(entry.id, cx);
        let failure = dbflux_i18n::t!("document.key_value.history_modal.error.delete");
        if !stored(deleted, failure, cx) {
            return;
        }

        match self.filtered_saved_queries(cx).len().checked_sub(1) {
            Some(last) => self.select_at(index.min(last), cx),
            None => self.selected_index = None,
        }
        cx.notify();
    }

    pub fn toggle_favorite_selected(&mut self, cx: &mut Context<Self>) {
        if let Some((_, entry)) = self.changeable_saved(cx) {
            self.set_favorite(entry.id, !entry.is_favorite, cx);
        }
    }

    /// Asks for the value the person saw being asked for, not for a toggle of
    /// whatever is stored by now.
    fn set_favorite(&mut self, id: Uuid, is_favorite: bool, cx: &mut Context<Self>) {
        if self.read_only_reason(cx).is_some() {
            return;
        }

        let changed = (self.callbacks.on_set_favorite)(id, is_favorite, cx);
        let failure = dbflux_i18n::t!("document.key_value.history_modal.error.favorite");
        stored(changed, failure, cx);
        cx.notify();
    }

    /// The query is loaded all the same, so a failure is only logged.
    fn mark_used(&mut self, id: Uuid, cx: &mut Context<Self>) {
        if let Err(error) = (self.callbacks.on_mark_used)(id, cx) {
            log::warn!("could not record the use of a saved query: {error}");
        }
    }

    pub fn start_rename_selected(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some((_, entry)) = self.changeable_saved(cx) else {
            return;
        };

        self.editing_id = Some(entry.id);
        self.rename_from = entry.name.clone();
        self.rename_input.update(cx, |state, cx| {
            state.set_value(&entry.name, window, cx);
            state.focus(window, cx);
        });
        cx.notify();
    }

    pub fn focus_search(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !matches!(self.mode, PanelMode::Browse) {
            return;
        }

        self.search_open = true;
        self.search_input
            .update(cx, |state, cx| state.focus(window, cx));
        cx.notify();
    }

    pub fn save_selected_history(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !matches!(self.mode, PanelMode::Browse)
            || self.active_tab != HistoryTab::Recent
            || self.read_only_reason(cx).is_some()
        {
            return;
        }

        let entries = self.filtered_history_entries(cx);
        let Some(idx) = self.current_index(cx) else {
            return;
        };

        if let Some(entry) = entries.get(idx) {
            let sql = entry.sql.clone();
            self.mode = PanelMode::Save { sql };
            self.save_name_input.update(cx, |state, cx| {
                state.set_value("", window, cx);
                state.focus(window, cx);
            });
            cx.notify();
        }
    }

    fn finish_rename(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(id) = self.editing_id else {
            return;
        };

        let new_name = self.rename_input.read(cx).value();
        // An empty name cancels. An untouched one is not written: it would
        // undo a newer one.
        if !new_name.trim().is_empty() && new_name.as_ref() != self.rename_from {
            let renamed = (self.callbacks.on_rename)(id, new_name.to_string(), cx);
            let failure = dbflux_i18n::t!("document.key_value.history_modal.error.rename");
            if !stored(renamed, failure, cx) {
                return;
            }
        }

        self.editing_id = None;
        self.focus_handle.focus(window, cx);
        cx.notify();
    }

    fn confirm_save(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let PanelMode::Save { ref sql } = self.mode else {
            return;
        };

        let name = self.save_name_input.read(cx).value();
        if name.trim().is_empty() {
            Toast::warning(dbflux_i18n::t!(
                "document.key_value.history_modal.save.name_required"
            ))
            .meta_right(now_hms())
            .push(cx);
            return;
        }

        let name = name.to_string();
        let query = SavedQuery::new(name.clone(), sql.clone(), None);
        let id = query.id;
        let added = (self.callbacks.on_save)(query, cx);
        let failure = dbflux_i18n::t!("document.key_value.history_modal.error.save");
        if !stored(added, failure, cx) {
            return;
        }
        cx.emit(QuerySaved { id, name });
        Toast::success(dbflux_i18n::t!(
            "document.key_value.history_modal.save.success_toast"
        ))
        .meta_right(now_hms())
        .push(cx);
        self.mode = PanelMode::Browse;
        self.focus_handle.focus(window, cx);
        cx.notify();
    }

    /// Leaves the save form for the list without saving.
    fn cancel_save(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.mode = PanelMode::Browse;
        self.focus_handle.focus(window, cx);
        cx.notify();
    }

    fn current_list_count(&self, cx: &Context<Self>) -> usize {
        match self.active_tab {
            HistoryTab::Recent => self.filtered_history_entries(cx).len(),
            HistoryTab::Saved => self.filtered_saved_queries(cx).len(),
        }
    }

    fn filtered_history_entries(&self, cx: &Context<Self>) -> Vec<HistoryEntry> {
        let entries = (self.callbacks.history_provider)(cx);
        filter_history_entries(entries.as_slice(), &self.search_query, 50)
    }

    fn filtered_saved_queries(&self, cx: &Context<Self>) -> Vec<SavedQuery> {
        let queries = (self.callbacks.saved_provider)(cx);
        filter_saved_queries(queries.as_slice(), &self.search_query)
    }

    /// Esc: leaves the save form, or closes the panel from the list.
    pub fn cancel(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if matches!(self.mode, PanelMode::Save { .. }) {
            self.cancel_save(window, cx);
        } else {
            self.close(cx);
        }
    }

    fn render_header(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme();
        let browsing = matches!(self.mode, PanelMode::Browse);
        let title = if browsing {
            dbflux_i18n::t!("document.code.history.title")
        } else {
            dbflux_i18n::t!("document.key_value.history_modal.save.title")
        };

        div()
            .flex()
            .flex_none()
            .items_center()
            .gap(HistoryPanelMetrics::ENTRY_GAP)
            .h(HistoryPanelMetrics::HEADER_HEIGHT)
            .px(HistoryPanelMetrics::PADDING_X)
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .child(Text::label(title).color(theme.muted_foreground)),
            )
            .when(browsing, |header| {
                header.child(
                    Button::new(
                        "history-search-toggle",
                        dbflux_i18n::t!("document.code.history.search"),
                    )
                    .icon(AppIcon::Search)
                    .icon_only()
                    .selected(self.search_open)
                    .tab_stop(false)
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.toggle_search(window, cx);
                    })),
                )
            })
    }

    fn render_tab_switch(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let entity = cx.entity().downgrade();
        let active = match self.active_tab {
            HistoryTab::Recent => "recent",
            HistoryTab::Saved => "saved",
        };

        div()
            .flex()
            .flex_none()
            .px(HistoryPanelMetrics::PADDING_X)
            .pb(HistoryPanelMetrics::SECTION_GAP)
            .child(SegmentedControl::new(
                vec![
                    SegmentedItem::new(
                        "recent",
                        crate::labels::history_tab_label(HistoryTab::Recent),
                    )
                    .icon(AppIcon::Clock),
                    SegmentedItem::new(
                        "saved",
                        crate::labels::history_tab_label(HistoryTab::Saved),
                    )
                    .icon(AppIcon::Star),
                ],
                active,
                move |id, _, cx| {
                    let tab = if id.as_ref() == "saved" {
                        HistoryTab::Saved
                    } else {
                        HistoryTab::Recent
                    };

                    if let Some(entity) = entity.upgrade() {
                        entity.update(cx, |panel, cx| panel.set_active_tab(tab, cx));
                    }
                },
            ))
    }

    fn render_browse(&self, cx: &mut Context<Self>) -> AnyElement {
        let show_search = self.search_open || !self.search_query.is_empty();
        let search_input = self.search_input.clone();
        let rename_input = self.rename_input.clone();
        let selected = self.current_index(cx).unwrap_or(0);

        div()
            .flex()
            .flex_col()
            .flex_1()
            .min_h_0()
            .child(self.render_tab_switch(cx))
            .children(self.render_read_only(cx))
            .when(show_search, |body| {
                body.child(
                    div()
                        .flex_none()
                        .px(HistoryPanelMetrics::PADDING_X)
                        .pb(HistoryPanelMetrics::SECTION_GAP)
                        .child(Input::new(&search_input).small().cleanable(true)),
                )
            })
            .child(self.render_list(&rename_input, selected, cx))
            .into_any_element()
    }

    /// The line under the tabs that says why nothing saved can be changed.
    fn render_read_only(&self, cx: &App) -> Option<Div> {
        let banner = read_only_banner(
            "history-read-only",
            "history-read-only-help",
            self.read_only_help.clone(),
            self.read_only_reason(cx)?,
            false,
        )?;

        Some(
            div()
                .flex_none()
                .px(HistoryPanelMetrics::PADDING_X)
                .pb(HistoryPanelMetrics::SECTION_GAP)
                .child(banner),
        )
    }

    /// One entry: the query on a mono line, then its meta line; the current
    /// entry is filled with the tint.
    fn entry_frame(
        id: ElementId,
        is_selected: bool,
        theme: &gpui_component::Theme,
    ) -> Stateful<Div> {
        let tint = ChromeColors::tint(theme);

        div()
            .id(id)
            .flex()
            .flex_col()
            .flex_none()
            .gap(HistoryPanelMetrics::ENTRY_GAP)
            .px(HistoryPanelMetrics::PADDING_X)
            .py(HistoryPanelMetrics::ENTRY_PADDING_Y)
            .cursor_pointer()
            .when(is_selected, |entry| {
                entry.bg(tint.opacity(HistoryPanelMetrics::SELECTED_FILL_ALPHA))
            })
            .when(!is_selected, |entry| {
                entry.hover(|entry| entry.bg(theme.secondary))
            })
    }

    fn query_line(sql: String, color: Hsla, cx: &App) -> impl IntoElement {
        div()
            .min_w_0()
            .whitespace_nowrap()
            .overflow_hidden()
            .text_ellipsis()
            .font_family(dbflux_components::fonts::editor_family(cx))
            .text_size(HistoryPanelMetrics::QUERY_FONT)
            .text_color(color)
            .child(sql)
    }

    fn meta_line(text: String, color: Hsla) -> impl IntoElement {
        div()
            .min_w_0()
            .whitespace_nowrap()
            .overflow_hidden()
            .text_ellipsis()
            .text_size(HistoryPanelMetrics::META_FONT)
            .text_color(color)
            .child(text)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render_list(
        &self,
        rename_input: &Entity<InputState>,
        selected: usize,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let theme = cx.theme().clone();
        let strong = ChromeColors::strong(&theme);
        let muted = theme.muted_foreground;
        let now = chrono::Utc::now().timestamp();

        let list = div()
            .id("history-entries")
            .flex()
            .flex_col()
            .flex_1()
            .min_h_0()
            .overflow_y_scroll();

        match self.active_tab {
            HistoryTab::Recent => {
                let entries = self.filtered_history_entries(cx);
                let is_empty = entries.is_empty();

                let rows = entries.into_iter().enumerate().map(|(index, entry)| {
                    let is_selected = index == selected;
                    let sql = entry.sql.clone();

                    Self::entry_frame(("history-entry", index).into(), is_selected, &theme)
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.select_at(index, cx);
                            cx.emit(HistoryQuerySelected {
                                sql: sql.clone(),
                                name: None,
                                saved_query_id: None,
                            });
                            cx.notify();
                        }))
                        .child(Self::query_line(
                            entry.sql_preview(200),
                            if is_selected {
                                strong
                            } else {
                                theme.foreground
                            },
                            cx,
                        ))
                        .child(Self::meta_line(history_entry_meta(&entry, now), muted))
                });

                list.children(rows)
                    .when(is_empty, |list| {
                        list.child(Self::empty_note(
                            dbflux_i18n::t!("document.key_value.history_modal.empty.recent"),
                            muted,
                        ))
                    })
                    .into_any_element()
            }
            HistoryTab::Saved => {
                let entries = self.filtered_saved_queries(cx);
                let is_empty = entries.is_empty();
                let reason = self.read_only_reason(cx);
                let locked = reason.is_some();
                // While sync starts the controls are only disabled.
                let show_lock = reason.and_then(read_only_line).is_some();

                let rows = entries.into_iter().enumerate().map(|(index, entry)| {
                    let is_selected = index == selected;
                    let id = entry.id;
                    let sql = entry.sql.clone();
                    let entry_name = entry.name.clone();
                    let is_favorite = entry.is_favorite;
                    let is_editing = self.editing_id == Some(id);

                    let name = if is_editing {
                        div()
                            .flex_1()
                            .min_w_0()
                            .child(Input::new(rename_input).small())
                            .into_any_element()
                    } else {
                        div()
                            .flex_1()
                            .min_w_0()
                            .truncate()
                            .text_color(strong)
                            .child(entry.name.clone())
                            .into_any_element()
                    };

                    let favorite = div()
                        .id(SharedString::from(format!("history-favorite-{id}")))
                        .role(Role::Button)
                        .aria_label(dbflux_i18n::t!(
                            "settings.keybindings.command.toggle_favorite"
                        ))
                        .flex()
                        .flex_none()
                        .items_center()
                        .justify_center()
                        .size(Heights::ICON_SM)
                        .rounded(Radii::SM)
                        .debug_selector(move || format!("history-favorite-{index}"))
                        .when(!locked, |star| star.hover(|star| star.bg(theme.secondary)))
                        .when(locked, |star| star.cursor_default().opacity(0.5))
                        .on_click(cx.listener(move |this, _, _, cx| {
                            cx.stop_propagation();
                            this.set_favorite(id, !is_favorite, cx);
                        }))
                        .child(
                            Icon::new(AppIcon::Star)
                                .size(HistoryPanelMetrics::QUERY_FONT)
                                .color(if is_favorite { theme.warning } else { muted }),
                        );

                    Self::entry_frame(("saved-query", index).into(), is_selected, &theme)
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.select_at(index, cx);
                            cx.emit(HistoryQuerySelected {
                                sql: sql.clone(),
                                name: Some(entry_name.clone()),
                                saved_query_id: Some(id),
                            });
                            this.mark_used(id, cx);
                            cx.notify();
                        }))
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap(HistoryPanelMetrics::ENTRY_GAP)
                                .text_size(HistoryPanelMetrics::QUERY_FONT)
                                .child(name)
                                .when(show_lock, |row| {
                                    row.child(
                                        div()
                                            .flex_none()
                                            .debug_selector(move || format!("history-lock-{index}"))
                                            .child(
                                                Icon::new(AppIcon::Lock)
                                                    .size(HistoryPanelMetrics::QUERY_FONT)
                                                    .color(muted),
                                            ),
                                    )
                                })
                                .child(favorite),
                        )
                        .child(Self::query_line(
                            entry.sql_preview(200),
                            theme.foreground,
                            cx,
                        ))
                        .child(Self::meta_line(entry.formatted_last_used_at(), muted))
                });

                list.children(rows)
                    .when(is_empty, |list| {
                        list.child(Self::empty_note(
                            dbflux_i18n::t!("document.key_value.history_modal.empty.saved"),
                            muted,
                        ))
                    })
                    .into_any_element()
            }
        }
    }

    fn empty_note(text: String, color: Hsla) -> impl IntoElement {
        div()
            .px(HistoryPanelMetrics::PADDING_X)
            .py(HistoryPanelMetrics::ENTRY_PADDING_Y)
            .text_size(HistoryPanelMetrics::META_FONT)
            .text_color(color)
            .child(text)
    }

    fn render_save(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let preview = match &self.mode {
            PanelMode::Save { sql } => sql.clone(),
            PanelMode::Browse => String::new(),
        };

        div()
            .flex()
            .flex_col()
            .flex_1()
            .min_h_0()
            .gap(HistoryPanelMetrics::SECTION_GAP)
            .px(HistoryPanelMetrics::PADDING_X)
            .child(Self::query_line(preview, theme.foreground, cx))
            .child(Input::new(&self.save_name_input).small().w_full())
            .child(Self::meta_line(
                dbflux_i18n::t!("document.shared.hint.enter_save_esc_cancel"),
                theme.muted_foreground,
            ))
            .into_any_element()
    }
}

#[cfg(test)]
impl HistoryPanel {
    /// The name typed in the save form, while that form is open.
    pub(crate) fn save_form_name(&self, cx: &App) -> Option<String> {
        matches!(self.mode, PanelMode::Save { .. })
            .then(|| self.save_name_input.read(cx).value().to_string())
    }
}

/// Tells the person that a write was not stored. Returns whether it was.
fn stored(written: Result<(), StorageError>, failure: String, cx: &mut App) -> bool {
    let Err(error) = written else {
        return true;
    };

    let told = match error {
        StorageError::SyncGateClosed { reason } => read_only_notice(reason),
        error => UserFacingError::new(ErrorKind::Storage, failure).with_cause(error.to_string()),
    };
    report_error(told, cx);
    false
}

/// What a write the sync gate refused tells.
fn read_only_notice(reason: GateReason) -> UserFacingError {
    let (title, body) = match reason {
        GateReason::Offline => (
            dbflux_i18n::t!("document.key_value.history_modal.read_only.offline_title"),
            dbflux_i18n::t!("document.key_value.history_modal.read_only.offline_body"),
        ),
        GateReason::ReadOnlyAccount => (
            dbflux_i18n::t!("document.key_value.history_modal.read_only.account_title"),
            dbflux_i18n::t!("document.key_value.history_modal.read_only.account_body"),
        ),
        GateReason::NotStarted | GateReason::Stopped | GateReason::OtherProcess => (
            dbflux_i18n::t!("document.key_value.history_modal.read_only.stopped_title"),
            dbflux_i18n::t!("document.key_value.history_modal.read_only.stopped_body"),
        ),
    };

    UserFacingError::new(ErrorKind::User, title)
        .with_severity(EventSeverity::Warn)
        .with_suggested_action(body)
}

/// Meta line of a recent query (IslEditor): how long ago it ran, the rows it
/// returned when known, and how long it took, joined by a middle dot.
fn history_entry_meta(entry: &HistoryEntry, now: i64) -> String {
    let mut parts = vec![history_age_label(now - entry.timestamp)];

    if let Some(rows) = entry.row_count {
        parts.push(crate::labels::row_count_label(rows));
    }

    parts.push(dbflux_i18n::t!(
        "document.code.history.duration_ms",
        count = entry.execution_time_ms
    ));

    parts.join(" · ")
}

/// How long ago a query ran, in the coarsest whole unit: "now" under a
/// minute, then minutes, hours and days.
fn history_age_label(elapsed_seconds: i64) -> String {
    const MINUTE: i64 = 60;
    const HOUR: i64 = 60 * MINUTE;
    const DAY: i64 = 24 * HOUR;

    let elapsed = elapsed_seconds.max(0);

    if elapsed < MINUTE {
        dbflux_i18n::t!("document.code.history.age.now")
    } else if elapsed < HOUR {
        dbflux_i18n::t!(
            "document.code.history.age.minutes",
            count = elapsed / MINUTE
        )
    } else if elapsed < DAY {
        dbflux_i18n::t!("document.code.history.age.hours", count = elapsed / HOUR)
    } else {
        dbflux_i18n::t!("document.code.history.age.days", count = elapsed / DAY)
    }
}

impl Focusable for HistoryPanel {
    fn focus_handle(&self, _cx: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl Render for HistoryPanel {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let body = match self.mode {
            PanelMode::Browse => self.render_browse(cx),
            PanelMode::Save { .. } => self.render_save(cx),
        };

        div()
            .id("history-panel")
            .key_context(ContextId::HistoryModal.as_gpui_context())
            .track_focus(&self.focus_handle)
            .size_full()
            .flex()
            .flex_col()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, window, cx| {
                    if !this.focus_handle.contains_focused(window, cx) {
                        this.focus_handle.focus(window, cx);
                    }
                }),
            )
            .on_action(cx.listener(|this, _: &SelectNext, _, cx| {
                this.select_next(cx);
            }))
            .on_action(cx.listener(|this, _: &SelectPrev, _, cx| {
                this.select_prev(cx);
            }))
            .on_action(cx.listener(|this, _: &Execute, window, cx| {
                this.execute_selected(window, cx);
            }))
            .on_action(cx.listener(|this, _: &Delete, _, cx| {
                this.delete_selected(cx);
            }))
            .on_action(cx.listener(|this, _: &ToggleFavorite, _, cx| {
                this.toggle_favorite_selected(cx);
            }))
            .on_action(cx.listener(|this, _: &Rename, window, cx| {
                this.start_rename_selected(window, cx);
            }))
            .on_action(cx.listener(|this, _: &FocusSearch, window, cx| {
                this.focus_search(window, cx);
            }))
            .on_action(cx.listener(|this, _: &SaveQuery, window, cx| {
                this.save_selected_history(window, cx);
            }))
            .on_action(cx.listener(|this, _: &Cancel, window, cx| {
                this.cancel(window, cx);
            }))
            .child(self.render_header(cx))
            .child(body)
    }
}

impl EventEmitter<HistoryQuerySelected> for HistoryPanel {}
impl EventEmitter<HistoryPanelClosed> for HistoryPanel {}
impl EventEmitter<QuerySaved> for HistoryPanel {}

fn filter_history_entries(
    entries: &[HistoryEntry],
    query: &str,
    max_entries: usize,
) -> Vec<HistoryEntry> {
    if query.trim().is_empty() {
        return entries.iter().take(max_entries).cloned().collect();
    }

    let query_lower = query.to_lowercase();
    entries
        .iter()
        .filter(|entry| entry.sql.to_lowercase().contains(&query_lower))
        .take(max_entries)
        .cloned()
        .collect()
}

fn filter_saved_queries(entries: &[SavedQuery], query: &str) -> Vec<SavedQuery> {
    let mut filtered: Vec<SavedQuery> = if query.trim().is_empty() {
        entries.to_vec()
    } else {
        let query_lower = query.to_lowercase();
        entries
            .iter()
            .filter(|entry| {
                entry.name.to_lowercase().contains(&query_lower)
                    || entry.sql.to_lowercase().contains(&query_lower)
            })
            .cloned()
            .collect()
    };

    filtered.sort_by(|a, b| {
        b.is_favorite
            .cmp(&a.is_favorite)
            .then_with(|| b.last_used_at.cmp(&a.last_used_at))
    });

    filtered
}

#[cfg(test)]
mod tests {
    use super::{filter_history_entries, filter_saved_queries};
    use dbflux_core::{HistoryEntry, SavedQuery};
    use std::time::Duration;

    #[test]
    fn filters_history_entries_by_query() {
        let entries = vec![
            HistoryEntry::new(
                "SELECT 1".to_string(),
                None,
                None,
                Duration::from_millis(10),
                None,
            ),
            HistoryEntry::new(
                "SELECT 2".to_string(),
                None,
                None,
                Duration::from_millis(10),
                None,
            ),
        ];

        let filtered = filter_history_entries(&entries, "2", 10);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].sql, "SELECT 2");
    }

    #[test]
    fn filters_saved_queries_by_query() {
        let entries = vec![
            SavedQuery::new("Users".to_string(), "SELECT * FROM users".to_string(), None),
            SavedQuery::new(
                "Orders".to_string(),
                "SELECT * FROM orders".to_string(),
                None,
            ),
        ];

        let filtered = filter_saved_queries(&entries, "orders");
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].name, "Orders");
    }
}

#[cfg(test)]
mod panel_tests {
    use super::{
        HistoryPanel, HistoryPanelCallbacks, HistoryPanelClosed, HistoryQuerySelected, PanelMode,
        QuerySaved, history_age_label, history_entry_meta, read_only_notice,
    };
    use dbflux_components::theme;
    use dbflux_core::observability::EventSeverity;
    use dbflux_core::{HistoryEntry, SavedQuery};
    use dbflux_storage::GateReason;
    use dbflux_storage::error::StorageError;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use dbflux_ui_base::user_error::ErrorKind;
    use gpui::{
        AppContext as _, Context, Entity, Focusable as _, TestAppContext, VisualTestContext, Window,
    };
    use gpui_component::Root;
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::time::Duration;

    fn entry(sql: &str, rows: Option<usize>, millis: u64) -> HistoryEntry {
        HistoryEntry::new(
            sql.to_string(),
            None,
            None,
            Duration::from_millis(millis),
            rows,
        )
    }

    fn callbacks(entries: Vec<HistoryEntry>) -> HistoryPanelCallbacks {
        HistoryPanelCallbacks {
            history_provider: Box::new(move |_| entries.clone()),
            saved_provider: Box::new(|_| Vec::new()),
            on_save: Box::new(|_, _| Ok(())),
            on_rename: Box::new(|_, _, _| Ok(())),
            on_delete: Box::new(|_, _| Ok(())),
            on_set_favorite: Box::new(|_, _, _| Ok(())),
            on_mark_used: Box::new(|_, _| Ok(())),
        }
    }

    struct Harness<'a> {
        window: &'a mut VisualTestContext,
        panel: Entity<HistoryPanel>,
        selected: Rc<RefCell<Vec<String>>>,
        closed: Rc<RefCell<usize>>,
    }

    /// A window whose root is the history panel, so its focus handle is in
    /// the rendered tree the way the workspace island puts it there.
    fn harness(cx: &mut TestAppContext) -> Harness<'_> {
        cx.update(gpui_component::init);
        cx.update(theme::init);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host });
        });

        let panel_holder: Rc<RefCell<Option<Entity<HistoryPanel>>>> = Rc::new(RefCell::new(None));
        let holder = panel_holder.clone();

        let (_, window) = cx.add_window_view(|window, cx| {
            let panel = cx.new(|cx| {
                HistoryPanel::new(
                    callbacks(vec![
                        entry("SELECT 1", Some(50), 38),
                        entry("SELECT 2", None, 12),
                    ]),
                    window,
                    cx,
                )
            });
            holder.replace(Some(panel.clone()));
            Root::new(panel, window, cx)
        });

        let panel = panel_holder.borrow().clone().expect("panel is created");
        let selected: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
        let closed = Rc::new(RefCell::new(0));

        window.update(|_, cx| {
            let sink = selected.clone();
            cx.subscribe(&panel, move |_, event: &HistoryQuerySelected, _| {
                sink.borrow_mut().push(event.sql.clone());
            })
            .detach();

            let sink = closed.clone();
            cx.subscribe(&panel, move |_, _: &HistoryPanelClosed, _| {
                *sink.borrow_mut() += 1;
            })
            .detach();
        });

        Harness {
            window,
            panel,
            selected,
            closed,
        }
    }

    /// Loading an entry keeps the island open next to the editor; the modal
    /// used to close on every pick.
    #[gpui::test]
    fn loading_an_entry_keeps_the_panel_open(cx: &mut TestAppContext) {
        let harness = harness(cx);
        let panel = harness.panel.clone();

        harness.window.update(|window, cx| {
            panel.update(cx, |panel, cx| {
                panel.open(window, cx);
                panel.select_next(cx);
                panel.execute_selected(window, cx);
            });
        });
        harness.window.run_until_parked();

        assert_eq!(harness.selected.borrow().as_slice(), ["SELECT 2"]);
        assert_eq!(*harness.closed.borrow(), 0);
        assert!(harness.window.update(|_, cx| panel.read(cx).is_visible()));
    }

    /// Esc leaves the save form for the list first, and closes the panel
    /// only from the list.
    #[gpui::test]
    fn escape_leaves_the_save_form_before_closing(cx: &mut TestAppContext) {
        let harness = harness(cx);
        let panel = harness.panel.clone();

        harness.window.update(|window, cx| {
            panel.update(cx, |panel, cx| {
                panel.open(window, cx);
                panel.save_selected_history(window, cx);
            });
        });

        let saving = harness.window.update(
            |_, cx| matches!(panel.read(cx).mode, PanelMode::Save { ref sql } if sql == "SELECT 1"),
        );
        assert!(saving, "Ctrl+S on a recent entry opens the save form");

        harness.window.update(|window, cx| {
            panel.update(cx, |panel, cx| panel.cancel(window, cx));
        });
        let (browsing, visible) = harness.window.update(|_, cx| {
            let panel = panel.read(cx);
            (matches!(panel.mode, PanelMode::Browse), panel.is_visible())
        });
        assert!(browsing && visible, "the first Esc returns to the list");

        harness.window.update(|window, cx| {
            panel.update(cx, |panel, cx| panel.cancel(window, cx));
        });
        harness.window.run_until_parked();

        assert!(!harness.window.update(|_, cx| panel.read(cx).is_visible()));
        assert_eq!(*harness.closed.borrow(), 1);
    }

    /// Draws the window, which is where focus changes reach their listeners.
    fn redraw(window: &mut VisualTestContext) {
        window.update(|window, _| window.activate_window());
        window.run_until_parked();
        window.update(|window, _| window.refresh());
        window.run_until_parked();
    }

    /// The panel owns the keyboard only while focus is inside it, so an open
    /// history never takes keys from the editor beside it.
    #[gpui::test]
    fn the_panel_owns_the_keyboard_only_while_focused(cx: &mut TestAppContext) {
        let harness = harness(cx);
        let panel = harness.panel.clone();

        harness.window.update(|window, cx| {
            panel.update(cx, |panel, cx| panel.open(window, cx));
        });
        redraw(harness.window);

        assert!(
            harness
                .window
                .update(|_, cx| panel.read(cx).owns_keyboard())
        );

        let elsewhere = harness.window.update(|_, cx| cx.focus_handle());
        harness.window.update(|window, cx| {
            elsewhere.focus(window, cx);
        });
        redraw(harness.window);

        let (visible, owns_keyboard) = harness.window.update(|_, cx| {
            let panel = panel.read(cx);
            (panel.is_visible(), panel.owns_keyboard())
        });
        assert!(visible && !owns_keyboard);

        harness.window.update(|window, cx| {
            panel.read(cx).focus_handle(cx).focus(window, cx);
        });
        redraw(harness.window);

        assert!(
            harness
                .window
                .update(|_, cx| panel.read(cx).owns_keyboard())
        );
    }

    #[test]
    fn ages_use_the_coarsest_whole_unit() {
        assert_eq!(history_age_label(0), "now");
        assert_eq!(history_age_label(59), "now");
        assert_eq!(history_age_label(-5), "now");
        assert_eq!(history_age_label(60 * 5), "5 min ago");
        assert_eq!(history_age_label(60 * 60 * 3 + 10), "3 h ago");
        assert_eq!(history_age_label(60 * 60 * 24 * 2), "2 d ago");
    }

    #[test]
    fn the_meta_line_reads_age_rows_and_duration() {
        let with_rows = entry("SELECT 1", Some(50), 38);
        let without_rows = entry("SELECT 2", None, 12);

        assert_eq!(
            history_entry_meta(&with_rows, with_rows.timestamp),
            "now · 50 rows · 38 ms"
        );
        assert_eq!(
            history_entry_meta(&without_rows, without_rows.timestamp + 120),
            "2 min ago · 12 ms"
        );
    }

    /// The saved queries a panel shows, and what its writes asked for.
    #[derive(Default)]
    struct Store {
        queries: Vec<SavedQuery>,
        refused: bool,
        gate_closed: Option<GateReason>,
        writes: Vec<String>,
    }

    impl Store {
        fn write(&mut self, write: String) -> Result<(), StorageError> {
            self.writes.push(write);
            if let Some(reason) = self.gate_closed {
                return Err(StorageError::SyncGateClosed { reason });
            }
            if self.refused {
                return Err(StorageError::Data("refused".into()));
            }
            Ok(())
        }
    }

    fn saved(name: &str, last_used_at: i64) -> SavedQuery {
        let mut query = SavedQuery::new(name.to_string(), format!("SELECT '{name}'"), None);
        query.last_used_at = last_used_at;
        query
    }

    fn stored_callbacks(store: &Rc<RefCell<Store>>) -> HistoryPanelCallbacks {
        let provider = store.clone();
        let save = store.clone();
        let rename = store.clone();
        let delete = store.clone();
        let favorite = store.clone();
        let used = store.clone();

        HistoryPanelCallbacks {
            history_provider: Box::new(|_| vec![entry("SELECT 1", None, 1)]),
            saved_provider: Box::new(move |_| provider.borrow().queries.clone()),
            on_save: Box::new(move |query, _| {
                save.borrow_mut().write(format!("save {}", query.name))
            }),
            on_rename: Box::new(move |_, name, _| {
                rename.borrow_mut().write(format!("rename {name}"))
            }),
            on_delete: Box::new(move |_, _| delete.borrow_mut().write("delete".into())),
            on_set_favorite: Box::new(move |id, value, _| {
                let mut store = favorite.borrow_mut();
                store.write(format!("favorite {value}"))?;
                if let Some(query) = store.queries.iter_mut().find(|query| query.id == id) {
                    query.is_favorite = value;
                }
                Ok(())
            }),
            on_mark_used: Box::new(move |_, _| used.borrow_mut().write("used".into())),
        }
    }

    struct Stored<'a> {
        window: &'a mut VisualTestContext,
        panel: Entity<HistoryPanel>,
        store: Rc<RefCell<Store>>,
        toasts: Entity<ToastHost>,
        selected: Rc<RefCell<Vec<String>>>,
        saved: Rc<RefCell<usize>>,
    }

    /// A panel on the saved queries "first", "second" and "third".
    fn stored(cx: &mut TestAppContext) -> Stored<'_> {
        cx.update(gpui_component::init);
        cx.update(theme::init);
        let toasts = cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host: host.clone() });
            host
        });
        let store = Rc::new(RefCell::new(Store {
            queries: vec![saved("first", 30), saved("second", 20), saved("third", 10)],
            ..Store::default()
        }));

        let holder: Rc<RefCell<Option<Entity<HistoryPanel>>>> = Rc::default();
        let writer = holder.clone();
        let callbacks = stored_callbacks(&store);
        let (_, window) = cx.add_window_view(|window, cx| {
            let panel = cx.new(|cx| HistoryPanel::new(callbacks, window, cx));
            writer.replace(Some(panel.clone()));
            Root::new(panel, window, cx)
        });
        let panel = holder.borrow().clone().expect("panel is created");

        let selected: Rc<RefCell<Vec<String>>> = Rc::default();
        let saved: Rc<RefCell<usize>> = Rc::default();
        window.update(|_, cx| {
            let sink = selected.clone();
            cx.subscribe(&panel, move |_, event: &HistoryQuerySelected, _| {
                sink.borrow_mut().push(event.sql.clone());
            })
            .detach();
            let sink = saved.clone();
            cx.subscribe(&panel, move |_, _: &QuerySaved, _| *sink.borrow_mut() += 1)
                .detach();
        });
        window.update(|window, cx| {
            panel.update(cx, |panel, cx| panel.open_saved_tab(window, cx));
        });

        Stored {
            window,
            panel,
            store,
            toasts,
            selected,
            saved,
        }
    }

    impl Stored<'_> {
        fn act(
            &mut self,
            action: impl FnOnce(&mut HistoryPanel, &mut Window, &mut Context<HistoryPanel>),
        ) {
            let panel = self.panel.clone();
            self.window.update(|window, cx| {
                panel.update(cx, |panel, cx| action(panel, window, cx));
            });
            self.window.run_until_parked();
        }

        fn toasts(&mut self) -> (usize, Option<String>) {
            let host = self.toasts.clone();
            self.window.update(|_, cx| {
                let host = host.read(cx);
                (host.toast_count(), host.last_toast_title())
            })
        }

        /// The name of the saved query Enter would load.
        fn highlighted(&mut self) -> String {
            self.selected.borrow_mut().clear();
            self.act(|panel, window, cx| panel.execute_selected(window, cx));
            self.selected.borrow().first().cloned().unwrap_or_default()
        }

        fn type_rename(&mut self, name: &str) {
            self.act(|panel, window, cx| {
                panel.start_rename_selected(window, cx);
                panel
                    .rename_input
                    .update(cx, |input, cx| input.set_value(name, window, cx));
                panel.finish_rename(window, cx);
            });
        }

        fn writes(&self) -> Vec<String> {
            self.store.borrow().writes.clone()
        }
    }

    #[gpui::test]
    fn a_refused_save_is_told_once_and_keeps_the_typed_name(cx: &mut TestAppContext) {
        let mut stored = stored(cx);
        stored.store.borrow_mut().refused = true;

        stored.act(|panel, window, cx| {
            panel.mode = PanelMode::Save {
                sql: "SELECT 1".into(),
            };
            panel
                .save_name_input
                .update(cx, |input, cx| input.set_value("mine", window, cx));
            panel.confirm_save(window, cx);
        });

        assert_eq!(
            stored.toasts(),
            (1, Some("Could not save the query".to_string()))
        );
        assert_eq!(*stored.saved.borrow(), 0);
        stored.act(|panel, _, cx| {
            assert!(matches!(panel.mode, PanelMode::Save { .. }));
            assert_eq!(panel.save_name_input.read(cx).value(), "mine");
        });
    }

    #[gpui::test]
    fn a_refused_rename_is_told_once_and_stays_open_with_its_text(cx: &mut TestAppContext) {
        let mut stored = stored(cx);
        stored.store.borrow_mut().refused = true;

        stored.type_rename("renamed");

        assert_eq!(
            stored.toasts(),
            (1, Some("Could not rename the query".to_string()))
        );
        stored.act(|panel, _, cx| {
            assert!(panel.editing_id.is_some());
            assert_eq!(panel.rename_input.read(cx).value(), "renamed");
        });
    }

    /// Each write the sync gate refuses says why, once, and leaves the panel
    /// as it was.
    #[gpui::test]
    fn a_write_while_synced_items_are_read_only_tells_why(cx: &mut TestAppContext) {
        let mut stored = stored(cx);
        stored.store.borrow_mut().gate_closed = Some(GateReason::Offline);
        let told = |count| (count, Some("Read-only while offline".to_string()));

        stored.act(|panel, _, cx| panel.delete_selected(cx));
        assert_eq!(stored.toasts(), told(1));

        stored.act(|panel, _, cx| panel.toggle_favorite_selected(cx));
        assert_eq!(stored.toasts(), told(2));

        stored.type_rename("renamed");
        assert_eq!(stored.toasts(), told(3));
        stored.act(|panel, _, cx| {
            assert!(panel.editing_id.is_some());
            assert_eq!(panel.rename_input.read(cx).value(), "renamed");
            panel.editing_id = None;
        });

        stored.act(|panel, window, cx| {
            panel.mode = PanelMode::Save {
                sql: "SELECT 1".into(),
            };
            panel
                .save_name_input
                .update(cx, |input, cx| input.set_value("mine", window, cx));
            panel.confirm_save(window, cx);
        });
        assert_eq!(stored.toasts(), told(4));
        assert_eq!(*stored.saved.borrow(), 0);
        stored.act(|panel, _, cx| {
            assert!(matches!(panel.mode, PanelMode::Save { .. }));
            assert_eq!(panel.save_name_input.read(cx).value(), "mine");
        });
    }

    #[test]
    fn a_read_only_notice_says_why_and_is_no_storage_failure() {
        const STOPPED: (&str, &str) = (
            "Synced items are read-only while sync is stopped",
            "See Settings › Sync.",
        );
        let cases = [
            (
                GateReason::Offline,
                (
                    "Read-only while offline",
                    "Saved queries open and run. Changing them needs the sync server.",
                ),
            ),
            (
                GateReason::ReadOnlyAccount,
                (
                    "This account is read-only",
                    "The server set this account to read-only. You can still read everything, \
                     revoke devices and recover the account.",
                ),
            ),
            (GateReason::Stopped, STOPPED),
            (GateReason::NotStarted, STOPPED),
            (GateReason::OtherProcess, STOPPED),
        ];

        for (reason, (title, body)) in cases {
            let notice = read_only_notice(reason);

            assert_eq!(
                (notice.summary.as_str(), notice.suggested_action.as_deref()),
                (title, Some(body)),
                "{reason:?}"
            );
            assert_eq!(
                (notice.kind, notice.severity, notice.cause),
                (ErrorKind::User, EventSeverity::Warn, None),
                "{reason:?}"
            );
        }
    }

    #[gpui::test]
    fn a_rename_left_as_it_was_writes_nothing(cx: &mut TestAppContext) {
        let mut stored = stored(cx);

        stored.type_rename("first");

        assert!(stored.writes().is_empty(), "{:?}", stored.writes());
        stored.act(|panel, _, _| assert!(panel.editing_id.is_none()));
    }

    #[gpui::test]
    fn a_refused_delete_and_favorite_are_each_told(cx: &mut TestAppContext) {
        let mut stored = stored(cx);
        stored.store.borrow_mut().refused = true;

        stored.act(|panel, _, cx| panel.delete_selected(cx));
        assert_eq!(
            stored.toasts(),
            (1, Some("Could not delete the query".to_string()))
        );

        stored.act(|panel, _, cx| panel.toggle_favorite_selected(cx));
        assert_eq!(
            stored.toasts(),
            (2, Some("Could not change the favorite".to_string()))
        );
    }

    #[gpui::test]
    fn a_refused_date_of_use_tells_nothing_and_the_query_still_loads(cx: &mut TestAppContext) {
        let mut stored = stored(cx);
        stored.store.borrow_mut().refused = true;

        assert_eq!(stored.highlighted(), "SELECT 'first'");

        assert_eq!(stored.toasts(), (0, None));
    }

    #[gpui::test]
    fn a_favorite_asks_for_the_opposite_of_what_is_shown(cx: &mut TestAppContext) {
        let mut stored = stored(cx);

        stored.act(|panel, _, cx| panel.toggle_favorite_selected(cx));
        stored.act(|panel, _, cx| panel.toggle_favorite_selected(cx));

        assert_eq!(stored.writes(), ["favorite true", "favorite false"]);
    }

    #[gpui::test]
    fn the_selection_follows_its_query_when_the_list_changes(cx: &mut TestAppContext) {
        let mut stored = stored(cx);
        stored.act(|panel, _, cx| panel.select_next(cx));

        // A favorite moves "second" to the top.
        stored.act(|panel, _, cx| panel.toggle_favorite_selected(cx));
        assert_eq!(stored.highlighted(), "SELECT 'second'");

        stored
            .store
            .borrow_mut()
            .queries
            .insert(0, saved("newer", 40));
        stored.act(|panel, window, cx| panel.saved_queries_reloaded(window, cx));
        assert_eq!(stored.highlighted(), "SELECT 'second'");
    }

    #[gpui::test]
    fn a_query_that_is_gone_after_reading_again_drops_its_rename(cx: &mut TestAppContext) {
        let mut stored = stored(cx);
        stored.act(|panel, _, cx| panel.select_next(cx));
        stored.act(|panel, window, cx| panel.start_rename_selected(window, cx));

        stored
            .store
            .borrow_mut()
            .queries
            .retain(|query| query.name != "second");
        stored.act(|panel, window, cx| panel.saved_queries_reloaded(window, cx));

        stored.act(|panel, _, _| assert!(panel.editing_id.is_none()));
        assert_eq!(stored.highlighted(), "SELECT 'third'");
    }

    struct Gated<'a> {
        rig: Stored<'a>,
        gate: dbflux_storage::SyncGate,
    }

    /// The stored panel under a gate, with saved queries synced if `synced`.
    fn gated(cx: &mut TestAppContext, synced: bool) -> Gated<'_> {
        let runtime =
            dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage");
        let gate = runtime.sync_gate();
        if synced {
            runtime
                .change_tracking()
                .expect("tracking")
                .choose(
                    "space",
                    &[dbflux_storage::KindChoice::Enable {
                        collection: dbflux_storage::SyncCollection::SavedSqlQuery,
                        generation: 1,
                    }],
                    None,
                )
                .expect("enable");
        }
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                dbflux_ui_base::AppStateEntity::new_with_storage_runtime(runtime)
                    .expect("app state")
            })
        });
        gate.set(dbflux_storage::GateState::Open);

        let rig = stored(cx);
        let panel = rig.panel.clone();
        rig.window.update(|_, cx| {
            let monitor = dbflux_ui_base::sync::read_only(&app_state, cx);
            panel.update(cx, |panel, cx| panel.watch_read_only(monitor, cx));
        });
        rig.window.run_until_parked();

        Gated { rig, gate }
    }

    impl Gated<'_> {
        fn gate(&mut self, reason: Option<GateReason>) {
            self.gate.set(match reason {
                Some(reason) => dbflux_storage::GateState::Closed {
                    reason,
                    open_kinds: Vec::new(),
                },
                None => dbflux_storage::GateState::Open,
            });
            self.rig.window.run_until_parked();
        }

        fn drawn(&mut self, selector: &'static str) -> bool {
            self.rig.window.debug_bounds(selector).is_some()
        }

        fn writes(&self) -> Vec<String> {
            self.rig.store.borrow().writes.clone()
        }
    }

    /// The clickable elements of the panel of saved queries under a closed
    /// gate.
    const READ_ONLY_PANEL: dbflux_ui_base::keyboard_coverage::SurfaceRegistry =
        dbflux_ui_base::keyboard_coverage::SurfaceRegistry {
            name: "history panel, read only",
            contexts: &[dbflux_app::keymap::ContextId::HistoryModal],
            entries: &[
                (
                    "history-read-only-help",
                    dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
                ),
                (
                    "history-favorite-*",
                    dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(
                        dbflux_app::keymap::Command::ToggleFavorite,
                    ),
                ),
                (
                    "history-search-toggle",
                    dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(
                        dbflux_app::keymap::Command::FocusSearch,
                    ),
                ),
                (
                    "saved-query-*",
                    dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(
                        dbflux_app::keymap::Command::Execute,
                    ),
                ),
                (
                    "seg-ctl-item-*",
                    dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(
                        dbflux_app::keymap::Command::NextPanelTab,
                    ),
                ),
            ],
        };

    #[gpui::test]
    fn the_read_only_panel_is_covered(cx: &mut TestAppContext) {
        let mut gated = gated(cx, true);
        let capture = dbflux_ui_base::keyboard_coverage::FrameCapture::observe(gated.rig.window);
        gated.gate(Some(GateReason::Offline));
        gated.rig.window.update(|window, _| window.refresh());
        gated.rig.window.run_until_parked();

        let covered = dbflux_ui_base::keyboard_coverage::Coverage::new(READ_ONLY_PANEL)
            .assert_covered(&capture.frame(gated.rig.window));

        assert!(
            covered.iter().any(|id| id == "history-read-only-help"),
            "{covered:?}"
        );
    }

    #[gpui::test]
    fn the_favourite_button_is_a_button_with_a_name(cx: &mut TestAppContext) {
        let gated = gated(cx, false);
        let capture = dbflux_ui_base::keyboard_coverage::FrameCapture::observe(gated.rig.window);
        gated.rig.window.update(|window, _| window.refresh());
        gated.rig.window.run_until_parked();

        let frame = capture.frame(gated.rig.window);
        let star = frame
            .nodes()
            .find(|(_, node)| node.id().starts_with("history-favorite-"))
            .map(|(_, node)| format!("{:?}", frame.accessibility_node(node)))
            .expect("the star");

        assert!(star.contains("Button"), "{star}");
        assert!(star.contains("Toggle favorite"), "{star}");
    }

    #[gpui::test]
    fn a_closed_gate_locks_the_saved_queries_and_an_open_one_frees_them(cx: &mut TestAppContext) {
        let mut gated = gated(cx, true);
        assert!(!gated.drawn("history-read-only"));
        assert!(!gated.drawn("history-lock-0"));

        gated.gate(Some(GateReason::Offline));

        assert!(gated.drawn("history-read-only"));
        for lock in ["history-lock-0", "history-lock-1", "history-lock-2"] {
            assert!(gated.drawn(lock), "{lock}");
        }

        gated.rig.act(|panel, window, cx| {
            panel.select_next(cx);
            panel.start_rename_selected(window, cx);
            assert!(panel.editing_id.is_none(), "no rename");
            panel.delete_selected(cx);
            panel.toggle_favorite_selected(cx);
        });
        let star = gated
            .rig
            .window
            .debug_bounds("history-favorite-0")
            .expect("the star");
        gated
            .rig
            .window
            .simulate_click(star.center(), Default::default());
        assert_eq!(gated.writes(), Vec::<String>::new());
        assert!(
            gated.rig.selected.borrow().is_empty(),
            "the star opens nothing"
        );

        gated.rig.act(|panel, window, cx| {
            panel.set_active_tab(super::HistoryTab::Recent, cx);
            panel.select_next(cx);
            panel.save_selected_history(window, cx);
            assert!(panel.save_form_name(cx).is_none(), "no save form");
            panel.open_saved_tab(window, cx);
            panel.select_next(cx);
            panel.execute_selected(window, cx);
        });
        assert_eq!(gated.rig.selected.borrow().len(), 1, "opening still works");
        assert_eq!(gated.writes(), vec!["used".to_owned()]);

        gated.gate(None);

        assert!(!gated.drawn("history-read-only"));
        assert!(!gated.drawn("history-lock-0"));
        gated.rig.act(|panel, _, cx| panel.delete_selected(cx));
        assert_eq!(gated.writes().last().map(String::as_str), Some("delete"));
    }

    #[gpui::test]
    fn a_starting_sync_disables_without_a_word(cx: &mut TestAppContext) {
        let mut gated = gated(cx, true);
        gated.gate(Some(GateReason::NotStarted));

        assert!(!gated.drawn("history-read-only"));
        assert!(!gated.drawn("history-lock-0"));
        gated.rig.act(|panel, _, cx| {
            panel.select_next(cx);
            panel.delete_selected(cx);
        });
        assert_eq!(gated.writes(), Vec::<String>::new());
    }

    #[gpui::test]
    fn saved_queries_that_are_not_synced_change_as_before(cx: &mut TestAppContext) {
        let mut gated = gated(cx, false);
        gated.gate(Some(GateReason::Offline));

        assert!(!gated.drawn("history-read-only"));
        assert!(!gated.drawn("history-lock-0"));
        gated.rig.act(|panel, _, cx| {
            panel.select_next(cx);
            panel.delete_selected(cx);
        });
        assert_eq!(gated.writes(), vec!["delete".to_owned()]);
    }
}
