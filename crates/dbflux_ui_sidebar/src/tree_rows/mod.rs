//! Cached views for the rows of the connections tree (S12).
//!
//! Each visible row is its own view, replayed from GPUI's view cache while its
//! inputs hold. GPUI drops a notify made during a draw, so a row cannot be
//! invalidated from the tree's render: [`Sidebar::sync_tree_rows`] runs when
//! the sidebar or its tree notifies, outside any draw, compares each live
//! row's [`row_fingerprint`] with the one it drew and notifies only the rows
//! that differ.
//!
//! Every row view must sit under uncached ancestors. A cached view that
//! renders makes every cached view below it render too, and a notify dirties
//! all ancestors of the notifying view.

use std::{
    collections::{HashMap, HashSet},
    hash::{DefaultHasher, Hash, Hasher},
    rc::Rc,
};

use dbflux_components::tokens::TreeMetrics;
use gpui::{
    AnyElement, App, AppContext as _, Context, Entity, IntoElement, ParentElement as _, Render,
    SharedString, StyleRefinement, Styled as _, Window, div,
};
use gpui_component::Selectable as _;
use gpui_component::tree::{TreeEntry, TreeEntryState};

use crate::Sidebar;
use crate::connection_failure::parse_failure_row_id;
use crate::parse_node_id;
use crate::render_tree::{RowEntry, TreeRenderParams, is_row_renamed, render_tree_item};

#[cfg(test)]
mod tests;

/// One tree row: the data [`render_tree_item`] draws from, as plain fields.
pub(crate) struct SidebarTreeRow {
    ix: usize,
    entry: RowEntry,
    state: TreeEntryState,
    params: Rc<TreeRenderParams>,
    fingerprint: u64,
}

impl Render for SidebarTreeRow {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let item = render_tree_item(
            &self.params,
            self.ix,
            &self.entry,
            self.state.is_selected(),
            cx,
        )
        .disabled(self.entry.is_disabled)
        .selected(self.state.is_selected())
        .secondary_selected(self.state.is_right_clicked());

        div().child(item)
    }
}

/// The live row views of the connections tree, by tree item id.
#[derive(Default)]
pub(crate) struct TreeRows {
    views: HashMap<SharedString, Entity<SidebarTreeRow>>,
    /// Ids drawn since the last sync; rows outside it scrolled out of view.
    drawn: HashSet<SharedString>,
    params: Option<Rc<TreeRenderParams>>,
}

impl TreeRows {
    #[cfg(test)]
    pub(crate) fn view(&self, id: &str) -> Option<&Entity<SidebarTreeRow>> {
        self.views.get(id)
    }
}

/// The element for one visible entry: its cached row view, created on first
/// sight. Called while the tree draws, so it never notifies.
pub(crate) fn row_element(
    sidebar: &Entity<Sidebar>,
    ix: usize,
    entry: &TreeEntry,
    state: TreeEntryState,
    cx: &mut App,
) -> AnyElement {
    let rows = sidebar.read(cx).tree_rows.clone();
    let id = entry.item().id.clone();

    let existing = {
        let mut rows = rows.borrow_mut();
        rows.drawn.insert(id.clone());
        rows.views.get(&id).cloned()
    };

    let view = match existing {
        Some(view) => view,
        None => {
            let cached = rows.borrow().params.clone();
            let params = cached.unwrap_or_else(|| {
                let params = Rc::new(
                    sidebar
                        .read(cx)
                        .connections_tree_params(sidebar.clone(), cx),
                );
                rows.borrow_mut().params = Some(params.clone());
                params
            });
            let entry = RowEntry::from_tree_entry(entry);
            let fingerprint = row_fingerprint(&params, ix, &entry, state);
            let view = cx.new(|_| SidebarTreeRow {
                ix,
                entry,
                state,
                params,
                fingerprint,
            });
            rows.borrow_mut().views.insert(id, view.clone());
            view
        }
    };

    view.cached(
        StyleRefinement::default()
            .w_full()
            .h(TreeMetrics::ROW_HEIGHT),
    )
    .into_any_element()
}

impl Sidebar {
    /// Brings every live row view up to date with the sidebar and tree state,
    /// notifying the rows whose inputs changed and no other.
    pub(crate) fn sync_tree_rows(&mut self, cx: &mut Context<Self>) {
        let rows = self.tree_rows.clone();
        let mut rows = rows.borrow_mut();
        rows.params = None;

        if !rows.drawn.is_empty() {
            let drawn = std::mem::take(&mut rows.drawn);
            rows.views.retain(|id, _| drawn.contains(id));
        }
        if rows.views.is_empty() {
            return;
        }

        let params = Rc::new(self.connections_tree_params(cx.entity(), cx));
        rows.params = Some(params.clone());

        for (id, view) in &rows.views {
            let changed = {
                let tree = self.tree_state.read(cx);
                tree.index_of(id).and_then(|ix| {
                    let entry = tree.entry(ix)?;
                    let state = TreeEntryState::new(
                        tree.selected_index() == Some(ix),
                        tree.right_clicked_index() == Some(ix),
                    );
                    let entry = RowEntry::from_tree_entry(entry);
                    let fingerprint = row_fingerprint(&params, ix, &entry, state);

                    (view.read(cx).fingerprint != fingerprint).then_some((
                        ix,
                        entry,
                        state,
                        fingerprint,
                    ))
                })
            };

            if let Some((ix, entry, state, fingerprint)) = changed {
                view.update(cx, |row, cx| {
                    row.ix = ix;
                    row.entry = entry;
                    row.state = state;
                    row.params = params.clone();
                    row.fingerprint = fingerprint;
                    cx.notify();
                });
            }
        }
    }
}

/// A hash of every input [`render_tree_item`] reads for this row, other than
/// the theme and fonts (the row reads those when it renders, and a window
/// refresh renders every cached view).
///
/// The destructuring is exhaustive on purpose: a new field in
/// [`TreeRenderParams`] fails to compile here until it is hashed or named as
/// constant, so a row cannot go stale on it.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
pub(crate) fn row_fingerprint(
    params: &TreeRenderParams,
    ix: usize,
    entry: &RowEntry,
    state: TreeEntryState,
) -> u64 {
    let TreeRenderParams {
        connections,
        connect_failures,
        failure_details,
        connecting,
        remote_busy,
        code_gen_capabilities,
        active_id,
        profile_icons,
        profile_icon_tones,
        profile_environments,
        connection_latencies,
        active_databases,
        // Constant for the sidebar: handles the row's callbacks resolve at
        // event time.
        sidebar_entity: _,
        rename_input: _,
        multi_selection,
        pending_delete,
        drop_target,
        scripts_drop_target,
        editing_id: _,
        editing_script_path: _,
        gutter_metadata,
        key_counts,
        machine_rows,
        hovered_item_id,
    } = params;

    let mut hasher = DefaultHasher::new();
    // Exhaustive: a field added to the snapshot fails to compile here until
    // it is hashed.
    let RowEntry {
        id,
        label,
        depth,
        is_folder,
        is_expanded,
        is_disabled,
    } = entry;
    let id: &str = id.as_ref();

    (
        ix,
        depth,
        id,
        label.as_ref(),
        is_folder,
        is_expanded,
        is_disabled,
        state.is_selected(),
        state.is_right_clicked(),
    )
        .hash(&mut hasher);

    let parsed_id = parse_node_id(id);
    is_row_renamed(params, &parsed_id).hash(&mut hasher);

    let profile_id = parse_failure_row_id(id)
        .map(|(profile_id, _)| profile_id)
        .or_else(|| parsed_id.as_ref().and_then(|node| node.profile_id()));
    if let Some(profile_id) = profile_id {
        connections.contains(&profile_id).hash(&mut hasher);
        (*active_id == Some(profile_id)).hash(&mut hasher);
        connect_failures
            .get(&profile_id)
            .map(|tooltip| tooltip.as_ref())
            .hash(&mut hasher);
        failure_details
            .get(&profile_id)
            .map(|failure| (&failure.summary, &failure.detail))
            .hash(&mut hasher);
        connecting.contains(&profile_id).hash(&mut hasher);
        remote_busy.get(&profile_id).hash(&mut hasher);
        connection_latencies.get(&profile_id).hash(&mut hasher);
        profile_icons
            .get(&profile_id)
            .map(std::mem::discriminant)
            .hash(&mut hasher);
        profile_icon_tones
            .get(&profile_id)
            .map(std::mem::discriminant)
            .hash(&mut hasher);
        code_gen_capabilities
            .get(&profile_id)
            .map(|capabilities| capabilities.bits())
            .hash(&mut hasher);
        active_databases.get(&profile_id).hash(&mut hasher);
        profile_environments
            .get(&profile_id)
            .map(|definition| {
                (
                    definition.reference.storage_id(),
                    definition.name.as_deref(),
                    definition.tone,
                )
            })
            .hash(&mut hasher);
    }

    // A machine row and every slice of its block draw the same row model.
    let machine_id = match parsed_id.as_ref() {
        Some(dbflux_core::SchemaNodeId::Machine { machine_id }) => Some(machine_id.clone()),
        _ => crate::machines::tree::parse_detail_row_id(id).map(|(machine_id, _)| machine_id),
    };
    if let Some(machine_id) = machine_id {
        machine_rows.get(&machine_id).hash(&mut hasher);
    }

    key_counts.get(id).hash(&mut hasher);
    gutter_metadata
        .get(id)
        .map(|gutter| (gutter.depth, gutter.is_last, &gutter.ancestors_continue))
        .hash(&mut hasher);

    // A dragged row carries the whole multi-selection, so the set matters
    // only to the rows inside it.
    if multi_selection.contains(id) {
        let mut members: Vec<&String> = multi_selection.iter().collect();
        members.sort_unstable();
        members.hash(&mut hasher);
    }
    pending_delete
        .as_deref()
        .is_some_and(|pending| pending == id)
        .hash(&mut hasher);
    for target in [drop_target, scripts_drop_target] {
        target
            .as_ref()
            .filter(|target| target.item_id == id)
            .map(|target| std::mem::discriminant(&target.position))
            .hash(&mut hasher);
    }
    hovered_item_id
        .as_ref()
        .is_some_and(|hovered| hovered.as_ref() == id)
        .hash(&mut hasher);

    hasher.finish()
}
