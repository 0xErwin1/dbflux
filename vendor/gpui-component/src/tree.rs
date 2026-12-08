use std::rc::Rc;

use gpui::{
    AnyElement, App, Context, ElementId, Entity, InteractiveElement as _, IntoElement, ParentElement as _,
    RenderOnce, StyleRefinement, Styled, Window, div,
};

use crate::{
    Selectable as _, StyledExt,
    list::ListItem,
    menu::{ContextMenuExt as _, PopupMenu},
    scroll::ScrollableElement,
};

pub use gpui_base::{TreeEntry, TreeEntryState, TreeEvent, TreeItem, TreeState};

/// Create a [`Tree`].
pub fn tree<R>(state: &Entity<TreeState>, render_item: R) -> Tree
where
    R: Fn(usize, &TreeEntry, bool, &mut Window, &mut App) -> ListItem + 'static,
{
    Tree::new(state, render_item)
}

type RenderItem = dyn Fn(usize, &TreeEntry, bool, &mut Window, &mut App) -> ListItem;
type RenderRow = dyn Fn(usize, &TreeEntry, TreeEntryState, &mut Window, &mut App) -> AnyElement;

/// How each visible entry becomes an element.
#[derive(Clone)]
enum RowSource {
    /// The legacy path: the caller builds a [`ListItem`] on every render and
    /// the tree decorates it.
    Item(Rc<RenderItem>),
    /// Opt-in: the caller returns the finished row, normally a cached view
    /// that owns its own selection, disabled and context-menu presentation.
    Row(Rc<RenderRow>),
}
type ContextMenuBuilder =
    dyn Fn(usize, &TreeEntry, PopupMenu, &mut Window, &mut Context<TreeState>) -> PopupMenu;

/// A styled tree view that preserves the legacy `gpui-component` API while
/// delegating tree behavior and interaction state to `gpui-base`.
#[derive(IntoElement)]
pub struct Tree {
    id: ElementId,
    state: Entity<TreeState>,
    style: StyleRefinement,
    render_item: RowSource,
    context_menu_builder: Option<Rc<ContextMenuBuilder>>,
}

impl Tree {
    pub fn new<R>(state: &Entity<TreeState>, render_item: R) -> Self
    where
        R: Fn(usize, &TreeEntry, bool, &mut Window, &mut App) -> ListItem + 'static,
    {
        Self {
            id: ElementId::Name(format!("tree-{}", state.entity_id()).into()),
            state: state.clone(),
            style: StyleRefinement::default(),
            render_item: RowSource::Item(Rc::new(render_item)),
            context_menu_builder: None,
        }
    }

    /// Create a tree whose rows are built by `render_row`, which receives the
    /// entry's interaction state and returns the finished row element.
    ///
    /// The tree adds nothing to the row, so `render_row` may return a cached
    /// view: a row whose inputs did not change then replays instead of
    /// rebuilding, laying out and painting again. The row owns its selected,
    /// disabled and secondary-selected presentation, and the tree's own
    /// context-menu builder does not apply.
    pub fn with_rows<R>(state: &Entity<TreeState>, render_row: R) -> Self
    where
        R: Fn(usize, &TreeEntry, TreeEntryState, &mut Window, &mut App) -> AnyElement + 'static,
    {
        Self {
            id: ElementId::Name(format!("tree-{}", state.entity_id()).into()),
            state: state.clone(),
            style: StyleRefinement::default(),
            render_item: RowSource::Row(Rc::new(render_row)),
            context_menu_builder: None,
        }
    }

    /// Add a context menu to the tree.
    pub fn context_menu<F>(mut self, f: F) -> Self
    where
        F: Fn(usize, &TreeEntry, PopupMenu, &mut Window, &mut Context<TreeState>) -> PopupMenu
            + 'static,
    {
        self.context_menu_builder = Some(Rc::new(f));
        self
    }
}

impl Styled for Tree {
    fn style(&mut self) -> &mut StyleRefinement {
        &mut self.style
    }
}

impl RenderOnce for Tree {
    fn render(self, _: &mut Window, cx: &mut App) -> impl IntoElement {
        let state = self.state.clone();
        let render_item = self.render_item;
        let context_menu_builder = self.context_menu_builder;
        let scroll_handle = self.state.read(cx).scroll_handle().clone();

        div()
            .id(self.id)
            .size_full()
            .child(
                gpui_base::Tree::new(&self.state)
                    .item(move |ix, entry, entry_state, window, cx| {
                        let render_item = match &render_item {
                            RowSource::Row(render_row) => {
                                return render_row(ix, entry, entry_state, window, cx);
                            }
                            RowSource::Item(render_item) => render_item,
                        };
                        // Capture only the id: cloning the entry would deep-clone
                        // its whole subtree for every visible row on every frame.
                        let id = entry.item().id.clone();
                        let context_menu_builder = context_menu_builder.clone();
                        let context_menu_state = state.clone();
                        let item = render_item(ix, entry, entry_state.is_selected(), window, cx)
                            .disabled(entry.is_disabled())
                            .selected(entry_state.is_selected())
                            .secondary_selected(entry_state.is_right_clicked());

                        div()
                            .child(item)
                            .context_menu(move |menu, window, cx| {
                                let Some(build) = context_menu_builder.as_ref() else {
                                    return menu;
                                };
                                context_menu_state.update(cx, |state, cx| {
                                    let Some(entry) = state
                                        .entry(ix)
                                        .filter(|entry| entry.item().id == id)
                                        .filter(|entry| !entry.is_disabled())
                                        .cloned()
                                    else {
                                        return menu;
                                    };
                                    build(ix, &entry, menu, window, cx)
                                })
                            })
                            .into_any_element()
                    })
                    .list_style(StyleRefinement::default().flex_grow_1().size_full())
                    .relative()
                    .size_full(),
            )
            .refine_style(&self.style)
            .vertical_scrollbar(&scroll_handle)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_tree_types_are_base_types() {
        fn accepts_base(_: gpui_base::TreeItem) {}
        accepts_base(TreeItem::new("id", "Label"));
    }
}
