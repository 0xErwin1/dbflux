//! Which Schema entries of the command palette apply to the active diagram.
//! The palette lists an entry only when it can act on what the user is
//! looking at: the edit commands only in Edit mode (06), and the ones that
//! need a selection or pending changes only then.

use super::SchemaVizDocument;

/// What the palette reads from the active diagram tab.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchemaPaletteContext {
    /// The diagram shows the whole database, the one that can be edited.
    pub whole_database: bool,
    /// The diagram has loaded.
    pub ready: bool,
    pub editing: bool,
    pub has_selection: bool,
    pub pending: usize,
    pub review_open: bool,
    pub applying: bool,
}

impl SchemaPaletteContext {
    /// Whether the palette entry `command_id` applies. Ids that are not
    /// diagram commands always do.
    pub fn shows(&self, command_id: &str) -> bool {
        let edits = self.editing && self.ready && !self.applying;
        match command_id {
            "schema_toggle_edit" => self.whole_database && self.ready && !self.applying,
            "schema_find_table" => self.ready,
            "schema_add_table" => edits,
            "schema_add_column" | "schema_foreign_key" | "schema_rename_table" => {
                edits && self.has_selection
            }
            "schema_discard_changes" | "schema_apply_changes" => edits && self.pending > 0,
            "schema_review_changes" => edits && self.pending > 0 && !self.review_open,
            _ => true,
        }
    }
}

impl SchemaVizDocument {
    pub fn palette_context(&self) -> SchemaPaletteContext {
        SchemaPaletteContext {
            whole_database: matches!(self.mode, super::SchemaVizMode::Global),
            ready: self.load_status == super::LoadStatus::Ready && self.graph.is_some(),
            editing: self.is_editing(),
            has_selection: self.selected_node.is_some(),
            pending: self.edit.summary.pending,
            review_open: self.review.open,
            applying: self.review.is_applying(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::SchemaPaletteContext;

    const EDIT_ENTRIES: [&str; 6] = [
        "schema_add_table",
        "schema_add_column",
        "schema_foreign_key",
        "schema_rename_table",
        "schema_discard_changes",
        "schema_apply_changes",
    ];

    fn viewing() -> SchemaPaletteContext {
        SchemaPaletteContext {
            whole_database: true,
            ready: true,
            ..SchemaPaletteContext::default()
        }
    }

    #[test]
    fn view_mode_hides_every_edit_entry_and_keeps_the_switch_and_find() {
        let context = viewing();
        for id in EDIT_ENTRIES.into_iter().chain(["schema_review_changes"]) {
            assert!(!context.shows(id), "{id} is hidden in View mode");
        }
        assert!(context.shows("schema_toggle_edit"));
        assert!(context.shows("schema_find_table"));
    }

    #[test]
    fn edit_mode_lists_what_the_selection_and_the_changes_allow() {
        let editing = SchemaPaletteContext {
            editing: true,
            ..viewing()
        };
        assert!(editing.shows("schema_add_table"));
        for id in [
            "schema_add_column",
            "schema_foreign_key",
            "schema_rename_table",
        ] {
            assert!(!editing.shows(id), "{id} needs a selected table");
        }
        for id in [
            "schema_discard_changes",
            "schema_review_changes",
            "schema_apply_changes",
        ] {
            assert!(!editing.shows(id), "{id} needs pending changes");
        }

        let with_changes = SchemaPaletteContext {
            has_selection: true,
            pending: 2,
            ..editing
        };
        for id in EDIT_ENTRIES.into_iter().chain(["schema_review_changes"]) {
            assert!(with_changes.shows(id), "{id} applies");
        }
    }

    #[test]
    fn an_open_review_offers_apply_instead_of_review() {
        let reviewing = SchemaPaletteContext {
            editing: true,
            pending: 1,
            review_open: true,
            ..viewing()
        };
        assert!(!reviewing.shows("schema_review_changes"));
        assert!(reviewing.shows("schema_apply_changes"));
    }

    #[test]
    fn nothing_is_offered_while_statements_run_or_before_the_diagram_loads() {
        let applying = SchemaPaletteContext {
            editing: true,
            pending: 1,
            has_selection: true,
            applying: true,
            ..viewing()
        };
        for id in EDIT_ENTRIES.into_iter().chain(["schema_toggle_edit"]) {
            assert!(!applying.shows(id), "{id} is locked while applying");
        }

        let loading = SchemaPaletteContext::default();
        assert!(!loading.shows("schema_find_table"));
        assert!(!loading.shows("schema_toggle_edit"));
    }

    #[test]
    fn a_focused_diagram_cannot_switch_to_edit() {
        let focused = SchemaPaletteContext {
            whole_database: false,
            ..viewing()
        };
        assert!(!focused.shows("schema_toggle_edit"));
        assert!(focused.shows("schema_find_table"));
    }

    #[test]
    fn other_palette_entries_are_never_filtered() {
        assert!(SchemaPaletteContext::default().shows("new_query_tab"));
        assert!(SchemaPaletteContext::default().shows("schema_design"));
    }

    #[test]
    fn every_designer_palette_entry_is_titled_with_the_schema_prefix() {
        let titles = [
            dbflux_i18n::t!("palette.command.schema_toggle_edit.name"),
            dbflux_i18n::t!("palette.command.schema_add_table.name"),
            dbflux_i18n::t!("palette.command.schema_add_column.name"),
            dbflux_i18n::t!("palette.command.schema_foreign_key.name"),
            dbflux_i18n::t!("palette.command.schema_rename_table.name"),
            dbflux_i18n::t!("palette.command.schema_review_changes.name"),
            dbflux_i18n::t!("palette.command.schema_discard_changes.name"),
            dbflux_i18n::t!("palette.command.schema_design.name"),
            dbflux_i18n::t!("palette.command.schema_find_table.name"),
            dbflux_i18n::t!("palette.command.schema_apply_changes.name"),
        ];
        for title in titles {
            assert!(
                title.starts_with("Schema: "),
                "typing Schema in the palette must find {title:?}"
            );
        }
    }
}
