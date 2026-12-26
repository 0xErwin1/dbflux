//! Real keys on the history panel as the code document hosts it, with the
//! app keymap, so a key that reaches the panel by two paths shows up.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use crate::code::CodeDocument;
use crate::history_panel::HistoryPanel;
use crate::keyboard_test_support::{host_document_with_side_panels, init_keyboard_runtime};
use dbflux_core::{HistoryEntry, QueryLanguage, SavedQuery};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use gpui::{AppContext as _, Entity, IntoElement as _, TestAppContext, VisualTestContext, Window};
use std::time::Duration;

const EDITOR_TEXT: &str = "SELECT 'typed in the editor'";
const OLD_USE: &str = "2001-01-01 00:00:00";

struct Fixture<'a> {
    window: &'a mut VisualTestContext,
    document: Entity<CodeDocument>,
    panel: Entity<HistoryPanel>,
    app_state: Entity<AppStateEntity>,
    toasts: Entity<ToastHost>,
    saved_id: String,
}

/// A code document with text in its editor, one recent query and one saved
/// query, "users".
fn open(cx: &mut TestAppContext) -> Fixture<'_> {
    init_keyboard_runtime(cx);

    let query = SavedQuery::new("users".to_string(), "SELECT 'saved'".to_string(), None);
    let saved_id = query.id.to_string();
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            let storage = StorageRuntime::in_memory().expect("isolated storage runtime");
            let mut state =
                AppStateEntity::new_with_storage_runtime(storage).expect("test storage setup");
            state.add_saved_query(query).expect("save");
            state.add_history_entry(HistoryEntry::new(
                "SELECT 'recent'".to_string(),
                None,
                None,
                Duration::from_millis(1),
                None,
            ));
            test_support::execute_batch(
                state.storage_runtime(),
                &format!("UPDATE st_saved_queries SET last_used_at = '{OLD_USE}'"),
            )
            .expect("age the query");
            state
        })
    });

    let state = app_state.clone();
    let (host, window) = host_document_with_side_panels(
        cx,
        move |window, cx| {
            cx.new(|cx| {
                CodeDocument::new_with_language(state, None, QueryLanguage::Sql, window, cx)
            })
        },
        CodeDocument::active_context,
        CodeDocument::dispatch_command,
        Some(|document: &mut CodeDocument, _: &mut Window, cx| {
            document
                .side_panels(cx)
                .into_iter()
                .map(|panel| panel.content.into_any_element())
                .collect()
        }),
    );

    let document = window.update(|_, cx| host.read(cx).document.clone());
    let panel = window.update(|_, cx| document.read(cx).history.history_panel.clone());
    let toasts = window.update(|_, cx| cx.global::<ToastGlobal>().host.clone());
    window.update(|window, cx| {
        window.activate_window();
        document.update(cx, |document, cx| {
            let editor = document.editor.input_state.clone();
            editor.update(cx, |editor, cx| editor.set_value(EDITOR_TEXT, window, cx));
        });
    });

    Fixture {
        window,
        document,
        panel,
        app_state,
        toasts,
        saved_id,
    }
}

impl Fixture<'_> {
    fn settle(&mut self) {
        self.window.run_until_parked();
        self.window.update(|window, _| window.refresh());
        self.window.run_until_parked();
    }

    fn keys(&mut self, keystrokes: &str) {
        for keystroke in keystrokes.split(' ') {
            self.window.simulate_keystrokes(keystroke);
            self.settle();
        }
    }

    fn open_saved(&mut self) {
        let panel = self.panel.clone();
        self.window.update(|window, cx| {
            panel.update(cx, |panel, cx| panel.open_saved_tab(window, cx));
        });
        self.settle();
    }

    fn open_save_form(&mut self, name: &str) {
        let panel = self.panel.clone();
        self.window.update(|window, cx| {
            panel.update(cx, |panel, cx| panel.open(window, cx));
        });
        self.settle();
        self.keys(if cfg!(target_os = "macos") {
            "cmd-s"
        } else {
            "ctrl-s"
        });
        self.window.simulate_input(name);
        self.settle();
    }

    fn open_rename(&mut self, name: &str) {
        self.open_saved();
        self.keys("ctrl-r");
        self.keys(if cfg!(target_os = "macos") {
            "cmd-a"
        } else {
            "ctrl-a"
        });
        self.window.simulate_input(name);
        self.settle();
    }

    fn panel_state(&mut self) -> (bool, Option<String>) {
        let panel = self.panel.clone();
        self.window.update(|_, cx| {
            let panel = panel.read(cx);
            (panel.is_visible(), panel.save_form_name(cx))
        })
    }

    fn is_typing(&mut self) -> bool {
        let panel = self.panel.clone();
        self.window.update(|_, cx| panel.read(cx).is_input_mode())
    }

    fn refuse(&mut self, operation: &str) {
        self.app_state.update(self.window, |state, _| {
            test_support::execute_batch(
                state.storage_runtime(),
                &format!(
                    "CREATE TRIGGER refuse BEFORE {operation} ON st_saved_queries
                     BEGIN SELECT RAISE(ABORT, 'refused'); END"
                ),
            )
            .expect("trigger");
        });
    }

    /// The names of the stored queries, sorted.
    fn stored(&mut self) -> Vec<String> {
        self.app_state.read_with(self.window, |state, _| {
            let rows = state.storage_runtime().saved_queries().all().expect("rows");
            let mut names: Vec<_> = rows.into_iter().map(|row| row.name).collect();
            names.sort();
            names
        })
    }

    fn last_used(&mut self) -> String {
        self.app_state.read_with(self.window, |state, _| {
            let repo = state.storage_runtime().saved_queries();
            repo.get(&self.saved_id)
                .expect("get")
                .expect("row")
                .last_used_at
        })
    }

    fn editor_text(&mut self) -> String {
        let document = self.document.clone();
        self.window.update(|_, cx| {
            let editor = &document.read(cx).editor.input_state;
            editor.read(cx).value().to_string()
        })
    }

    fn messages(&mut self) -> (usize, Option<String>) {
        let toasts = self.toasts.clone();
        self.window.update(|_, cx| {
            let toasts = toasts.read(cx);
            (toasts.toast_count(), toasts.last_toast_title())
        })
    }
}

#[gpui::test]
fn one_enter_in_the_save_form_is_one_refused_write_and_one_message(cx: &mut TestAppContext) {
    let mut fixture = open(cx);
    fixture.open_save_form("mine");
    fixture.refuse("INSERT");

    fixture.keys("enter");

    assert_eq!(
        fixture.messages(),
        (1, Some("Could not save the query".to_string()))
    );
    assert_eq!(fixture.stored(), ["users"]);
    assert_eq!(fixture.editor_text(), EDITOR_TEXT);
    assert_eq!(fixture.panel_state(), (true, Some("mine".to_string())));
}

#[gpui::test]
fn one_enter_in_the_save_form_saves_once(cx: &mut TestAppContext) {
    let mut fixture = open(cx);
    fixture.open_save_form("mine");

    fixture.keys("enter");

    assert_eq!(fixture.stored(), ["mine", "users"]);
    assert_eq!(fixture.messages(), (1, Some("Saved query".to_string())));
    assert_eq!(fixture.editor_text(), EDITOR_TEXT);
}

#[gpui::test]
fn enter_in_the_rename_input_renames_and_loads_nothing(cx: &mut TestAppContext) {
    let mut fixture = open(cx);
    fixture.open_rename("renamed");

    fixture.keys("enter");

    assert_eq!(fixture.stored(), ["renamed"]);
    assert_eq!(fixture.messages(), (0, None));
    assert_eq!(fixture.editor_text(), EDITOR_TEXT);
    assert_eq!(fixture.last_used(), OLD_USE);
}

#[gpui::test]
fn a_refused_rename_by_enter_is_told_once_and_loads_nothing(cx: &mut TestAppContext) {
    let mut fixture = open(cx);
    fixture.open_rename("renamed");
    fixture.refuse("UPDATE OF name");

    fixture.keys("enter");

    assert_eq!(
        fixture.messages(),
        (1, Some("Could not rename the query".to_string()))
    );
    assert_eq!(fixture.stored(), ["users"]);
    assert_eq!(fixture.editor_text(), EDITOR_TEXT);
    assert_eq!(fixture.last_used(), OLD_USE);
}

#[gpui::test]
fn enter_on_an_emptied_name_leaves_the_rename_and_keeps_the_keyboard(cx: &mut TestAppContext) {
    let mut fixture = open(cx);
    fixture.open_rename("x");
    fixture.keys("backspace enter");

    assert_eq!(fixture.stored(), ["users"]);
    assert_eq!(fixture.editor_text(), EDITOR_TEXT);
    let panel = fixture.panel.clone();
    let (renaming, keyboard) = fixture.window.update(|_, cx| {
        let panel = panel.read(cx);
        (panel.is_input_mode(), panel.owns_keyboard())
    });
    assert!(!renaming && keyboard);

    fixture.keys("enter");
    assert_eq!(fixture.editor_text(), "SELECT 'saved'");
}

#[gpui::test]
fn enter_in_the_list_loads_the_query(cx: &mut TestAppContext) {
    let mut fixture = open(cx);
    fixture.open_saved();

    fixture.keys("enter");

    assert_eq!(fixture.editor_text(), "SELECT 'saved'");
    assert_ne!(fixture.last_used(), OLD_USE);
    assert_eq!(fixture.messages(), (0, None));
}

#[gpui::test]
fn enter_in_the_search_input_loads_the_highlighted_query(cx: &mut TestAppContext) {
    let mut fixture = open(cx);
    fixture.open_saved();
    fixture.keys("/");
    fixture.window.simulate_input("use");
    fixture.settle();

    fixture.keys("enter");

    assert_eq!(fixture.editor_text(), "SELECT 'saved'");
}

/// An open rename box owns Enter only while the keyboard is in it.
#[gpui::test]
fn enter_in_the_search_input_loads_while_a_rename_is_open(cx: &mut TestAppContext) {
    let mut fixture = open(cx);
    fixture.open_rename("renamed");
    let panel = fixture.panel.clone();
    fixture.window.update(|window, cx| {
        panel.update(cx, |panel, cx| panel.focus_search(window, cx));
    });
    fixture.settle();

    fixture.keys("enter");

    assert_eq!(fixture.editor_text(), "SELECT 'saved'");
    assert_eq!(fixture.stored(), ["users"]);
    assert!(fixture.is_typing(), "the rename is still open");
}

#[gpui::test]
fn shift_enter_submits_the_save_and_the_rename_once(cx: &mut TestAppContext) {
    let mut fixture = open(cx);
    fixture.open_rename("renamed");
    fixture.keys("shift-enter");
    assert_eq!(fixture.stored(), ["renamed"]);
    assert!(!fixture.is_typing());

    fixture.open_save_form("mine");
    fixture.keys("shift-enter");
    let mut stored = fixture.stored();
    stored.sort();
    assert_eq!(stored, ["mine", "renamed"]);
}

#[gpui::test]
fn escape_in_the_save_form_returns_to_the_list_without_writing(cx: &mut TestAppContext) {
    let mut fixture = open(cx);
    fixture.open_save_form("mine");

    fixture.keys("escape");

    assert_eq!(fixture.panel_state(), (true, None));
    assert_eq!(fixture.stored(), ["users"]);
    assert_eq!(fixture.messages(), (0, None));
}

#[gpui::test]
fn escape_in_the_rename_and_search_inputs_closes_without_writing(cx: &mut TestAppContext) {
    let mut fixture = open(cx);

    fixture.open_rename("renamed");
    fixture.keys("escape");
    assert!(!fixture.panel_state().0);

    fixture.open_saved();
    fixture.keys("/ escape");
    assert!(!fixture.panel_state().0);

    assert_eq!(fixture.stored(), ["users"]);
    assert_eq!(fixture.editor_text(), EDITOR_TEXT);
}
