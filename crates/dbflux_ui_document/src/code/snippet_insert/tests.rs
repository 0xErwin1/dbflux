//! The Insert snippet picker as the code editor opens it: what it lists from
//! the manager's cache, and how a cache that is not there yet behaves.

use crate::code::CodeDocument;
use crate::keyboard_test_support::init_keyboard_runtime;
use dbflux_app::keymap::Command;
use dbflux_core::QueryLanguage;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::{AppStateEntity, AppStateGlobal};
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
use gpui_component::Root;
use std::cell::RefCell;
use std::rc::Rc;

struct Fixture<'a> {
    document: Entity<CodeDocument>,
    app_state: Entity<AppStateEntity>,
    window: &'a mut VisualTestContext,
}

fn open(cx: &mut TestAppContext, warm: bool) -> Fixture<'_> {
    init_keyboard_runtime(cx);

    let app_state = cx.update(|cx| {
        cx.new(|_| {
            let storage = StorageRuntime::in_memory().expect("isolated storage runtime");
            AppStateEntity::new_with_storage_runtime(storage).expect("test storage setup")
        })
    });
    cx.update(|cx| {
        cx.set_global(AppStateGlobal {
            entity: app_state.clone(),
        })
    });

    let slot: Rc<RefCell<Option<Entity<CodeDocument>>>> = Rc::default();
    let writer = slot.clone();
    let state = app_state.clone();
    let (_, window) = cx.add_window_view(|window, cx| {
        let document = cx
            .new(|cx| CodeDocument::new_with_language(state, None, QueryLanguage::Sql, window, cx));
        writer.replace(Some(document.clone()));
        Root::new(document, window, cx)
    });
    let document = slot.borrow().clone().expect("document");
    if warm {
        let state = app_state.clone();
        window.update(|_, cx| {
            dbflux_ui_base::snippets::warm(&state, cx, |error, _| {
                panic!("the snippet cache did not warm: {error}")
            })
        });
        window.run_until_parked();
    }

    Fixture {
        document,
        app_state,
        window,
    }
}

impl Fixture<'_> {
    fn open_picker(&mut self) {
        let document = self.document.clone();
        self.window.update(|window, cx| {
            document.update(cx, |document, cx| {
                assert!(document.open_snippet_picker(window, cx));
            })
        });
    }

    fn close_picker(&mut self) {
        let document = self.document.clone();
        self.window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.dispatch_to_snippet_picker(Command::Cancel, window, cx);
            })
        });
        self.window.run_until_parked();
    }

    /// Presses Enter in the picker: it inserts the first snippet it lists, or
    /// nothing when it lists none.
    fn choose(&mut self) -> String {
        let document = self.document.clone();
        self.window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.dispatch_to_snippet_picker(Command::Execute, window, cx);
            })
        });
        self.window.run_until_parked();

        self.window.update(|_, cx| {
            document
                .read(cx)
                .editor
                .input_state
                .read(cx)
                .value()
                .to_string()
        })
    }

    fn picker_is_open(&mut self) -> bool {
        let document = self.document.clone();
        self.window
            .update(|_, cx| document.read(cx).snippet_picker.is_some())
    }

    fn picker_state(&mut self) -> (String, Vec<String>) {
        let document = self.document.clone();
        self.window.update(|_, cx| {
            let open = document.read(cx).snippet_picker.as_ref().expect("open");
            let picker = open.picker.read(cx);

            (picker.query().to_string(), picker.listed_prefixes())
        })
    }

    fn highlighted(&mut self) -> Option<String> {
        let document = self.document.clone();
        self.window
            .update(|_, cx| document.read(cx).snippet_picker_highlighted_name(cx))
    }

    fn sql_snippet_count(&mut self) -> usize {
        self.app_state.read_with(self.window, |state, _| {
            state.snippets.snippets_for_language("sql").len()
        })
    }

    fn set_table(&mut self, statement: &str) {
        self.app_state.update(self.window, |state, _| {
            dbflux_storage::test_support::execute_batch(state.storage_runtime(), statement)
                .expect("alter the table");
        });
    }
}

#[gpui::test]
fn the_picker_lists_the_cached_snippets_of_the_editors_language(cx: &mut TestAppContext) {
    let mut editor = open(cx, true);

    editor.open_picker();
    editor.window.run_until_parked();
    assert!(editor.picker_is_open());

    let inserted = editor.choose();
    assert!(
        inserted.starts_with("SELECT COUNT"),
        "the first built-in by prefix (cnt) is chosen: {inserted:?}"
    );
}

#[gpui::test]
fn a_picker_opened_on_a_cold_cache_lists_nothing_then_fills_in_keeping_the_query(
    cx: &mut TestAppContext,
) {
    let mut editor = open(cx, false);

    editor.open_picker();
    editor.window.run_until_parked();
    assert!(editor.picker_is_open(), "the picker opens, empty");
    editor.window.simulate_input("cnt");
    assert_eq!(editor.picker_state(), ("cnt".to_string(), vec![]));

    let state = editor.app_state.clone();
    editor.window.update(|_, cx| {
        dbflux_ui_base::snippets::warm(&state, cx, |error, _| {
            panic!("the snippet cache did not warm: {error}")
        })
    });
    editor.window.run_until_parked();

    let (query, listed) = editor.picker_state();
    assert_eq!(query, "cnt", "what the user typed is kept");
    assert_eq!(
        listed.first().map(String::as_str),
        Some("cnt"),
        "the list is filled with the language's snippets and the query applied: {listed:?}"
    );
    assert!(
        listed.len() < editor.sql_snippet_count(),
        "the query still filters the new list"
    );
    assert!(editor.choose().starts_with("SELECT COUNT"));
}

#[gpui::test]
fn an_open_picker_lists_what_was_read_again_and_keeps_its_highlight(cx: &mut TestAppContext) {
    let mut editor = open(cx, true);
    editor.open_picker();
    editor.window.run_until_parked();
    let document = editor.document.clone();
    editor.window.update(|window, cx| {
        document.update(cx, |document, cx| {
            document.dispatch_to_snippet_picker(Command::SelectNext, window, cx);
        })
    });
    let highlighted = editor.highlighted();

    let state = editor.app_state.clone();
    let repo = editor.window.update(|_, cx| state.read(cx).snippets.repo());
    repo.insert(&dbflux_storage::SnippetDraft {
        name: "Added elsewhere".to_string(),
        prefix: "aaa".to_string(),
        language: "sql".to_string(),
        body: "SELECT 1".to_string(),
    })
    .expect("insert");
    editor
        .window
        .update(|_, cx| dbflux_ui_base::snippets::reload(&state, cx, |error, _| panic!("{error}")));
    editor.window.run_until_parked();

    let (_, listed) = editor.picker_state();
    assert_eq!(
        listed.first().map(String::as_str),
        Some("aaa"),
        "{listed:?}"
    );
    assert_eq!(editor.highlighted(), highlighted);
}

#[gpui::test]
fn a_failed_load_is_reported_once_per_failed_retry(cx: &mut TestAppContext) {
    let mut editor = open(cx, false);
    editor.set_table("ALTER TABLE snp_snippets RENAME TO snp_snippets_gone");
    let state = editor.app_state.clone();
    editor
        .window
        .update(|_, cx| dbflux_ui_base::snippets::warm(&state, cx, |_, _| {}));
    editor.window.run_until_parked();
    let errors = |editor: &mut Fixture<'_>| {
        editor
            .app_state
            .read_with(editor.window, |state, _| state.unread_error_count)
    };
    assert_eq!(errors(&mut editor), 0, "the startup hook only logs");

    editor.open_picker();
    assert_eq!(errors(&mut editor), 0, "the failure arrives asynchronously");
    editor.window.run_until_parked();
    assert_eq!(errors(&mut editor), 1, "the failed retry is reported");

    editor.close_picker();
    editor.open_picker();
    editor.window.run_until_parked();
    assert_eq!(errors(&mut editor), 2, "each failed attempt is reported");

    editor.set_table("ALTER TABLE snp_snippets_gone RENAME TO snp_snippets");
    editor.close_picker();
    editor.open_picker();
    editor.window.run_until_parked();
    assert_eq!(errors(&mut editor), 2, "a successful retry reports nothing");
}

/// The document hosts the history panel, so it is what carries the reload
/// event to it.
#[gpui::test]
fn reading_the_saved_queries_again_reaches_the_history_panel(cx: &mut TestAppContext) {
    let editor = open(cx, false);
    let state = editor.app_state.clone();
    let panel = editor
        .window
        .update(|_, cx| editor.document.read(cx).history.history_panel.clone());
    let query = dbflux_core::SavedQuery::new("mine".to_string(), "SELECT 1".to_string(), None);
    let id = query.id.to_string();
    editor.window.update(|window, cx| {
        state.update(cx, |state, _| state.add_saved_query(query).expect("save"));
        panel.update(cx, |panel, cx| {
            panel.open_saved_tab(window, cx);
            panel.start_rename_selected(window, cx);
            assert!(panel.is_input_mode());
        });
    });

    editor.window.update(|_, cx| {
        let storage = state.read(cx).storage_runtime();
        storage
            .saved_queries()
            .delete(&id)
            .expect("delete elsewhere");
        dbflux_ui_base::saved_items::reload_saved_sql_queries(&state, cx, |error, _| {
            panic!("{error}")
        });
    });
    editor.window.run_until_parked();

    assert!(!editor.window.update(|_, cx| panel.read(cx).is_input_mode()));
}
