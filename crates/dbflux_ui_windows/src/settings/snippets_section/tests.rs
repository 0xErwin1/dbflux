// Explicit imports: a parent glob would make `#[test]` resolve to
// `gpui::test`, whose expansion recurses without bound.
use super::SettingsSection as _;
use super::actions::{read_only_notice, upsert_record};
use super::{PendingSnippetAction, SnippetFormField, SnippetsSection};
use dbflux_core::observability::EventSeverity;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::{GateReason, GateState, SnippetRecord, SyncCollection};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use dbflux_ui_base::user_error::ErrorKind;
use gpui::{
    AppContext as _, Entity, ParentElement as _, TestAppContext, VisualTestContext, Window,
};
use std::cell::RefCell;
use std::rc::Rc;

struct Harness {
    app_state: Entity<AppStateEntity>,
    section: Entity<SnippetsSection>,
    host: Entity<ToastHost>,
}

struct SectionView {
    section: Option<Entity<SnippetsSection>>,
}

impl gpui::Render for SectionView {
    fn render(
        &mut self,
        _window: &mut Window,
        cx: &mut gpui::Context<Self>,
    ) -> impl gpui::IntoElement {
        // The footer buttons, which the settings window draws.
        let footer = self.section.clone().map(|section| {
            section.update(cx, |section, cx| {
                gpui::div()
                    .children(section.render_footer_leading_buttons(cx))
                    .children(section.render_footer_buttons(cx))
            })
        });

        // Above the section, which takes the whole height.
        gpui::div().children(footer).children(self.section.clone())
    }
}

fn open(cx: &mut TestAppContext) -> (Harness, &mut VisualTestContext) {
    let app_state = new_app_state(cx);

    build_over(cx, app_state)
}

fn new_app_state(cx: &mut TestAppContext) -> Entity<AppStateEntity> {
    cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    })
}

fn install_globals(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
) -> Entity<ToastHost> {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host: host.clone() });
        cx.set_global(dbflux_ui_base::AppStateGlobal {
            entity: app_state.clone(),
        });
        host
    })
}

/// The section as the settings window builds it, inside the window's first
/// view. `add_window_view` runs the executor before it returns, so the cache
/// the section asked for has landed by the time the test sees it.
fn build_over(
    cx: &mut TestAppContext,
    app_state: Entity<AppStateEntity>,
) -> (Harness, &mut VisualTestContext) {
    let host = install_globals(cx, &app_state);

    let slot = Rc::new(RefCell::new(None));
    let app_for_view = app_state.clone();
    let slot_for_view = slot.clone();
    let (_view, window) = cx.add_window_view(move |window, cx| {
        let section = cx.new(|cx| SnippetsSection::new(app_for_view.clone(), window, cx));
        slot_for_view.borrow_mut().replace(section.clone());
        SectionView {
            section: Some(section),
        }
    });

    let section = slot.borrow().clone().expect("section built");
    (
        Harness {
            app_state,
            section,
            host,
        },
        window,
    )
}

/// The section built after the window exists, with the executor left alone,
/// so the cache it asked for has not landed yet.
fn build_cold(cx: &mut TestAppContext) -> (Harness, &mut VisualTestContext) {
    let app_state = new_app_state(cx);
    let host = install_globals(cx, &app_state);

    let (view, window) = cx.add_window_view(|_, _| SectionView { section: None });
    let app_for_section = app_state.clone();
    let section = window.update(|window, cx| {
        let section = cx.new(|cx| SnippetsSection::new(app_for_section, window, cx));
        view.update(cx, |view, cx| {
            view.section = Some(section.clone());
            cx.notify();
        });
        section
    });

    (
        Harness {
            app_state,
            section,
            host,
        },
        window,
    )
}

fn stored(harness: &Harness, window: &mut VisualTestContext) -> Vec<SnippetRecord> {
    window.update(|_, cx| {
        harness
            .app_state
            .update(cx, |state, _| state.snippets.all())
    })
}

/// Types a new snippet into the form, as the user would, and presses Save.
fn save_new(
    harness: &Harness,
    window: &mut VisualTestContext,
    name: &str,
    prefix: &str,
    body: &str,
) {
    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section.begin_new_snippet(window, cx);
            section
                .input_name
                .update(cx, |input, cx| input.set_value(name, window, cx));
            section
                .input_prefix
                .update(cx, |input, cx| input.set_value(prefix, window, cx));
            section
                .input_body
                .update(cx, |input, cx| input.set_value(body, window, cx));
            section.save_snippet(window, cx);
        });
    });
    window.run_until_parked();
}

#[gpui::test]
fn the_list_shows_the_seeded_built_in_snippets(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        let mut prefixes: Vec<&str> = section
            .snippets
            .iter()
            .map(|snippet| snippet.prefix.as_str())
            .collect();
        prefixes.sort_unstable();

        assert_eq!(prefixes, ["cnt", "cte", "del", "ins", "sel", "upd"]);
        assert!(
            section
                .snippets
                .iter()
                .all(|snippet| snippet.builtin_key.is_some() && snippet.language == "sql")
        );
        assert!(
            section.editing_id.is_some(),
            "the first snippet opens in the form"
        );
    });
}

#[gpui::test]
fn saving_a_new_valid_snippet_creates_it(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    save_new(
        &harness,
        window,
        "Slow queries",
        "slow",
        "SELECT * FROM ${1:table};$0",
    );

    let snippets = stored(&harness, window);
    let created = snippets
        .iter()
        .find(|snippet| snippet.prefix == "slow")
        .expect("the new snippet is stored");
    assert_eq!(created.name, "Slow queries");
    assert_eq!(created.language, "sql");
    assert_eq!(created.body, "SELECT * FROM ${1:table};$0");
    assert_eq!(created.builtin_key, None);
    assert_eq!(snippets.len(), 7);

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.editing_id.as_deref(), Some(created.id.as_str()));
        assert!(
            section
                .snippets
                .iter()
                .any(|snippet| snippet.prefix == "slow"),
            "the list shows the new snippet"
        );
        assert!(section.errors.is_empty());
    });
}

#[gpui::test]
fn each_validation_error_is_shown_inline_and_stores_nothing(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = stored(&harness, window);

    let cases: [(&str, &str, &str, &str); 5] = [
        ("", "x1", "SELECT 1", "name"),
        ("Name", "", "SELECT 1", "prefix"),
        ("Name", "x1", "", "body"),
        ("Name", "sel", "SELECT 1", "prefix"),
        ("Name", "x1", "SELECT *\nFROM ${1:table", "body"),
    ];
    let expected = [
        "Name is required",
        "Prefix is required",
        "Body is required",
        "Another SQL snippet already uses the prefix sel",
        "Unclosed placeholder at line 2, column 6: ${1:table",
    ];

    for ((name, prefix, body, field), message) in cases.into_iter().zip(expected) {
        save_new(&harness, window, name, prefix, body);

        window.update(|_, cx| {
            let errors = &harness.section.read(cx).errors;
            let shown = [
                ("name", errors.name.as_deref()),
                ("prefix", errors.prefix.as_deref()),
                ("body", errors.body.as_deref()),
            ];

            for (shown_field, text) in shown {
                if shown_field == field {
                    assert_eq!(text, Some(message), "{field} error for {name:?}/{prefix:?}");
                } else {
                    assert_eq!(text, None, "{shown_field} stays clean for {field} error");
                }
            }
        });
        assert_eq!(
            stored(&harness, window),
            before,
            "{message}: nothing stored"
        );
    }
}

#[gpui::test]
fn saving_an_existing_snippet_updates_it(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = stored(&harness, window);
    let select = before
        .iter()
        .find(|snippet| snippet.prefix == "sel")
        .expect("seeded sel")
        .clone();

    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section.select_snippet(&select.id, window, cx);
            section
                .input_name
                .update(cx, |input, cx| input.set_value("Pick rows", window, cx));
            section.save_snippet(window, cx);
        });
    });
    window.run_until_parked();

    let after = stored(&harness, window);
    assert_eq!(after.len(), before.len(), "an update adds no row");
    let updated = after
        .iter()
        .find(|snippet| snippet.id == select.id)
        .expect("same row");
    assert_eq!(updated.name, "Pick rows");
    assert_eq!(updated.prefix, "sel");
    assert_eq!(updated.body, select.body);
    assert_eq!(updated.builtin_key, select.builtin_key);
}

#[gpui::test]
fn deleting_a_snippet_removes_it_only_after_the_confirmation(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = stored(&harness, window);
    let target = before.first().expect("a seeded snippet").clone();

    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section.request_delete_snippet(target.id.clone(), cx)
        });
    });
    window.run_until_parked();
    assert_eq!(stored(&harness, window), before, "asking does not delete");

    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section
                .delete_confirm
                .update(cx, |modal, cx| modal.cancel(cx));
        });
    });
    window.run_until_parked();
    assert_eq!(stored(&harness, window), before, "cancelling keeps it");

    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section.request_delete_snippet(target.id.clone(), cx)
        });
    });
    window.run_until_parked();
    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section
                .delete_confirm
                .update(cx, |modal, cx| modal.confirm(cx));
        });
    });
    window.run_until_parked();

    let after = stored(&harness, window);
    assert_eq!(after.len(), before.len() - 1);
    assert!(after.iter().all(|snippet| snippet.id != target.id));
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert!(
            section
                .snippets
                .iter()
                .all(|snippet| snippet.id != target.id)
        );
        assert_eq!(section.pending_delete_id, None);
    });
}

#[gpui::test]
fn cancelling_a_new_snippet_returns_to_the_one_that_was_open(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = stored(&harness, window);
    let open_id = window.update(|_, cx| harness.section.read(cx).editing_id.clone());

    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section.begin_new_snippet(window, cx);
            assert_eq!(section.editing_id, None, "the form is blank");
            section
                .input_name
                .update(cx, |input, cx| input.set_value("Draft", window, cx));
            section.cancel_new_snippet(window, cx);
        });
    });
    window.run_until_parked();

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.editing_id, open_id);
        assert!(!section.new_form_open);
        assert!(!section.has_unsaved_changes(cx));
    });
    assert_eq!(
        stored(&harness, window),
        before,
        "cancelling stores nothing"
    );
}

#[gpui::test]
fn the_confirmation_names_the_snippet(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let target = stored(&harness, window)
        .into_iter()
        .find(|snippet| snippet.prefix == "cnt")
        .expect("seeded cnt");

    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section.request_delete_snippet(target.id.clone(), cx)
        });
    });
    window.run_until_parked();

    window.update(|_, cx| {
        let confirm = harness.section.read(cx).delete_confirm.read(cx);
        assert!(confirm.is_visible());
        assert_eq!(
            confirm.current_body(),
            Some("Are you sure you want to delete snippet \"Count rows\"?")
        );
    });
}

fn type_name(harness: &Harness, window: &mut VisualTestContext, name: &str) {
    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section
                .input_name
                .update(cx, |input, cx| input.set_value(name, window, cx));
        });
    });
    window.run_until_parked();
}

fn form_name(harness: &Harness, window: &mut VisualTestContext) -> String {
    window.update(|_, cx| harness.section.read(cx).form_values(cx).name)
}

fn request(harness: &Harness, window: &mut VisualTestContext, action: PendingSnippetAction) {
    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section.request_form_action(action, window, cx)
        });
    });
    window.run_until_parked();
}

#[gpui::test]
fn picking_another_snippet_with_unsaved_edits_asks_before_discarding(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let all = stored(&harness, window);
    let open_id = window
        .update(|_, cx| harness.section.read(cx).editing_id.clone())
        .expect("a snippet is open");
    let other = all
        .iter()
        .find(|snippet| snippet.id != open_id)
        .expect("another snippet")
        .clone();
    type_name(&harness, window, "My draft");

    request(
        &harness,
        window,
        PendingSnippetAction::Select(other.id.clone()),
    );

    assert_eq!(form_name(&harness, window), "My draft", "the draft stays");
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.editing_id.as_deref(), Some(open_id.as_str()));
        assert_eq!(
            section.pending_discard_action,
            Some(PendingSnippetAction::Select(other.id.clone()))
        );
        assert!(section.discard_confirm.read(cx).is_visible());
    });

    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section
                .discard_confirm
                .update(cx, |modal, cx| modal.cancel(cx));
        });
    });
    window.run_until_parked();
    assert_eq!(form_name(&harness, window), "My draft", "Cancel keeps it");
    window.update(|_, cx| assert_eq!(harness.section.read(cx).pending_discard_action, None));

    request(
        &harness,
        window,
        PendingSnippetAction::Select(other.id.clone()),
    );
    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section
                .discard_confirm
                .update(cx, |modal, cx| modal.confirm(cx));
        });
    });
    window.run_until_parked();

    assert_eq!(form_name(&harness, window), other.name);
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.editing_id.as_deref(), Some(other.id.as_str()));
        assert_eq!(section.pending_discard_action, None);
    });
}

#[gpui::test]
fn a_new_snippet_with_unsaved_edits_asks_before_discarding(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    type_name(&harness, window, "My draft");

    request(&harness, window, PendingSnippetAction::New);

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert!(!section.new_form_open, "the form was not replaced");
        assert_eq!(
            section.pending_discard_action,
            Some(PendingSnippetAction::New)
        );
    });
    assert_eq!(form_name(&harness, window), "My draft");
}

#[gpui::test]
fn picking_a_snippet_without_unsaved_edits_opens_it_at_once(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let open_id = window
        .update(|_, cx| harness.section.read(cx).editing_id.clone())
        .expect("a snippet is open");
    let other = stored(&harness, window)
        .into_iter()
        .find(|snippet| snippet.id != open_id)
        .expect("another snippet");

    request(
        &harness,
        window,
        PendingSnippetAction::Select(other.id.clone()),
    );

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.editing_id.as_deref(), Some(other.id.as_str()));
        assert_eq!(section.pending_discard_action, None);
        assert!(!section.discard_confirm.read(cx).is_visible());
    });
}

#[test]
fn a_committed_record_replaces_its_entry_or_joins_the_list() {
    fn record(id: &str, name: &str) -> SnippetRecord {
        SnippetRecord {
            id: id.to_string(),
            name: name.to_string(),
            prefix: id.to_string(),
            language: "sql".to_string(),
            body: "x".to_string(),
            builtin_key: None,
            created_at: 0,
            updated_at: 0,
        }
    }

    let mut list = vec![record("a", "A"), record("b", "B")];

    upsert_record(&mut list, record("b", "B renamed"));
    assert_eq!(list.len(), 2);
    assert_eq!(list[1].name, "B renamed");

    upsert_record(&mut list, record("c", "C"));
    assert_eq!(
        list.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
}

#[gpui::test]
fn pressing_the_focused_input_does_not_arm_the_blur_guard(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section
                .input_body
                .update(cx, |state, cx| state.focus(window, cx));
        });
    });
    window.run_until_parked();

    window.update(|window, cx| {
        let section = harness.section.read(cx);
        assert!(
            !section.press_moves_input_focus(SnippetFormField::Body, window, cx),
            "focus stays where it is, so no Blur will clear the flag"
        );
        assert!(
            section.press_moves_input_focus(SnippetFormField::Name, window, cx),
            "another input takes focus, the old one blurs"
        );
    });
}

const SNIPPETS_CATALOG_KEYS: &[&str] = &[
    "settings.nav.snippets",
    "settings.snippets.header.title",
    "settings.snippets.header.subtitle",
    "settings.snippets.list.new",
    "settings.snippets.list.empty",
    "settings.snippets.list.builtin",
    "settings.snippets.empty.title",
    "settings.snippets.empty.hint",
    "settings.snippets.form.group.snippet",
    "settings.snippets.form.group.body",
    "settings.snippets.form.name",
    "settings.snippets.form.name_placeholder",
    "settings.snippets.form.prefix",
    "settings.snippets.form.prefix_placeholder",
    "settings.snippets.form.prefix_hint",
    "settings.snippets.form.language",
    "settings.snippets.form.language_hint",
    "settings.snippets.form.body",
    "settings.snippets.form.body_hint",
    "settings.snippets.language.sql",
    "settings.snippets.action.save",
    "settings.snippets.action.update",
    "settings.snippets.action.delete",
    "settings.snippets.action.cancel",
    "settings.snippets.delete.title",
    "settings.snippets.delete.message",
    "settings.snippets.validation.name_required",
    "settings.snippets.validation.prefix_required",
    "settings.snippets.validation.body_required",
    "settings.snippets.validation.duplicate_prefix",
    "settings.snippets.validation.parse.unclosed_placeholder",
    "settings.snippets.validation.parse.nested_placeholder",
    "settings.snippets.validation.parse.unsupported_choice",
    "settings.snippets.validation.parse.unsupported_variable",
    "settings.snippets.validation.parse.invalid_placeholder",
    "settings.snippets.toast.saved",
    "settings.snippets.toast.deleted",
    "settings.snippets.error.save",
    "settings.snippets.error.delete",
    "settings.snippets.error.load",
    "settings.snippets.read_only.offline_title",
    "settings.snippets.read_only.offline_body",
    "settings.snippets.read_only.account_title",
    "settings.snippets.read_only.account_body",
    "settings.snippets.read_only.stopped_title",
    "settings.snippets.read_only.stopped_body",
];

#[test]
fn snippets_keys_resolve_in_every_shipped_locale() {
    for locale in ["en", "es", "ko", "zh_Hans", "pt_BR"] {
        for key in SNIPPETS_CATALOG_KEYS {
            let value = dbflux_i18n::t!(key, locale = locale);

            assert!(!value.is_empty(), "{key} is empty for {locale}");
            assert_ne!(value, *key, "{key} did not resolve for {locale}");
            assert_ne!(
                value,
                format!("{locale}.{key}"),
                "{key} is missing from the {locale} catalog"
            );
        }
    }
}

#[test]
fn snippets_strings_are_translated_not_copied() {
    let english = dbflux_i18n::t!("settings.snippets.validation.name_required", locale = "en");

    assert_eq!(english, "Name is required");
    for locale in ["es", "ko", "zh_Hans", "pt_BR"] {
        assert_ne!(
            dbflux_i18n::t!(
                "settings.snippets.validation.name_required",
                locale = locale
            ),
            english,
            "{locale} must not reuse the English text"
        );
    }
}

mod placeholder_chips {
    use super::{open, save_new};
    use crate::settings::snippets_section::placeholders::{
        PlaceholderColors, placeholder_decorations,
    };
    use dbflux_core::snippet_placeholder_spans;
    use gpui::TestAppContext;
    use gpui_component::ActiveTheme as _;

    const SEL: &str = "SELECT ${2:*}\nFROM ${1:table}\nWHERE ${3:condition};$0";

    #[gpui::test]
    fn each_placeholder_gets_a_fill_a_frame_and_colored_text(cx: &mut TestAppContext) {
        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);

        cx.update(|cx| {
            let theme = gpui_component::Theme::global_mut(cx);
            let marker = theme.success;
            theme.primary = marker;
            theme.accent = marker;

            let colors = PlaceholderColors::from_theme(cx.theme());
            let decorations = placeholder_decorations(SEL, colors);

            let tokens: Vec<_> = snippet_placeholder_spans(SEL)
                .into_iter()
                .map(|span| span.range)
                .collect();
            let fills: Vec<_> = decorations
                .chips
                .iter()
                .filter(|chip| chip.style() == gpui_component::input::RangeDecorationStyle::Fill)
                .collect();
            let frames: Vec<_> = decorations
                .chips
                .iter()
                .filter(|chip| chip.style() == gpui_component::input::RangeDecorationStyle::Frame)
                .collect();
            assert_eq!(
                fills
                    .iter()
                    .map(|chip| chip.range().clone())
                    .collect::<Vec<_>>(),
                tokens
            );
            assert_eq!(
                frames
                    .iter()
                    .map(|chip| chip.range().clone())
                    .collect::<Vec<_>>(),
                tokens
            );
            assert!(
                fills
                    .iter()
                    .all(|chip| chip.color() == Some(colors.background))
            );
            assert!(
                frames
                    .iter()
                    .all(|chip| chip.color() == Some(colors.border))
            );

            let styled: Vec<(&str, gpui::Hsla)> = decorations
                .text
                .iter()
                .map(|text| (&SEL[text.range.clone()], text.style.color.expect("color")))
                .collect();
            assert_eq!(
                styled[..3],
                [
                    ("${2:", colors.delimiter),
                    ("*", colors.text),
                    ("}", colors.delimiter),
                ]
            );
            assert_eq!(styled.last(), Some(&("$0", colors.delimiter)));
            assert!(styled.iter().all(|(_, color)| *color != marker));
            assert!(
                decorations
                    .chips
                    .iter()
                    .all(|chip| chip.color() != Some(marker)),
                "no chip uses the primary or accent color"
            );
        });
    }

    #[gpui::test]
    fn loading_and_editing_the_body_updates_the_chips(cx: &mut TestAppContext) {
        let (harness, window) = open(cx);

        let chip_ranges = |window: &mut gpui::VisualTestContext| {
            window.update(|_, cx| {
                let section = harness.section.read(cx);
                let body = section.input_body.read(cx).value().to_string();
                let expected: Vec<_> = snippet_placeholder_spans(&body)
                    .into_iter()
                    .flat_map(|span| [span.range.clone(), span.range])
                    .collect();
                (section.placeholder_chips.get_ranges(cx), expected)
            })
        };

        let (shown, expected) = chip_ranges(window);
        assert!(!expected.is_empty(), "the first built-in has placeholders");
        assert_eq!(shown, expected, "the loaded body is decorated");

        window.update(|window, cx| {
            harness.section.update(cx, |section, cx| {
                section
                    .input_body
                    .update(cx, |input, cx| input.focus(window, cx));
            });
        });
        window.simulate_input("${9:x} ");
        window.run_until_parked();

        let (shown, expected) = chip_ranges(window);
        assert!(window.update(|_, cx| {
            harness
                .section
                .read(cx)
                .input_body
                .read(cx)
                .value()
                .contains("${9:x}")
        }));
        assert_eq!(shown, expected, "typing a placeholder decorates it");
    }

    #[gpui::test]
    fn a_body_being_typed_never_panics_and_keeps_the_complete_chips(cx: &mut TestAppContext) {
        let (harness, window) = open(cx);
        save_new(
            &harness,
            window,
            "Typing",
            "typ",
            "SELECT ${1:a} ${2:unclosed",
        );

        window.update(|_, cx| {
            let section = harness.section.read(cx);
            let body = section.input_body.read(cx).value().to_string();
            assert_eq!(snippet_placeholder_spans(&body).len(), 1);
        });
    }
}

// ---- background storage ------------------------------------------------------

fn repository_rows(harness: &Harness, window: &mut VisualTestContext) -> Vec<SnippetRecord> {
    window.update(|_, cx| {
        let repo = harness.app_state.read(cx).snippets.repo();

        repo.list_all().expect("repository list")
    })
}

fn toast_count(harness: &Harness, window: &mut VisualTestContext) -> usize {
    window.update(|_, cx| harness.host.read(cx).toast_count())
}

fn last_toast_title(harness: &Harness, window: &mut VisualTestContext) -> Option<String> {
    window.update(|_, cx| harness.host.read(cx).last_toast_title())
}

fn type_form(
    harness: &Harness,
    window: &mut VisualTestContext,
    name: &str,
    prefix: &str,
    body: &str,
) {
    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section
                .input_name
                .update(cx, |input, cx| input.set_value(name, window, cx));
            section
                .input_prefix
                .update(cx, |input, cx| input.set_value(prefix, window, cx));
            section
                .input_body
                .update(cx, |input, cx| input.set_value(body, window, cx));
        });
    });
}

fn press_save(harness: &Harness, window: &mut VisualTestContext) {
    window.update(|window, cx| {
        harness
            .section
            .update(cx, |section, cx| section.save_snippet(window, cx));
    });
}

/// Opens a blank form, types a snippet and presses Save, without letting the
/// executor run.
fn submit_new(
    harness: &Harness,
    window: &mut VisualTestContext,
    name: &str,
    prefix: &str,
    body: &str,
) {
    window.update(|window, cx| {
        harness
            .section
            .update(cx, |section, cx| section.begin_new_snippet(window, cx));
    });
    type_form(harness, window, name, prefix, body);
    press_save(harness, window);
}

fn select(harness: &Harness, window: &mut VisualTestContext, id: &str) {
    window.update(|window, cx| {
        harness
            .section
            .update(cx, |section, cx| section.select_snippet(id, window, cx));
    });
}

fn confirm_delete_of(harness: &Harness, window: &mut VisualTestContext, id: &str) {
    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section.request_delete_snippet(id.to_string(), cx);
            section.confirm_delete_snippet(window, cx);
        });
    });
}

fn snippet_with_prefix(rows: &[SnippetRecord], prefix: &str) -> SnippetRecord {
    rows.iter()
        .find(|snippet| snippet.prefix == prefix)
        .unwrap_or_else(|| panic!("no snippet with prefix {prefix}"))
        .clone()
}

#[gpui::test]
fn a_section_built_before_the_cache_lands_shows_no_snippets_then_lists_them(
    cx: &mut TestAppContext,
) {
    let (harness, window) = build_cold(cx);

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert!(section.snippets.is_empty(), "the zero-snippets state");
        assert_eq!(section.editing_id, None);
        assert_eq!(section.list_idx, None);
    });
    assert_eq!(toast_count(&harness, window), 0, "nothing is reported");

    window.run_until_parked();

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.snippets.len(), 6);
        assert_eq!(
            section.editing_id.as_deref(),
            section.snippets.first().map(|snippet| snippet.id.as_str()),
            "the first snippet opens in the form, as the synchronous constructor did"
        );
        assert_eq!(section.list_idx, Some(0));
    });
}

#[gpui::test]
fn a_section_built_over_a_warmed_cache_lists_at_once(cx: &mut TestAppContext) {
    let app_state = new_app_state(cx);
    cx.update(|cx| dbflux_ui_base::snippets::warm(&app_state, cx, |_, _| {}));
    cx.run_until_parked();

    let (harness, window) = build_over(cx, app_state);

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.snippets.len(), 6);
        assert!(section.editing_id.is_some());
    });
}

#[gpui::test]
fn a_cache_landing_late_keeps_a_form_the_user_already_started(cx: &mut TestAppContext) {
    let (harness, window) = build_cold(cx);
    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section.begin_new_snippet(window, cx);
            section
                .input_name
                .update(cx, |input, cx| input.set_value("Draft", window, cx));
        });
    });

    window.run_until_parked();

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.snippets.len(), 6, "the list fills in");
        assert_eq!(section.editing_id, None, "no snippet takes over the form");
        assert!(section.new_form_open);
        assert_eq!(section.form_values(cx).name, "Draft");
    });
}

#[gpui::test]
fn a_failed_load_is_reported_with_the_load_copy_and_retried_by_a_reload(cx: &mut TestAppContext) {
    let app_state = new_app_state(cx);
    app_state.read_with(cx, |state, _| {
        dbflux_storage::test_support::execute_batch(
            state.storage_runtime(),
            "ALTER TABLE snp_snippets RENAME TO snp_snippets_gone",
        )
        .expect("break the table");
    });
    let (harness, window) = build_over(cx, app_state.clone());
    window.run_until_parked();

    assert_eq!(toast_count(&harness, window), 1);
    assert_eq!(
        last_toast_title(&harness, window),
        Some(dbflux_i18n::t!("settings.snippets.error.load"))
    );
    window.update(|_, cx| assert!(harness.section.read(cx).snippets.is_empty()));

    app_state.read_with(window, |state, _| {
        dbflux_storage::test_support::execute_batch(
            state.storage_runtime(),
            "ALTER TABLE snp_snippets_gone RENAME TO snp_snippets",
        )
        .expect("repair the table");
    });
    window.update(|_, cx| {
        harness
            .section
            .update(cx, |section, cx| section.reload_snippets(cx));
    });
    window.run_until_parked();

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.snippets.len(), 6);
        assert!(section.editing_id.is_some());
    });
    assert_eq!(toast_count(&harness, window), 1, "the retry succeeded");
}

#[gpui::test]
fn a_new_snippet_is_stored_selected_and_announced_when_the_executor_runs(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = repository_rows(&harness, window);

    submit_new(&harness, window, "Slow queries", "slow", "SELECT $0");

    assert_eq!(
        repository_rows(&harness, window),
        before,
        "nothing stored yet"
    );
    assert_eq!(toast_count(&harness, window), 0);

    window.run_until_parked();

    let rows = repository_rows(&harness, window);
    let created = snippet_with_prefix(&rows, "slow");
    assert_eq!(rows.len(), before.len() + 1);
    assert_eq!(
        stored(&harness, window),
        rows,
        "the cache equals a fresh list"
    );
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.editing_id.as_deref(), Some(created.id.as_str()));
        assert_eq!(section.snippets, rows);
        assert_eq!(section.focus, super::SnippetFocus::Form);
    });
    assert_eq!(toast_count(&harness, window), 1);
    assert_eq!(
        last_toast_title(&harness, window),
        Some(dbflux_i18n::t!("settings.snippets.toast.saved"))
    );
}

#[gpui::test]
fn an_edited_snippet_is_stored_selected_and_announced_when_the_executor_runs(
    cx: &mut TestAppContext,
) {
    let (harness, window) = open(cx);
    let before = repository_rows(&harness, window);
    let target = snippet_with_prefix(&before, "sel");
    select(&harness, window, &target.id);
    type_form(&harness, window, "Pick rows", "sel", &target.body);
    press_save(&harness, window);

    assert_eq!(
        repository_rows(&harness, window),
        before,
        "nothing stored yet"
    );
    assert_eq!(toast_count(&harness, window), 0);

    window.run_until_parked();

    let rows = repository_rows(&harness, window);
    assert_eq!(rows.len(), before.len());
    assert_eq!(snippet_with_prefix(&rows, "sel").name, "Pick rows");
    assert_eq!(stored(&harness, window), rows);
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.editing_id.as_deref(), Some(target.id.as_str()));
        assert_eq!(section.form_values(cx).name, "Pick rows");
    });
    assert_eq!(toast_count(&harness, window), 1);
}

#[gpui::test]
fn a_duplicate_prefix_shows_inline_after_the_executor_runs_and_keeps_the_typed_values(
    cx: &mut TestAppContext,
) {
    let (harness, window) = open(cx);
    let before = repository_rows(&harness, window);

    submit_new(&harness, window, "Mine", "sel", "SELECT 1");

    window.update(|_, cx| {
        assert!(
            harness.section.read(cx).errors.is_empty(),
            "nothing shows before the executor runs"
        );
    });

    window.run_until_parked();

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(
            section.errors.prefix.as_deref(),
            Some("Another SQL snippet already uses the prefix sel")
        );
        assert_eq!(section.errors.name, None);
        assert_eq!(section.errors.body, None);
        let values = section.form_values(cx);
        assert_eq!(
            (
                values.name.as_str(),
                values.prefix.as_str(),
                values.body.as_str()
            ),
            ("Mine", "sel", "SELECT 1"),
            "what was typed stays"
        );
        assert!(section.new_form_open);
        assert_eq!(section.form_field, SnippetFormField::Prefix);
    });
    assert_eq!(repository_rows(&harness, window), before, "nothing stored");
    assert_eq!(
        toast_count(&harness, window),
        0,
        "an inline error, no toast"
    );
}

#[gpui::test]
fn a_second_save_while_one_is_being_stored_is_ignored(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = repository_rows(&harness, window);
    let target = snippet_with_prefix(&before, "sel");
    select(&harness, window, &target.id);
    type_form(&harness, window, "Pick rows", "sel", &target.body);

    // An update succeeds every time it is written, so a second write would
    // show as a second toast.
    press_save(&harness, window);
    press_save(&harness, window);
    window.update(|window, cx| {
        harness
            .section
            .update(cx, |section, cx| section.save_from_shortcut(window, cx));
    });
    window.run_until_parked();

    assert_eq!(toast_count(&harness, window), 1, "one write, one toast");
    assert_eq!(
        snippet_with_prefix(&repository_rows(&harness, window), "sel").name,
        "Pick rows"
    );
    window.update(|_, cx| assert!(harness.section.read(cx).errors.is_empty()));

    type_form(&harness, window, "Pick more rows", "sel", &target.body);
    press_save(&harness, window);
    window.run_until_parked();
    assert_eq!(
        toast_count(&harness, window),
        2,
        "the next save goes through once the first finished"
    );
}

#[gpui::test]
fn a_delete_confirmed_while_a_write_is_being_stored_is_ignored(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = repository_rows(&harness, window);
    let first = snippet_with_prefix(&before, "sel");
    let second = snippet_with_prefix(&before, "ins");

    confirm_delete_of(&harness, window, &first.id);
    confirm_delete_of(&harness, window, &second.id);
    submit_new(&harness, window, "Slow queries", "slow", "SELECT $0");
    window.run_until_parked();

    let rows = repository_rows(&harness, window);
    assert_eq!(rows.len(), before.len() - 1, "one delete, no save");
    assert!(rows.iter().all(|snippet| snippet.id != first.id));
    assert!(rows.iter().any(|snippet| snippet.id == second.id));
    assert_eq!(toast_count(&harness, window), 1);
    window.update(|_, cx| assert_eq!(harness.section.read(cx).pending_delete_id, None));
}

#[gpui::test]
fn typed_text_and_selection_survive_a_save_that_completes_late(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = repository_rows(&harness, window);
    let other = snippet_with_prefix(&before, "cte");

    submit_new(&harness, window, "Slow queries", "slow", "SELECT $0");
    type_form(&harness, window, "Slow queries 2", "slow", "SELECT $0");
    window.run_until_parked();

    let rows = repository_rows(&harness, window);
    assert_eq!(
        rows.len(),
        before.len() + 1,
        "the submitted values were stored"
    );
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.form_values(cx).name, "Slow queries 2");
        assert_eq!(section.editing_id, None, "no selection was imposed");
        assert_eq!(section.snippets, rows, "the list still follows the write");
    });
    assert_eq!(toast_count(&harness, window), 1, "the toast always shows");

    submit_new(&harness, window, "Another", "other", "SELECT $0");
    select(&harness, window, &other.id);
    window.run_until_parked();

    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.editing_id.as_deref(), Some(other.id.as_str()));
        assert_eq!(section.form_values(cx).prefix, "cte");
        assert_eq!(
            section.list_idx,
            section.snippets.iter().position(|s| s.id == other.id)
        );
    });
    assert_eq!(toast_count(&harness, window), 2);
}

#[gpui::test]
fn a_late_duplicate_error_does_not_land_on_a_form_the_user_changed(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = repository_rows(&harness, window);
    let other = snippet_with_prefix(&before, "cte");

    submit_new(&harness, window, "Mine", "sel", "SELECT 1");
    type_form(&harness, window, "Mine", "mine", "SELECT 1");
    window.run_until_parked();
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert!(section.errors.is_empty(), "the rejected text is gone");
        assert_eq!(section.form_values(cx).prefix, "mine");
    });

    submit_new(&harness, window, "Mine", "sel", "SELECT 1");
    select(&harness, window, &other.id);
    window.run_until_parked();
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert!(
            section.errors.is_empty(),
            "the error was about another form"
        );
        assert_eq!(section.editing_id.as_deref(), Some(other.id.as_str()));
    });
    assert_eq!(repository_rows(&harness, window), before);
}

#[gpui::test]
fn a_duplicate_rejected_after_another_snippet_was_opened_is_reported(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = repository_rows(&harness, window);
    let other = snippet_with_prefix(&before, "cte");
    let toasts = toast_count(&harness, window);

    submit_new(&harness, window, "Mine", "sel", "SELECT 1");
    select(&harness, window, &other.id);
    window.run_until_parked();

    assert_eq!(toast_count(&harness, window), toasts + 1);
    assert_eq!(
        last_toast_title(&harness, window),
        Some("Another SQL snippet already uses the prefix sel".to_string())
    );
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert!(section.errors.is_empty(), "no inline error on the other");
        assert_eq!(section.editing_id.as_deref(), Some(other.id.as_str()));
    });
    assert_eq!(repository_rows(&harness, window), before);
}

#[gpui::test]
fn a_duplicate_whose_field_was_edited_meanwhile_is_reported(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let before = repository_rows(&harness, window);
    let toasts = toast_count(&harness, window);

    submit_new(&harness, window, "Mine", "sel", "SELECT 1");
    type_form(&harness, window, "Mine", "mine", "SELECT 1");
    window.run_until_parked();

    assert_eq!(toast_count(&harness, window), toasts + 1);
    assert_eq!(
        last_toast_title(&harness, window),
        Some("Another SQL snippet already uses the prefix sel".to_string())
    );
    window.update(|_, cx| assert!(harness.section.read(cx).errors.is_empty()));
    assert_eq!(repository_rows(&harness, window), before);
}

#[gpui::test]
fn a_confirmed_delete_stores_clears_the_form_and_announces_when_the_executor_runs(
    cx: &mut TestAppContext,
) {
    let (harness, window) = open(cx);
    let before = repository_rows(&harness, window);
    let target = window.update(|_, cx| harness.section.read(cx).editing_id.clone().expect("open"));

    confirm_delete_of(&harness, window, &target);

    assert_eq!(
        repository_rows(&harness, window),
        before,
        "nothing stored yet"
    );
    assert_eq!(toast_count(&harness, window), 0);

    window.run_until_parked();

    let rows = repository_rows(&harness, window);
    assert_eq!(rows.len(), before.len() - 1);
    assert_eq!(stored(&harness, window), rows);
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert_eq!(section.snippets, rows, "the list is reloaded");
        assert_eq!(section.editing_id, None, "the form is cleared");
        assert_eq!(section.form_values(cx), super::FormValues::default());
    });
    assert_eq!(toast_count(&harness, window), 1);
    assert_eq!(
        last_toast_title(&harness, window),
        Some(dbflux_i18n::t!("settings.snippets.toast.deleted"))
    );
}

#[gpui::test]
fn a_section_closed_with_a_save_in_flight_still_stores_it_and_updates_the_cache(
    cx: &mut TestAppContext,
) {
    let (harness, window) = open(cx);
    let app_state = harness.app_state.clone();
    let before = repository_rows(&harness, window);

    submit_new(&harness, window, "Slow queries", "slow", "SELECT $0");
    window.update(|window, _| window.remove_window());
    drop(harness);
    cx.run_until_parked();

    let (rows, cached) = app_state.read_with(cx, |state, _| {
        (
            state.snippets.repo().list_all().expect("list"),
            state.snippets.all(),
        )
    });
    assert_eq!(rows.len(), before.len() + 1);
    assert_eq!(cached, rows);
}

/// Another writer of the database, followed by nothing: the section has not
/// been told yet.
fn write_elsewhere(harness: &Harness, window: &mut VisualTestContext, id: &str, name: &str) {
    window.update(|_, cx| {
        let repo = harness.app_state.read(cx).snippets.repo();
        let mut row = repo.get(id).expect("get").expect("row");
        row.name = name.to_string();
        repo.update(
            id,
            &dbflux_storage::SnippetDraft {
                name: row.name,
                prefix: row.prefix,
                language: row.language,
                body: row.body,
            },
        )
        .expect("write");
    });
}

fn read_again(harness: &Harness, window: &mut VisualTestContext) {
    let app_state = harness.app_state.clone();
    window.update(|_, cx| {
        dbflux_ui_base::snippets::reload(&app_state, cx, |error, _| panic!("{error}"))
    });
    window.run_until_parked();
}

/// Opens a user snippet in the form and returns its id.
fn open_own_snippet(harness: &Harness, window: &mut VisualTestContext) -> String {
    save_new(harness, window, "Mine", "mine", "SELECT 1$0");
    snippet_with_prefix(&repository_rows(harness, window), "mine").id
}

#[gpui::test]
fn a_form_whose_snippet_changed_underneath_overwrites_nothing(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let id = open_own_snippet(&harness, window);
    write_elsewhere(&harness, window, &id, "Theirs");
    let toasts = toast_count(&harness, window);

    type_name(&harness, window, "Typed here");
    press_save(&harness, window);
    window.run_until_parked();

    let rows = repository_rows(&harness, window);
    assert_eq!(snippet_with_prefix(&rows, "mine").name, "Theirs");
    assert_eq!(form_name(&harness, window), "Typed here");
    assert_eq!(toast_count(&harness, window), toasts + 1);
    assert_eq!(
        last_toast_title(&harness, window).as_deref(),
        Some(dbflux_i18n::t!("settings.snippets.error.changed").as_str())
    );
    window.update(|_, cx| {
        let listed = &harness.section.read(cx).snippets;
        assert_eq!(snippet_with_prefix(listed, "mine").name, "Theirs");
    });
}

#[gpui::test]
fn a_form_whose_snippet_was_deleted_underneath_keeps_its_text(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let id = open_own_snippet(&harness, window);
    window.update(|_, cx| {
        let repo = harness.app_state.read(cx).snippets.repo();
        assert!(repo.delete(&id).expect("delete"));
    });
    read_again(&harness, window);

    type_name(&harness, window, "Typed here");
    press_save(&harness, window);
    window.run_until_parked();

    assert_eq!(form_name(&harness, window), "Typed here");
    assert_eq!(
        last_toast_title(&harness, window).as_deref(),
        Some(dbflux_i18n::t!("settings.snippets.error.gone").as_str())
    );
    assert!(
        repository_rows(&harness, window)
            .iter()
            .all(|row| row.prefix != "mine")
    );
}

#[gpui::test]
fn reading_again_keeps_the_open_record_and_does_not_count_as_an_edit(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let id = open_own_snippet(&harness, window);
    write_elsewhere(&harness, window, &id, "Theirs");

    read_again(&harness, window);

    assert_eq!(form_name(&harness, window), "Mine");
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert!(!section.has_unsaved_changes(cx));
        assert_eq!(
            snippet_with_prefix(&section.snippets, "mine").name,
            "Theirs"
        );
    });
    select(&harness, window, &id);
    assert_eq!(form_name(&harness, window), "Theirs");
}

#[gpui::test]
fn saving_twice_in_a_row_compares_with_the_record_just_saved(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    open_own_snippet(&harness, window);

    type_name(&harness, window, "Second");
    press_save(&harness, window);
    window.run_until_parked();
    type_name(&harness, window, "Third");
    press_save(&harness, window);
    window.run_until_parked();

    let rows = repository_rows(&harness, window);
    assert_eq!(snippet_with_prefix(&rows, "mine").name, "Third");
}

#[gpui::test]
fn text_typed_while_a_save_runs_is_saved_by_the_next_one(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    open_own_snippet(&harness, window);

    type_name(&harness, window, "Second");
    press_save(&harness, window);
    // Without letting the write end.
    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section
                .input_name
                .update(cx, |input, cx| input.set_value("Third", window, cx));
        });
    });
    window.run_until_parked();

    assert_eq!(form_name(&harness, window), "Third");
    let rows = repository_rows(&harness, window);
    assert_eq!(snippet_with_prefix(&rows, "mine").name, "Second");

    press_save(&harness, window);
    window.run_until_parked();
    let rows = repository_rows(&harness, window);
    assert_eq!(snippet_with_prefix(&rows, "mine").name, "Third");
}

/// The form that was opened again never showed what the save stored.
#[gpui::test]
fn a_form_opened_again_during_a_save_does_not_overwrite_what_was_saved(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let id = open_own_snippet(&harness, window);

    type_name(&harness, window, "Second");
    press_save(&harness, window);
    // Without letting the write end.
    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section.select_snippet(&id, window, cx);
        });
    });
    window.run_until_parked();
    assert_eq!(form_name(&harness, window), "Mine");

    type_name(&harness, window, "Third");
    press_save(&harness, window);
    window.run_until_parked();

    let rows = repository_rows(&harness, window);
    assert_eq!(snippet_with_prefix(&rows, "mine").name, "Second");
    assert_eq!(form_name(&harness, window), "Third");
}

/// Turns snippet sync on for the section's storage and closes the gate.
fn close_gate(harness: &Harness, window: &mut VisualTestContext, reason: GateReason) {
    window.update(|_, cx| {
        let runtime = harness.app_state.read(cx).storage_runtime();
        runtime
            .change_tracking()
            .expect("tracking")
            .enable("space", SyncCollection::Snippet, 0)
            .expect("enable");
        runtime.sync_gate().set(GateState::Closed {
            reason,
            open_kinds: Vec::new(),
        });
    });
}

/// A stored user snippet "Slow queries", open in the form.
fn open_with_own_snippet(cx: &mut TestAppContext) -> (Harness, &mut VisualTestContext, String) {
    let (harness, window) = open(cx);
    save_new(&harness, window, "Slow queries", "slow", "SELECT 1");
    let id = snippet_with_prefix(&repository_rows(&harness, window), "slow").id;

    (harness, window, id)
}

fn form_text(harness: &Harness, window: &mut VisualTestContext) -> (String, String, String) {
    window.update(|_, cx| {
        let values = harness.section.read(cx).form_values(cx);
        (values.name, values.prefix, values.body)
    })
}

#[gpui::test]
fn a_new_snippet_while_read_only_is_told_once_and_stays_in_the_form(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    close_gate(&harness, window, GateReason::Offline);
    let before = repository_rows(&harness, window);
    let toasts = toast_count(&harness, window);

    save_new(&harness, window, "Slow queries", "slow", "SELECT 1");

    assert_eq!(toast_count(&harness, window), toasts + 1);
    assert_eq!(
        last_toast_title(&harness, window).as_deref(),
        Some("Slow queries is read-only while offline")
    );
    assert_eq!(repository_rows(&harness, window), before);
    assert_eq!(
        form_text(&harness, window),
        ("Slow queries".into(), "slow".into(), "SELECT 1".into())
    );
    window.update(|_, cx| {
        let section = harness.section.read(cx);
        assert!(section.new_form_open && section.errors.is_empty());
    });
}

#[gpui::test]
fn an_update_while_read_only_names_the_stored_snippet_and_keeps_the_text(cx: &mut TestAppContext) {
    let (harness, window, _) = open_with_own_snippet(cx);
    close_gate(&harness, window, GateReason::Stopped);
    let before = repository_rows(&harness, window);
    let toasts = toast_count(&harness, window);
    type_form(&harness, window, "Renamed", "slow", "SELECT 2");

    press_save(&harness, window);
    window.run_until_parked();

    assert_eq!(toast_count(&harness, window), toasts + 1);
    assert_eq!(
        last_toast_title(&harness, window).as_deref(),
        Some("Slow queries is read-only while sync is stopped")
    );
    assert_eq!(repository_rows(&harness, window), before);
    assert_eq!(
        form_text(&harness, window),
        ("Renamed".into(), "slow".into(), "SELECT 2".into())
    );
}

#[gpui::test]
fn a_delete_while_read_only_is_told_once_and_keeps_the_snippet(cx: &mut TestAppContext) {
    let (harness, window, id) = open_with_own_snippet(cx);
    close_gate(&harness, window, GateReason::ReadOnlyAccount);
    let before = repository_rows(&harness, window);
    let toasts = toast_count(&harness, window);

    confirm_delete_of(&harness, window, &id);
    window.run_until_parked();

    assert_eq!(toast_count(&harness, window), toasts + 1);
    assert_eq!(
        last_toast_title(&harness, window).as_deref(),
        Some("Slow queries is read-only")
    );
    assert_eq!(repository_rows(&harness, window), before);
    window.update(|_, cx| {
        assert_eq!(harness.section.read(cx).editing_id.as_ref(), Some(&id));
    });
}

#[test]
fn a_read_only_notice_says_why_and_is_no_storage_failure() {
    const STOPPED: (&str, &str) = (
        "Slow is read-only while sync is stopped",
        "See Settings › Sync.",
    );
    let cases = [
        (
            GateReason::Offline,
            (
                "Slow is read-only while offline",
                "It is one of your synced snippets. You can insert it, but not change it, \
                 until the sync server is reachable.",
            ),
        ),
        (
            GateReason::ReadOnlyAccount,
            (
                "Slow is read-only",
                "The server set this account to read-only. You can still read everything, \
                 revoke devices and recover the account.",
            ),
        ),
        (GateReason::Stopped, STOPPED),
        (GateReason::NotStarted, STOPPED),
        (GateReason::OtherProcess, STOPPED),
    ];

    for (reason, (title, body)) in cases {
        let notice = read_only_notice(reason, "Slow");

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

struct Gated<'a> {
    harness: Harness,
    window: &'a mut VisualTestContext,
    gate: dbflux_storage::SyncGate,
    user: SnippetRecord,
}

/// The section with a snippet of the user open, under an open gate, with the
/// snippets synced if `synced`.
fn gated(cx: &mut TestAppContext, synced: bool) -> Gated<'_> {
    let runtime = StorageRuntime::in_memory().expect("in-memory storage");
    let gate = runtime.sync_gate();
    if synced {
        runtime
            .change_tracking()
            .expect("tracking")
            .choose(
                "space",
                &[dbflux_storage::KindChoice::Enable {
                    collection: SyncCollection::Snippet,
                    generation: 1,
                }],
                None,
            )
            .expect("enable");
    }
    let app_state = cx.update(|cx| {
        cx.new(|_| AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup"))
    });
    gate.set(GateState::Open);

    let (harness, window) = build_over(cx, app_state);
    submit_new(&harness, window, "Slow queries", "slow", "SELECT 1");
    window.run_until_parked();
    let user = snippet_with_prefix(&stored(&harness, window), "slow");

    Gated {
        harness,
        window,
        gate,
        user,
    }
}

impl Gated<'_> {
    fn gate(&mut self, reason: Option<GateReason>) {
        self.gate.set(match reason {
            Some(reason) => GateState::Closed {
                reason,
                open_kinds: Vec::new(),
            },
            None => GateState::Open,
        });
        self.window.run_until_parked();
    }

    fn drawn(&mut self, selector: String) -> bool {
        self.window.debug_bounds(selector.leak()).is_some()
    }

    fn banner(&mut self) -> bool {
        self.drawn("snippet-read-only".to_owned())
    }

    fn lock_of(&mut self, id: &str) -> bool {
        self.drawn(format!("snippet-lock-{id}"))
    }

    fn click(&mut self, selector: &'static str) {
        let bounds = self
            .window
            .debug_bounds(selector)
            .unwrap_or_else(|| panic!("{selector} is not drawn"));
        self.window
            .simulate_click(bounds.center(), Default::default());
        self.window.run_until_parked();
    }

    /// Types into the name field, as far as it lets itself be typed in.
    fn type_into_name(&mut self, text: &str) {
        let section = self.harness.section.clone();
        self.window.update(|window, cx| {
            section.update(cx, |section, cx| {
                section.form_field = SnippetFormField::Name;
                section.focus_form_field(window, cx);
            });
        });
        self.window.simulate_input(text);
        self.window.run_until_parked();
    }

    fn name(&mut self) -> String {
        form_name(&self.harness, self.window)
    }

    fn asks_to_delete(&mut self) -> bool {
        let id = self.user.id.clone();
        let section = self.harness.section.clone();
        self.window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.request_delete_snippet(id, cx);
                section.pending_delete_id.take().is_some()
            })
        })
    }

    fn new_form_open(&mut self) -> bool {
        self.window
            .update(|_, cx| self.harness.section.read(cx).new_form_open)
    }
}

#[gpui::test]
fn a_closed_gate_makes_the_snippets_of_the_user_read_only_and_keeps_what_was_typed(
    cx: &mut TestAppContext,
) {
    let mut gated = gated(cx, true);
    let user = gated.user.id.clone();
    let builtin = snippet_with_prefix(&stored(&gated.harness, gated.window), "sel").id;
    assert!(!gated.banner());
    assert!(!gated.lock_of(&user));

    gated.type_into_name("!");
    let typed = gated.name();
    assert_ne!(typed, "Slow queries");

    gated.gate(Some(GateReason::Offline));

    assert!(gated.banner());
    assert!(gated.lock_of(&user));
    assert!(!gated.lock_of(&builtin));
    gated.type_into_name("?");
    assert_eq!(gated.name(), typed, "kept and not editable");

    gated.click("new-snippet");
    assert!(!gated.new_form_open());
    gated.click("delete-snippet");
    gated.click("save-snippet");
    assert!(!gated.asks_to_delete());
    let saved = snippet_with_prefix(&stored(&gated.harness, gated.window), "slow");
    assert_eq!(saved.name, "Slow queries");

    gated.gate(None);

    assert!(!gated.banner());
    assert!(!gated.lock_of(&user));
    assert_eq!(gated.name(), typed);
    gated.click("save-snippet");
    let saved = snippet_with_prefix(&stored(&gated.harness, gated.window), "slow");
    assert_eq!(saved.name, typed);
}

#[gpui::test]
fn a_built_in_snippet_stays_editable_under_a_closed_gate(cx: &mut TestAppContext) {
    let mut gated = gated(cx, true);
    let builtin = snippet_with_prefix(&stored(&gated.harness, gated.window), "sel");
    select(&gated.harness, gated.window, &builtin.id);
    gated.gate(Some(GateReason::Stopped));

    // The line is why no new snippet can be made; the form itself stays open.
    assert!(gated.banner());
    gated.type_into_name("!");
    assert_ne!(gated.name(), builtin.name);
}

#[gpui::test]
fn a_new_form_open_when_the_gate_closes_keeps_what_it_holds(cx: &mut TestAppContext) {
    let mut gated = gated(cx, true);
    gated.click("new-snippet");
    gated.type_into_name("half");

    gated.gate(Some(GateReason::OtherProcess));

    assert!(gated.banner());
    gated.type_into_name("way");
    assert_eq!(gated.name(), "half");
    assert!(gated.new_form_open());
}

#[gpui::test]
fn a_starting_sync_disables_the_form_without_a_word(cx: &mut TestAppContext) {
    let mut gated = gated(cx, true);
    let user = gated.user.id.clone();
    gated.gate(Some(GateReason::NotStarted));

    assert!(!gated.banner());
    assert!(!gated.lock_of(&user));
    gated.type_into_name("!");
    assert_eq!(gated.name(), "Slow queries");
}

#[gpui::test]
fn snippets_that_are_not_synced_change_as_before(cx: &mut TestAppContext) {
    let mut gated = gated(cx, false);
    let user = gated.user.id.clone();
    gated.gate(Some(GateReason::Offline));

    assert!(!gated.banner());
    assert!(!gated.lock_of(&user));
    gated.type_into_name("!");
    assert_ne!(gated.name(), "Slow queries");
    assert!(gated.asks_to_delete());
    gated.click("new-snippet");
}

#[gpui::test]
fn the_help_of_the_read_only_line_is_reached_by_the_keyboard(cx: &mut TestAppContext) {
    use crate::settings::form_section::FormSection;
    use crate::settings::section_trait::SettingsSection;

    let mut gated = gated(cx, true);
    gated.gate(Some(GateReason::Offline));
    let section = gated.harness.section.clone();

    gated.window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section.focus_in(window, cx);
            section.enter_form(window, cx);
            for key in ["k", "enter"] {
                let event = gpui::KeyDownEvent {
                    keystroke: gpui::Keystroke::parse(key).expect("keystroke"),
                    is_held: false,
                    prefer_character_input: false,
                };
                section.handle_key_event(&event, window, cx);
            }
        });
    });
    gated.window.update(|window, _| window.refresh());
    gated.window.run_until_parked();

    assert!(gated.drawn("snippet-read-only-help-help-body".to_owned()));
}

#[gpui::test]
fn without_a_read_only_line_its_help_is_no_stop_of_the_form(cx: &mut TestAppContext) {
    use crate::settings::form_section::FormSection;

    let mut gated = gated(cx, true);
    // It closes the form and says nothing: it is over in a moment.
    gated.gate(Some(GateReason::NotStarted));
    let section = gated.harness.section.clone();
    assert!(!gated.banner());

    let at = gated.window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section.enter_form(window, cx);
            section.move_up();
            section.form_field
        })
    });

    assert_eq!(at, SnippetFormField::Name);
}
