use super::super::tests::{HostKeyStoreFixture, focus_form, with_ssh_section_harness};
use super::{
    group_digits, highlight_ranges, host_key_count_aria, host_key_count_label, matching_host_keys,
};
use crate::settings::form_section::FormSection;
use crate::settings::ssh_tunnels_section::{SshFocus, SshFormField, SshTunnelsSection};
use dbflux_ssh::RecordedHostKey;
use dbflux_ui_base::keyboard_coverage::FrameCapture;
use gpui::{Entity, KeyDownEvent, Keystroke, TestAppContext, VisualTestContext, px};

fn key(host: &str, port: u16, fingerprint: &str) -> RecordedHostKey {
    RecordedHostKey {
        host: host.to_string(),
        port,
        fingerprint: fingerprint.to_string(),
    }
}

/// `count` keys sorted by host, the way the store lists them.
fn numbered_keys(count: usize) -> Vec<RecordedHostKey> {
    (0..count)
        .map(|index| {
            key(
                &format!("db-{index:05}.prod.example.com"),
                if index % 7 == 0 { 2222 } else { 22 },
                "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            )
        })
        .collect()
}

fn three_keys() -> Vec<RecordedHostKey> {
    vec![
        key(
            "alpha.internal",
            22,
            "SHA256:AbCdEfAbCdEfAbCdEfAbCdEfAbCdEfAbCdEfAbCdEfA",
        ),
        key(
            "bastion.example.com",
            22,
            "SHA256:qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq",
        ),
        key(
            "omega.internal",
            2222,
            "SHA256:zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
        ),
    ]
}

fn load_keys(
    section: &Entity<SshTunnelsSection>,
    window: &mut VisualTestContext,
    keys: Vec<RecordedHostKey>,
) {
    window.update(|_, cx| {
        section.update(cx, |section, cx| {
            let request = section.ssh_host_keys_request;
            section.apply_host_keys_result(request, Ok(keys));
            cx.notify();
        })
    });
    render(window);
}

fn render(window: &mut VisualTestContext) {
    for _ in 0..4 {
        window.update(|window, _| window.refresh());
        window.run_until_parked();
    }
}

fn press(
    window: &mut VisualTestContext,
    section: &Entity<SshTunnelsSection>,
    keystroke: &'static str,
) {
    window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section.handle_key_event(
                &KeyDownEvent {
                    keystroke: Keystroke::parse(keystroke).expect("valid keystroke"),
                    is_held: false,
                    prefer_character_input: false,
                },
                window,
                cx,
            );
        })
    });
}

fn with_section<T>(
    section: &Entity<SshTunnelsSection>,
    window: &mut VisualTestContext,
    read: impl FnOnce(&mut SshTunnelsSection) -> T,
) -> T {
    window.update(|_, cx| section.update(cx, |section, _| read(section)))
}

fn node_ids(capture: &FrameCapture, window: &mut VisualTestContext) -> Vec<String> {
    capture
        .frame(window)
        .nodes()
        .map(|(_, node)| node.id().to_string())
        .collect()
}

fn remove_rows(ids: &[String]) -> usize {
    ids.iter()
        .filter(|id| id.starts_with("ssh-host-key-remove-"))
        .count()
}

fn has(ids: &[String], wanted: &str) -> bool {
    ids.iter().any(|id| id == wanted)
}

fn english(key: &str) -> String {
    dbflux_i18n::translate_in("en", key)
}

// ---------------------------------------------------------------------------
// Matching and the count
// ---------------------------------------------------------------------------

#[test]
fn the_query_matches_host_port_and_fingerprint_ignoring_case() {
    let keys = three_keys();

    assert_eq!(matching_host_keys(&keys, "ALPHA"), vec![0], "host");
    assert_eq!(matching_host_keys(&keys, "2222"), vec![2], "port");
    assert_eq!(
        matching_host_keys(&keys, "abcdefabcdef"),
        vec![0],
        "fingerprint"
    );
    assert_eq!(matching_host_keys(&keys, "SHA256:QQQ"), vec![1], "case");
    assert_eq!(
        matching_host_keys(&keys, "bastion.example.com:22"),
        vec![1],
        "host:port as typed"
    );
    assert_eq!(
        matching_host_keys(&keys, "internal:22"),
        vec![0, 2],
        "a plain substring: omega.internal:2222 contains internal:22"
    );
    assert_eq!(
        matching_host_keys(&keys, ""),
        vec![0, 1, 2],
        "empty keeps all"
    );
    assert!(matching_host_keys(&keys, "gateway-7").is_empty());
}

#[test]
fn digits_group_by_thousands_with_the_given_separator() {
    assert_eq!(group_digits(0, ","), "0");
    assert_eq!(group_digits(999, ","), "999");
    assert_eq!(group_digits(1000, ","), "1,000");
    assert_eq!(group_digits(1_284, "."), "1.284");
    assert_eq!(group_digits(1_234_567, ","), "1,234,567");
}

#[test]
fn the_header_count_has_a_plain_and_a_filtered_form_per_locale() {
    let in_locale = |locale: &'static str| move |key: &str| dbflux_i18n::translate_in(locale, key);

    assert_eq!(
        host_key_count_label(in_locale("en"), 1284, 1284, false),
        "· 1,284"
    );
    assert_eq!(
        host_key_count_label(in_locale("en"), 3, 1284, true),
        "· 3 of 1,284"
    );
    assert_eq!(
        host_key_count_label(in_locale("en"), 0, 1284, true),
        "· 0 of 1,284"
    );
    assert_eq!(
        host_key_count_label(in_locale("es"), 1284, 1284, false),
        "· 1.284"
    );
    assert_eq!(
        host_key_count_label(in_locale("es"), 3, 1284, true),
        "· 3 de 1.284"
    );
    assert_eq!(
        host_key_count_label(in_locale("pt_BR"), 3, 1284, true),
        "· 3 de 1.284"
    );
    for locale in ["ko", "zh_Hans"] {
        let label = host_key_count_label(in_locale(locale), 3, 1284, true);
        assert!(
            label.contains("1,284") && label.contains('3'),
            "{locale}: {label}"
        );
        assert_ne!(label, "· 3 of 1,284", "{locale} is translated");
    }
}

#[test]
fn every_locale_translates_the_host_key_search_strings() {
    const KEYS: &[&str] = &[
        "search_placeholder",
        "search_aria",
        "count_filtered",
        "clear_filter",
        "no_match",
        "no_match_hint",
        "arrived_hint",
        "sorted",
        "hint_move",
        "hint_jump",
        "hint_remove",
    ];

    for key in KEYS.iter().copied().chain(["count", "thousands_separator"]) {
        let path = format!("settings.ssh_tunnels.host_keys.{key}");
        for locale in ["en", "es", "ko", "pt_BR", "zh_Hans"] {
            let value = dbflux_i18n::translate_in(locale, &path);
            assert!(!value.is_empty(), "{locale}: {path} is empty");
            assert_ne!(value, path, "{locale}: {path} does not resolve");
            assert_ne!(
                value,
                format!("{locale}.{path}"),
                "{locale}: {path} does not resolve"
            );
        }
    }

    for key in KEYS {
        let path = format!("settings.ssh_tunnels.host_keys.{key}");
        let base = dbflux_i18n::translate_in("en", &path);
        for locale in ["es", "ko", "pt_BR", "zh_Hans"] {
            assert_ne!(
                dbflux_i18n::translate_in(locale, &path),
                base,
                "{locale}: {path} is still English"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// The filtered view
// ---------------------------------------------------------------------------

#[gpui::test]
fn filtering_keeps_the_matching_keys_and_the_count_follows(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        load_keys(section, window, three_keys());

        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            3
        );
        assert_eq!(
            with_section(section, window, |section| section.host_key_count_text()),
            "· 3"
        );

        with_section(section, window, |section| {
            section.set_host_key_query("2222".into(), false)
        });
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            1
        );
        assert_eq!(
            with_section(section, window, |section| section
                .visible_host_key(0)
                .map(|key| key.host.clone())),
            Some("omega.internal".to_string())
        );
        assert_eq!(
            with_section(section, window, |section| section.host_key_count_text()),
            "· 1 of 3"
        );

        with_section(section, window, |section| {
            section.set_host_key_query("zzzz-none".into(), false)
        });
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            0
        );
        assert_eq!(
            with_section(section, window, |section| section.host_key_count_text()),
            "· 0 of 3"
        );
    });
}

#[gpui::test]
fn a_refreshed_store_list_is_filtered_by_the_query_already_typed(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        load_keys(section, window, three_keys());
        with_section(section, window, |section| {
            section.set_host_key_query("internal".into(), false)
        });
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            2
        );

        let mut grown = three_keys();
        grown.push(key(
            "zulu.internal",
            22,
            "SHA256:yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy",
        ));
        load_keys(section, window, grown);

        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            3
        );
        assert_eq!(
            with_section(section, window, |section| section.host_key_count_text()),
            "· 3 of 4"
        );
    });
}

#[gpui::test]
fn typing_in_the_search_field_filters_and_drops_the_arrival_note(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        load_keys(section, window, three_keys());
        with_section(section, window, |section| {
            section.set_host_key_query("alpha.internal:22".into(), true)
        });
        assert!(with_section(section, window, |section| section
            .host_key_arrival_visible()));

        // Typed the way a user does: the field has focus and receives text.
        render(window);
        window.update(|window, cx| {
            section.update(cx, |section, cx| {
                section.input_host_key_search.update(cx, |input, cx| {
                    input.set_value("", window, cx);
                    input.focus(window, cx);
                });
            })
        });
        window.simulate_input("omega");
        render(window);

        assert_eq!(
            with_section(section, window, |section| section.host_key_query.clone()),
            "omega"
        );
        assert!(!with_section(section, window, |section| section
            .host_key_arrival_visible()));
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            1
        );
    });
}

#[gpui::test]
fn the_search_input_follows_the_query_set_by_the_page(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        load_keys(section, window, three_keys());
        with_section(section, window, |section| {
            section.set_host_key_query("2222".into(), false)
        });
        render(window);

        let typed = window.update(|_, cx| {
            section
                .read(cx)
                .input_host_key_search
                .read(cx)
                .value()
                .to_string()
        });
        assert_eq!(typed, "2222");

        window.update(|_, cx| section.update(cx, |section, cx| section.clear_host_key_filter(cx)));
        render(window);
        let typed = window.update(|_, cx| {
            section
                .read(cx)
                .input_host_key_search
                .read(cx)
                .value()
                .to_string()
        });
        assert_eq!(typed, "");
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            3
        );
    });
}

// ---------------------------------------------------------------------------
// What renders
// ---------------------------------------------------------------------------

#[gpui::test]
fn the_group_shows_the_count_and_the_search_only_while_keys_are_recorded(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        render(window);
        let ids = node_ids(&capture, window);
        assert!(
            !has(&ids, "ssh-host-keys-search"),
            "nothing to search yet: {ids:?}"
        );
        assert!(!has(&ids, "ssh-host-keys-count"));

        load_keys(section, window, three_keys());
        let ids = node_ids(&capture, window);
        assert!(has(&ids, "ssh-host-keys-search"), "{ids:?}");
        assert!(has(&ids, "ssh-host-keys-count"));
        assert!(has(&ids, "ssh-host-keys-footer"));
        assert_eq!(remove_rows(&ids), 3);
        assert!(
            !has(&ids, "ssh-host-keys-clear-filter"),
            "nothing to clear yet"
        );
    });
}

#[gpui::test]
fn a_query_with_no_match_says_so_and_clear_filter_restores_the_list(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        load_keys(section, window, three_keys());
        with_section(section, window, |section| {
            section.set_host_key_query("gateway-7".into(), false)
        });
        render(window);

        let ids = node_ids(&capture, window);
        assert!(has(&ids, "ssh-host-keys-no-match"), "{ids:?}");
        assert!(has(&ids, "ssh-host-keys-no-match-clear"));
        assert!(
            has(&ids, "ssh-host-keys-clear-filter"),
            "the field's clear button"
        );
        assert_eq!(remove_rows(&ids), 0);
        assert!(!has(&ids, "ssh-host-keys-footer"), "no list, no key hints");

        window.update(|_, cx| section.update(cx, |section, cx| section.clear_host_key_filter(cx)));
        render(window);
        let ids = node_ids(&capture, window);
        assert!(!has(&ids, "ssh-host-keys-no-match"));
        assert_eq!(remove_rows(&ids), 3);
    });
}

#[gpui::test]
fn a_filter_shows_only_the_matching_rows(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        load_keys(section, window, three_keys());
        with_section(section, window, |section| {
            section.set_host_key_query("internal".into(), false)
        });
        render(window);

        let ids = node_ids(&capture, window);
        assert_eq!(remove_rows(&ids), 2);
        assert!(has(&ids, "ssh-host-keys-clear-filter"));
        assert!(
            !has(&ids, "ssh-host-keys-arrival"),
            "a typed filter is no arrival"
        );
    });
}

#[gpui::test]
fn the_search_field_is_a_ring_stop_before_the_filtered_rows(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        let rows = with_section(section, window, |section| section.form_rows());
        assert!(
            !rows
                .iter()
                .flatten()
                .any(|field| *field == SshFormField::HostKeySearch),
            "no recorded keys, no search stop"
        );

        load_keys(section, window, three_keys());
        with_section(section, window, |section| {
            section.set_host_key_query("internal".into(), false)
        });
        let rows = with_section(section, window, |section| section.form_rows());
        let fields: Vec<_> = rows.iter().flatten().copied().collect();
        let search = fields
            .iter()
            .position(|field| *field == SshFormField::HostKeySearch)
            .expect("search stop");
        let first = fields
            .iter()
            .position(|field| *field == SshFormField::HostKeyRemove(0))
            .expect("first row");
        assert_eq!(first, search + 1, "the rows follow the search field");
        assert!(fields.contains(&SshFormField::HostKeyRemove(1)));
        assert!(
            !fields.contains(&SshFormField::HostKeyRemove(2)),
            "the ring walks the filtered rows"
        );
    });
}

// ---------------------------------------------------------------------------
// Virtualization
// ---------------------------------------------------------------------------

#[gpui::test]
fn ten_thousand_recorded_keys_build_only_the_visible_rows(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.simulate_resize(gpui::size(px(1400.), px(900.)));
        let capture = FrameCapture::observe(window);
        load_keys(section, window, numbered_keys(10_000));

        let ids = node_ids(&capture, window);
        let rows = remove_rows(&ids);
        assert!(rows > 0, "the list shows rows");
        assert!(rows < 60, "only the visible rows render, got {rows}");
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            10_000
        );
        assert_eq!(
            with_section(section, window, |section| section.host_key_count_text()),
            "· 10,000"
        );

        with_section(section, window, |section| {
            section.set_host_key_query("db-0999".into(), false)
        });
        render(window);
        let filtered = remove_rows(&node_ids(&capture, window));
        assert_eq!(filtered, 10, "db-09990 to db-09999 match");
        assert_eq!(
            with_section(section, window, |section| section.host_key_count_text()),
            "· 10 of 10,000"
        );
    });
}

#[gpui::test]
fn the_list_grows_with_the_window_instead_of_a_fixed_height(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        load_keys(section, window, numbered_keys(500));

        window.simulate_resize(gpui::size(px(1400.), px(760.)));
        render(window);
        let short = remove_rows(&node_ids(&capture, window));

        window.simulate_resize(gpui::size(px(1400.), px(1400.)));
        render(window);
        let tall = remove_rows(&node_ids(&capture, window));

        assert!(
            short >= 4,
            "a short window still shows a few rows, got {short}"
        );
        assert!(
            tall > short + 4,
            "a taller window shows more rows: {short} then {tall}"
        );
        assert!(
            with_section(section, window, |section| section.host_key_page_rows.get())
                >= tall.saturating_sub(2)
        );
    });
}

// ---------------------------------------------------------------------------
// Keyboard
// ---------------------------------------------------------------------------

fn ring_on(
    section: &Entity<SshTunnelsSection>,
    window: &mut VisualTestContext,
    field: SshFormField,
) {
    focus_form(section, window);
    with_section(section, window, |section| {
        section.ssh_form_field = field;
        section.ssh_editing_field = false;
    });
}

fn field_of(section: &Entity<SshTunnelsSection>, window: &mut VisualTestContext) -> SshFormField {
    with_section(section, window, |section| section.ssh_form_field)
}

#[gpui::test]
fn down_leaves_the_search_field_for_the_first_row_and_up_returns(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        load_keys(section, window, numbered_keys(40));
        ring_on(section, window, SshFormField::HostKeySearch);

        press(window, section, "down");
        assert_eq!(field_of(section, window), SshFormField::HostKeyRemove(0));
        press(window, section, "down");
        press(window, section, "j");
        assert_eq!(field_of(section, window), SshFormField::HostKeyRemove(2));
        press(window, section, "k");
        press(window, section, "up");
        press(window, section, "up");
        assert_eq!(field_of(section, window), SshFormField::HostKeySearch);
    });
}

#[gpui::test]
fn down_in_the_focused_search_field_enters_the_list(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        load_keys(section, window, numbered_keys(40));
        ring_on(section, window, SshFormField::HostKeySearch);
        with_section(section, window, |section| section.ssh_editing_field = true);

        press(window, section, "down");

        assert_eq!(field_of(section, window), SshFormField::HostKeyRemove(0));
        assert!(
            !with_section(section, window, |section| section.ssh_editing_field),
            "the input lets go"
        );
    });
}

#[gpui::test]
fn escape_clears_the_filter_first_and_leaves_the_field_second(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        load_keys(section, window, three_keys());
        ring_on(section, window, SshFormField::HostKeySearch);
        with_section(section, window, |section| {
            section.set_host_key_query("internal".into(), false);
            section.ssh_editing_field = true;
        });

        press(window, section, "escape");
        assert_eq!(
            with_section(section, window, |section| section.host_key_query.clone()),
            ""
        );
        assert!(
            with_section(section, window, |section| section.ssh_editing_field),
            "still in the field"
        );
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            3
        );

        press(window, section, "escape");
        assert!(
            !with_section(section, window, |section| section.ssh_editing_field),
            "an empty field is left"
        );
    });
}

#[gpui::test]
fn escape_on_a_filtered_row_clears_the_filter_and_keeps_the_ring_on_the_list(
    cx: &mut TestAppContext,
) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        load_keys(section, window, three_keys());
        with_section(section, window, |section| {
            section.set_host_key_query("internal".into(), true)
        });
        ring_on(section, window, SshFormField::HostKeyRemove(1));

        press(window, section, "escape");

        assert_eq!(
            with_section(section, window, |section| section.host_key_query.clone()),
            ""
        );
        assert!(!with_section(section, window, |section| section
            .host_key_arrival_visible()));
        assert_eq!(
            with_section(section, window, |section| section.ssh_focus),
            SshFocus::Form,
            "the first Escape clears, it does not leave the form"
        );
    });
}

#[gpui::test]
fn page_keys_jump_a_page_of_rows_and_stop_at_the_ends(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.simulate_resize(gpui::size(px(1400.), px(900.)));
        load_keys(section, window, numbered_keys(200));
        let page = with_section(section, window, |section| section.host_key_page_rows.get());
        assert!(page >= 4, "the list reported its page size, got {page}");

        ring_on(section, window, SshFormField::HostKeyRemove(0));
        press(window, section, "pagedown");
        assert_eq!(field_of(section, window), SshFormField::HostKeyRemove(page));
        press(window, section, "pagedown");
        assert_eq!(
            field_of(section, window),
            SshFormField::HostKeyRemove(page * 2)
        );
        press(window, section, "pageup");
        assert_eq!(field_of(section, window), SshFormField::HostKeyRemove(page));
        press(window, section, "pageup");
        press(window, section, "pageup");
        assert_eq!(
            field_of(section, window),
            SshFormField::HostKeyRemove(0),
            "stops at the first row"
        );

        with_section(section, window, |section| {
            section.ssh_form_field = SshFormField::HostKeyRemove(195)
        });
        press(window, section, "pagedown");
        assert_eq!(
            field_of(section, window),
            SshFormField::HostKeyRemove(199),
            "stops at the last row"
        );
    });
}

#[gpui::test]
fn the_cursor_scrolls_its_row_into_view(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.simulate_resize(gpui::size(px(1400.), px(900.)));
        let capture = FrameCapture::observe(window);
        load_keys(section, window, numbered_keys(200));
        ring_on(section, window, SshFormField::HostKeyRemove(0));

        for _ in 0..4 {
            press(window, section, "pagedown");
        }
        render(window);

        let target = with_section(section, window, |section| match section.ssh_form_field {
            SshFormField::HostKeyRemove(index) => index,
            other => panic!("the ring left the list: {other:?}"),
        });
        assert!(target > 20, "four pages down, got row {target}");
        let wanted = host_key_remove_id_for(&numbered_keys(200)[target]);
        let ids = node_ids(&capture, window);
        assert!(
            has(&ids, &wanted),
            "row {target} ({wanted}) is rendered after the scroll: {ids:?}"
        );
    });
}

fn host_key_remove_id_for(key: &RecordedHostKey) -> String {
    let mut id = String::from("ssh-host-key-remove-");
    for byte in key.host.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'-' {
            id.push(byte as char);
        } else {
            id.push_str(&format!("__{byte:02x}"));
        }
    }
    id.push_str(&format!("-{}", key.port));
    id
}

#[gpui::test]
fn enter_removes_the_focused_filtered_row(cx: &mut TestAppContext) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
         bastion.example.com\t22\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n\
         omega.internal\t2222\tSHA256:ccccccccccccccccccccccccccccccccccccccccccc\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx))
        });
        window.run_until_parked();
        with_section(section, window, |section| {
            section.set_host_key_query("omega".into(), false)
        });
        ring_on(section, window, SshFormField::HostKeyRemove(0));

        press(window, section, "enter");
        window.run_until_parked();

        let content = fixture.content();
        assert!(
            !content.contains("omega.internal"),
            "Enter removed the focused row: {content}"
        );
        assert!(content.contains("alpha.internal") && content.contains("bastion.example.com"));
        assert_eq!(
            with_section(section, window, |section| section.host_key_query.clone()),
            "omega",
            "a typed filter survives a removal"
        );
    });
}

// ---------------------------------------------------------------------------
// Arrival from the Connection Manager
// ---------------------------------------------------------------------------

#[gpui::test]
fn arriving_from_open_settings_filters_to_the_changed_host_and_shows_the_note(
    cx: &mut TestAppContext,
) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
         bastion.example.com\t22\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n\
         omega.internal\t2222\tSHA256:ccccccccccccccccccccccccccccccccccccccccccc\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx))
        });
        window.run_until_parked();

        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.reveal_host_keys(Some("bastion.example.com:22".into()), cx)
            })
        });
        window.run_until_parked();
        render(window);

        assert_eq!(
            with_section(section, window, |section| section.host_key_query.clone()),
            "bastion.example.com:22"
        );
        assert!(with_section(section, window, |section| section
            .host_key_arrival_visible()));
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            1
        );
        assert_eq!(
            with_section(section, window, |section| section.host_key_count_text()),
            "· 1 of 3"
        );
        let typed = window.update(|_, cx| {
            section
                .read(cx)
                .input_host_key_search
                .read(cx)
                .value()
                .to_string()
        });
        assert_eq!(
            typed, "bastion.example.com:22",
            "the field shows the filter"
        );
        let ids = node_ids(&capture, window);
        assert!(has(&ids, "ssh-host-keys-arrival"), "{ids:?}");
        assert!(has(&ids, "ssh-host-keys-arrival-clear"));
        assert_eq!(remove_rows(&ids), 1);

        // Clear filter on the note returns the full list.
        window.update(|_, cx| section.update(cx, |section, cx| section.clear_host_key_filter(cx)));
        render(window);
        let ids = node_ids(&capture, window);
        assert!(!has(&ids, "ssh-host-keys-arrival"));
        assert_eq!(remove_rows(&ids), 3);
    });
}

#[gpui::test]
fn removing_the_key_of_an_arrival_clears_the_filter_and_returns_the_full_list(
    cx: &mut TestAppContext,
) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
         bastion.example.com\t22\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n\
         omega.internal\t2222\tSHA256:ccccccccccccccccccccccccccccccccccccccccccc\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx))
        });
        window.run_until_parked();
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.reveal_host_keys(Some("bastion.example.com:22".into()), cx)
            })
        });
        window.run_until_parked();
        render(window);

        ring_on(section, window, SshFormField::HostKeyRemove(0));
        press(window, section, "enter");
        window.run_until_parked();
        render(window);

        let content = fixture.content();
        assert!(
            !content.contains("bastion.example.com"),
            "the changed key is removed: {content}"
        );
        assert_eq!(
            with_section(section, window, |section| section.host_key_query.clone()),
            "",
            "the filter clears itself"
        );
        assert!(!with_section(section, window, |section| section
            .host_key_arrival_visible()));
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            2,
            "the full list returns"
        );
        assert_eq!(
            with_section(section, window, |section| section.host_key_count_text()),
            "· 2"
        );
        let typed = window.update(|_, cx| {
            section
                .read(cx)
                .input_host_key_search
                .read(cx)
                .value()
                .to_string()
        });
        assert_eq!(typed, "", "the field empties too");
    });
}

#[gpui::test]
fn existing_removal_feedback_is_unchanged_by_the_filter(cx: &mut TestAppContext) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
         omega.internal\t2222\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx))
        });
        window.run_until_parked();

        // A removal outside any filter keeps behaving as before: the key is
        // gone, the list refreshes and the cursor leaves the dead row.
        ring_on(section, window, SshFormField::HostKeyRemove(0));
        press(window, section, "d");
        window.run_until_parked();

        assert!(!fixture.content().contains("alpha.internal"));
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            1
        );
        assert_eq!(field_of(section, window), SshFormField::TestButton);
        assert_eq!(english("settings.ssh_tunnels.host_keys.remove"), "Remove");
    });
}

#[gpui::test]
fn the_ring_reaching_the_group_scrolls_it_into_view(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.simulate_resize(gpui::size(px(1400.), px(560.)));
        let capture = FrameCapture::observe(window);
        load_keys(section, window, numbered_keys(300));

        let in_view = |window: &mut VisualTestContext| {
            let frame = capture.frame(window);
            let bounds_of = |id: &str| {
                frame
                    .nodes()
                    .find(|(_, node)| node.id() == id)
                    .map(|(_, node)| node.bounds())
                    .unwrap_or_else(|| panic!("the node {id} exists in the frame"))
            };
            let scroll = bounds_of("settings-detail-scroll");
            let header = bounds_of("ssh-host-keys-header");
            header.top() >= scroll.top() - px(1.) && header.bottom() <= scroll.bottom()
        };
        assert!(
            !in_view(window),
            "the group starts below the fold in a short window"
        );

        ring_on(section, window, SshFormField::Passphrase);
        press(window, section, "down");
        render(window);

        assert_eq!(field_of(section, window), SshFormField::HostKeySearch);
        assert!(
            in_view(window),
            "the ring entering the group scrolls its header into view"
        );
    });
}

#[gpui::test]
fn the_search_ring_follows_the_focus_of_its_input(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        load_keys(section, window, three_keys());
        assert!(
            !with_section(section, window, |section| section.host_key_search_focused),
            "nothing has focused the field yet"
        );

        window.update(|window, cx| {
            section.update(cx, |section, cx| {
                section
                    .input_host_key_search
                    .update(cx, |input, cx| input.focus(window, cx));
            })
        });
        render(window);

        assert!(
            with_section(section, window, |section| section.host_key_search_focused),
            "a field focused any way, a click included, shows its ring"
        );
    });
}

#[test]
fn highlight_ranges_are_the_case_insensitive_match_positions() {
    assert_eq!(
        highlight_ranges("db-0001.Example.com:22", "EXAMPLE"),
        vec![8..15]
    );
    assert_eq!(
        highlight_ranges("bastion.example.com:22", "bastion.example.com:22"),
        vec![0..22],
        "host:port as typed"
    );
    assert_eq!(
        highlight_ranges("SHA256:aXa/Xa+xA", "xa"),
        vec![8..10, 11..13, 14..16],
        "every occurrence, none overlapping"
    );
    assert_eq!(highlight_ranges("aaaa", "aa"), vec![0..2, 2..4]);
    assert!(highlight_ranges("alpha", "").is_empty());
    assert!(highlight_ranges("alpha", "zeta").is_empty());
}

#[test]
fn the_count_has_an_accessible_name_per_locale_form() {
    let en = |key: &str| dbflux_i18n::translate_in("en", key);
    assert_eq!(
        host_key_count_aria(en, 1304, 1304, false),
        "1,304 recorded host keys"
    );
    assert_eq!(
        host_key_count_aria(en, 3, 1304, true),
        "3 of 1,304 recorded host keys"
    );
    for locale in ["es", "ko", "pt_BR", "zh_Hans"] {
        let name = host_key_count_aria(|key| dbflux_i18n::translate_in(locale, key), 3, 1304, true);
        assert!(
            !name.is_empty() && !name.contains("recorded host keys"),
            "{locale}: {name}"
        );
    }
}

#[gpui::test]
fn the_count_is_found_by_its_accessible_name(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        load_keys(section, window, three_keys());
        let frame = capture.frame(window);
        assert_eq!(
            dbflux_components::accessibility::accessible_name(&frame, "ssh-host-keys-count"),
            Some("3 recorded host keys".to_string())
        );

        with_section(section, window, |section| {
            section.set_host_key_query("2222".into(), false)
        });
        render(window);
        let frame = capture.frame(window);
        assert_eq!(
            dbflux_components::accessibility::accessible_name(&frame, "ssh-host-keys-count"),
            Some("1 of 3 recorded host keys".to_string())
        );
    });
}

#[gpui::test]
fn matched_text_is_marked_in_host_port_and_fingerprint(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        load_keys(section, window, three_keys());
        with_section(section, window, |section| {
            section.set_host_key_query("OMEGA".into(), false)
        });
        render(window);
        let marks = marked_texts(&capture, window);
        assert_eq!(
            marks,
            vec!["omega".to_string()],
            "host match only: {marks:?}"
        );

        with_section(section, window, |section| {
            section.set_host_key_query("sha256:zz".into(), false)
        });
        render(window);
        let marks = marked_texts(&capture, window);
        assert_eq!(
            marks,
            vec!["SHA256:zz".to_string()],
            "the fingerprint: {marks:?}"
        );

        with_section(section, window, |section| {
            section.set_host_key_query("omega.internal:2222".into(), false)
        });
        render(window);
        let marks = marked_texts(&capture, window);
        assert_eq!(
            marks,
            vec!["omega.internal:2222".to_string()],
            "host:port as typed"
        );

        with_section(section, window, |section| {
            section.set_host_key_query(String::new(), false)
        });
        render(window);
        assert!(
            marked_texts(&capture, window).is_empty(),
            "no query, no marks"
        );
    });
}

fn marked_texts(capture: &FrameCapture, window: &mut VisualTestContext) -> Vec<String> {
    capture
        .frame(window)
        .nodes()
        .filter(|(_, node)| node.id().starts_with("ssh-host-key-mark-"))
        .map(|(_, node)| node.content_text().to_owned())
        .collect()
}

#[test]
fn highlighting_and_filtering_fold_case_the_same_way() {
    for (host, query, matches) in [
        ("ΟΣ", "οσ", true),
        ("ΟΣ", "ος", true),
        ("ΟΣ", "ΟΣ", true),
        ("ος", "οσ", true),
        ("οσ", "ΟΣ", true),
        ("İstanbul", "i", true),
        ("Bastion", "BAS", true),
        ("ΟΣ", "ον", false),
    ] {
        let keys = [key(host, 22, "SHA256:zzzz")];
        let filtered = matching_host_keys(&keys, query) == vec![0];
        let host_marked = !highlight_ranges(&format!("{host}:22"), query).is_empty();
        assert_eq!(filtered, matches, "host {host:?} query {query:?}");
        assert_eq!(filtered, host_marked, "host {host:?} query {query:?}");
    }
}

#[test]
fn highlight_ranges_stay_on_original_character_boundaries() {
    // `İ` lowercases to two characters and `K` (Kelvin) to one byte fewer,
    // so the total byte length survives while every offset shifts.
    let text = "İİK.example:22";
    let ranges = highlight_ranges(text, "i");

    assert!(!ranges.is_empty());
    for range in &ranges {
        assert!(
            text.get(range.clone()).is_some(),
            "{range:?} splits a character"
        );
    }
    assert_eq!(text.get(ranges[0].clone()), Some("İ"));
}

#[gpui::test]
fn down_from_the_search_field_scrolls_the_first_row_into_view(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.simulate_resize(gpui::size(px(1400.), px(900.)));
        let capture = FrameCapture::observe(window);
        load_keys(section, window, numbered_keys(200));
        ring_on(section, window, SshFormField::HostKeyRemove(0));
        for _ in 0..4 {
            press(window, section, "pagedown");
        }
        render(window);

        ring_on(section, window, SshFormField::HostKeySearch);
        with_section(section, window, |section| section.ssh_editing_field = true);
        press(window, section, "down");
        render(window);

        let wanted = host_key_remove_id_for(&numbered_keys(200)[0]);
        let ids = node_ids(&capture, window);
        assert!(
            has(&ids, &wanted),
            "row 0 ({wanted}) is scrolled to: {ids:?}"
        );
    });
}

#[gpui::test]
fn enter_after_down_from_search_removes_the_key_under_the_cursor(cx: &mut TestAppContext) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
         omega.internal\t2222\tSHA256:ccccccccccccccccccccccccccccccccccccccccccc\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx))
        });
        window.run_until_parked();
        ring_on(section, window, SshFormField::HostKeyRemove(0));
        with_section(section, window, |section| {
            section.sync_host_key_cursor_target()
        });

        ring_on(section, window, SshFormField::HostKeySearch);
        with_section(section, window, |section| {
            section.ssh_editing_field = true;
            section.set_host_key_query("omega".into(), false);
        });
        press(window, section, "down");
        press(window, section, "enter");
        window.run_until_parked();

        let content = fixture.content();
        assert!(
            !content.contains("omega.internal"),
            "omega removed: {content}"
        );
        assert!(content.contains("alpha.internal"), "alpha kept: {content}");
    });
}

#[gpui::test]
fn a_finished_removal_keeps_the_filter_of_a_later_arrival(cx: &mut TestAppContext) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
         bastion.example.com\t22\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx))
        });
        window.run_until_parked();
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.reveal_host_keys(Some("bastion.example.com:22".into()), cx)
            })
        });
        window.run_until_parked();
        render(window);

        ring_on(section, window, SshFormField::HostKeyRemove(0));
        press(window, section, "enter");
        // A second changed-key warning arrives while the removal is in flight.
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.reveal_host_keys(Some("alpha.internal:22".into()), cx)
            })
        });
        window.run_until_parked();

        assert_eq!(
            with_section(section, window, |section| section.host_key_query.clone()),
            "alpha.internal:22"
        );
        assert!(with_section(section, window, |section| section
            .host_key_arrival_visible()));
    });
}

#[gpui::test]
fn removing_another_key_that_matches_the_arrival_query_keeps_the_arrival_filter(
    cx: &mut TestAppContext,
) {
    let fixture = HostKeyStoreFixture::new(
        "bastion.example.com\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
         bastion.example.com\t2222\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx))
        });
        window.run_until_parked();
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.reveal_host_keys(Some("bastion.example.com:22".into()), cx)
            })
        });
        window.run_until_parked();
        render(window);
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            2,
            "the substring query keeps both keys"
        );

        ring_on(section, window, SshFormField::HostKeyRemove(1));
        press(window, section, "enter");
        window.run_until_parked();

        let content = fixture.content();
        assert!(
            !content.contains("2222"),
            "the 2222 key is removed: {content}"
        );
        assert_eq!(
            with_section(section, window, |section| section.host_key_query.clone()),
            "bastion.example.com:22"
        );
        assert!(with_section(section, window, |section| {
            section.host_key_arrival_visible()
        }));
    });
}

#[gpui::test]
fn clearing_the_arrival_filter_keeps_the_cursor_row_in_view(cx: &mut TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.simulate_resize(gpui::size(px(1400.), px(900.)));
        let capture = FrameCapture::observe(window);
        load_keys(section, window, numbered_keys(200));
        with_section(section, window, |section| {
            section.set_host_key_query("db-001".into(), true)
        });
        render(window);
        assert_eq!(
            with_section(section, window, |section| section.visible_host_key_count()),
            100
        );

        ring_on(section, window, SshFormField::HostKeyRemove(80));
        with_section(section, window, |section| {
            section.sync_host_key_cursor_target()
        });
        window.update(|_, cx| section.update(cx, |section, cx| section.clear_host_key_filter(cx)));
        render(window);

        let target = with_section(section, window, |section| match section.ssh_form_field {
            SshFormField::HostKeyRemove(index) => index,
            other => panic!("the cursor left the list: {other:?}"),
        });
        assert_eq!(target, 180, "the cursor stays on its key");
        let wanted = host_key_remove_id_for(&numbered_keys(200)[target]);
        let ids = node_ids(&capture, window);
        assert!(
            has(&ids, &wanted),
            "row {target} ({wanted}) is in view after clearing: {ids:?}"
        );
    });
}
