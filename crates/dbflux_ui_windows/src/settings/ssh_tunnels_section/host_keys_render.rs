//! The recorded-host-keys group: header with the count, the search field, the
//! virtualized list in its own scroll area, the key hints, and the states
//! (no keys, no match, arrival from the Connection Manager). Drawn from the
//! approved artboards `design/redesign-islands-ssh-host-key-*/06` and `07`.

use super::*;
use crate::settings::ssh_tunnels::host_key_filter::highlight_ranges;
use dbflux_components::primitives::{Chamfer, ChamferRing, Kbd};
use dbflux_components::tokens::{ChamferCut, ChromeColors, Fields};
use gpui_component::scroll::ScrollableElement;
use std::ops::Range;

/// One row of the list: host:port over its fingerprint, and Remove. Fixed so
/// the list can be virtualized and sized in rows.
const HOST_KEY_ROW_HEIGHT: Rems = ui(51.0);

/// The list never shrinks below this many rows, however short the window.
const HOST_KEY_MIN_ROWS: usize = 5;

/// Rows shown before the page has been measured.
const HOST_KEY_DEFAULT_ROWS: usize = 10;

/// What sits in the detail pane around the list while the group header is at
/// the top of the view: header, hint, search field, key hints and padding.
const HOST_KEY_CHROME_HEIGHT: Rems = ui(200.0);

/// The arrival note above the list.
const HOST_KEY_ARRIVAL_HEIGHT: Rems = ui(60.0);

impl SshTunnelsSection {
    /// The recorded-host-keys group. Removing a key is the recovery path
    /// after a rebuilt host: the next connection refuses the host until a
    /// new key is trusted again.
    pub(super) fn render_host_keys_group(&self, cx: &mut Context<Self>) -> Stateful<Div> {
        let bounds = self.ssh_host_keys_group_bounds.clone();
        let total = self.ssh_host_keys.len();
        let mut group = div()
            .id("ssh-host-keys-group")
            .relative()
            .flex()
            .flex_col()
            .mt(FormMetrics::ROW_GAP)
            .child(
                canvas(move |measured, _, _| bounds.set(measured), |_, _, _, _| {})
                    .absolute()
                    .top_0()
                    .left_0()
                    .size_full(),
            )
            .child(
                div()
                    .id("ssh-host-keys-header")
                    .child(self.render_host_keys_header(cx)),
            )
            .child(
                div().pt(Spacing::XS).pb(Spacing::XS).child(
                    Text::caption(dbflux_i18n::t!("settings.ssh_tunnels.host_keys.hint"))
                        .muted_foreground(),
                ),
            );

        if let Some(error) = self.ssh_host_keys_error.clone() {
            group = group.child(
                Text::caption(dbflux_i18n::t!(
                    "settings.ssh_tunnels.host_keys.load_failed",
                    error = error
                ))
                .danger(),
            );
        }

        if total == 0 {
            return group.child(layout::master_list_empty(dbflux_i18n::t!(
                "settings.ssh_tunnels.host_keys.empty"
            )));
        }

        group = group.child(self.render_host_key_search(cx));
        if self.host_key_arrival_visible() {
            group = group.child(self.render_host_key_arrival(cx));
        }

        if self.visible_host_key_count() == 0 {
            group.child(self.render_host_key_no_match(cx))
        } else {
            group
                .child(self.render_host_key_list(cx))
                .child(Self::render_host_key_footer())
        }
    }

    /// The group title with the count: `· 1,284`, or `· 3 of 1,284` while a
    /// query filters.
    fn render_host_keys_header(&self, cx: &mut Context<Self>) -> Div {
        let header = dbflux_components::composites::section_header(
            dbflux_i18n::t!("settings.ssh_tunnels.host_keys.title"),
            Some(AppIcon::FingerprintPattern.into()),
            cx,
        );

        if self.ssh_host_keys.is_empty() {
            return header;
        }

        header.child(
            div()
                .id("ssh-host-keys-count")
                .role(Role::Label)
                .aria_label(self.host_key_count_aria_text())
                .child(Text::code(self.host_key_count_text())),
        )
    }

    /// The search field, built like the Settings sidebar search: a chamfered
    /// field with the search icon and the frameless input, plus the clear
    /// button and the Esc keycap while a query is typed.
    fn render_host_key_search(&self, cx: &mut Context<Self>) -> Stateful<Div> {
        let theme = cx.theme();
        let focused = self.host_key_search_focused
            || (self.content_focused
                && self.ssh_focus == SshFocus::Form
                && self.ssh_form_field == SshFormField::HostKeySearch);
        let has_query = !self.host_key_query.is_empty();

        let mut shape = Chamfer::new(ChamferCut::CONTROL)
            .fill(theme.background)
            .border(theme.border);
        if focused {
            shape = shape.ring(ChamferRing::focus(ChromeColors::tint(theme)));
        }

        div()
            .id("ssh-host-keys-search")
            .relative()
            .flex()
            .items_center()
            .gap(Fields::GAP)
            .h(Fields::HEIGHT)
            .px(Fields::PADDING_X)
            .mt(Spacing::XXS)
            .mb(Spacing::SM)
            .text_size(Fields::TEXT)
            .child(shape)
            .child(
                Icon::new(AppIcon::Search)
                    .size(SettingsMetrics::NAV_SEARCH_ICON)
                    .color(theme.muted_foreground),
            )
            .child(
                div().flex_1().min_w_0().child(
                    Input::new(&self.input_host_key_search)
                        .id("ssh-host-keys-search-input")
                        .aria_label(dbflux_i18n::t!(
                            "settings.ssh_tunnels.host_keys.search_aria"
                        ))
                        .small()
                        .appearance(false),
                ),
            )
            .when(has_query, |field| {
                field
                    .child(
                        Button::new(
                            "ssh-host-keys-clear-filter",
                            dbflux_i18n::t!("settings.ssh_tunnels.host_keys.clear_filter"),
                        )
                        .ghost()
                        .inline()
                        .icon(AppIcon::X)
                        .icon_only()
                        .tab_stop(false)
                        .on_click(cx.listener(|this, _, _, cx| this.clear_host_key_filter(cx))),
                    )
                    .child(Kbd::new("Esc"))
            })
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, window, cx| {
                    this.select_field(SshFormField::HostKeySearch, window, cx);
                }),
            )
    }

    /// The note of an arrival from the Connection Manager's Open Settings.
    fn render_host_key_arrival(&self, cx: &mut Context<Self>) -> Stateful<Div> {
        let tint = ChromeColors::tint(cx.theme());

        div()
            .id("ssh-host-keys-arrival")
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .mb(Spacing::SM)
            .px(Spacing::MD)
            .py(Spacing::SM)
            .bg(tint.opacity(0.07))
            .border_l_2()
            .border_color(tint)
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .child(Text::caption(dbflux_i18n::t!(
                        "settings.ssh_tunnels.host_keys.arrived_hint"
                    ))),
            )
            .child(self.render_clear_filter_button("ssh-host-keys-arrival-clear", cx))
    }

    /// The state of a query no recorded key matches.
    fn render_host_key_no_match(&self, cx: &mut Context<Self>) -> Stateful<Div> {
        let theme = cx.theme();

        div()
            .id("ssh-host-keys-no-match")
            .flex()
            .flex_col()
            .items_start()
            .gap(Spacing::SM)
            .p(Spacing::MD)
            .bg(theme.background)
            .border_1()
            .border_color(theme.border)
            .child(Text::body(dbflux_i18n::t!(
                "settings.ssh_tunnels.host_keys.no_match",
                query = self.host_key_query
            )))
            .child(
                Text::caption(dbflux_i18n::t!(
                    "settings.ssh_tunnels.host_keys.no_match_hint"
                ))
                .muted_foreground(),
            )
            .child(self.render_clear_filter_button("ssh-host-keys-no-match-clear", cx))
    }

    fn render_clear_filter_button(&self, id: &'static str, cx: &mut Context<Self>) -> Button {
        Button::new(
            id,
            dbflux_i18n::t!("settings.ssh_tunnels.host_keys.clear_filter"),
        )
        .secondary()
        .inline()
        .icon(AppIcon::X)
        .on_click(cx.listener(|this, _, _, cx| this.clear_host_key_filter(cx)))
    }

    /// The list in its own scroll area. It takes the height the page has
    /// left, so a taller window shows more rows, and builds only the rows in
    /// view however many keys are recorded.
    fn render_host_key_list(&self, cx: &mut Context<Self>) -> Stateful<Div> {
        let count = self.visible_host_key_count();
        let row_height = dbflux_components::fonts::ui_px(cx, HOST_KEY_ROW_HEIGHT);
        let height = self.host_key_list_height(count, row_height, cx);
        let page_rows = ((height / row_height).floor() as usize).max(1);
        self.host_key_page_rows.set(page_rows);

        let theme = cx.theme();
        let (background, border) = (theme.background, theme.border);

        div()
            .id("ssh-host-keys-list")
            .relative()
            .h(height)
            .bg(background)
            .border_1()
            .border_color(border)
            .child(
                uniform_list(
                    "ssh-host-keys-rows",
                    count,
                    cx.processor(|this, range: Range<usize>, _window, cx| {
                        range
                            .filter_map(|index| {
                                let key = this.visible_host_key(index)?;
                                Some(this.render_host_key_row(index, key, cx))
                            })
                            .collect::<Vec<_>>()
                    }),
                )
                .track_scroll(&self.host_key_list_scroll)
                .size_full(),
            )
            .vertical_scrollbar(&self.host_key_list_scroll)
    }

    /// Height of the list: the whole rows the detail pane leaves under the
    /// group header, never more than the keys need and never less than a few
    /// rows.
    fn host_key_list_height(&self, count: usize, row_height: Pixels, cx: &App) -> Pixels {
        let needed = row_height * count as f32;
        let viewport = self.ssh_form_scroll.bounds().size.height;
        if viewport <= px(0.) {
            return needed.min(row_height * HOST_KEY_DEFAULT_ROWS as f32);
        }

        let mut reserved = dbflux_components::fonts::ui_px(cx, HOST_KEY_CHROME_HEIGHT);
        if self.host_key_arrival_visible() {
            reserved += dbflux_components::fonts::ui_px(cx, HOST_KEY_ARRIVAL_HEIGHT);
        }

        // Whole rows only, so the list never ends on a half-drawn one.
        let fitting_rows = ((viewport - reserved) / row_height).floor();
        let rows = fitting_rows.max(HOST_KEY_MIN_ROWS as f32);
        needed.min(row_height * rows)
    }

    /// Under the list: how it is sorted, and the keys that work it.
    fn render_host_key_footer() -> Stateful<Div> {
        let hint = |keys: &'static str, label: String| {
            div()
                .flex()
                .items_center()
                .gap(Spacing::XS)
                .child(Kbd::new(keys))
                .child(Text::caption(label).muted_foreground())
        };

        div()
            .id("ssh-host-keys-footer")
            .flex()
            .items_center()
            .justify_between()
            .gap(Spacing::MD)
            .pt(Spacing::SM)
            .child(
                Text::caption(dbflux_i18n::t!("settings.ssh_tunnels.host_keys.sorted"))
                    .muted_foreground(),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::MD)
                    .child(hint(
                        "↑ ↓",
                        dbflux_i18n::t!("settings.ssh_tunnels.host_keys.hint_move"),
                    ))
                    .child(hint(
                        "PgUp PgDn",
                        dbflux_i18n::t!("settings.ssh_tunnels.host_keys.hint_jump"),
                    ))
                    .child(hint(
                        "Enter",
                        dbflux_i18n::t!("settings.ssh_tunnels.host_keys.hint_remove"),
                    )),
            )
    }

    /// `text` with the substrings the query matches in the tint and bold, as
    /// the command palette marks its matches. Each part keeps the role's
    /// font, so the text reads the same unmarked.
    fn marked_text(
        &self,
        row: usize,
        part: &'static str,
        role: fn(SharedString) -> Text,
        text: &str,
        cx: &App,
    ) -> Div {
        let tint = ChromeColors::tint(cx.theme());
        let ranges = highlight_ranges(text, &self.host_key_query);
        let mut line = div().flex().min_w_0().overflow_hidden().whitespace_nowrap();
        let mut cursor = 0;

        for (number, range) in ranges.into_iter().enumerate() {
            if let Some(before) = text
                .get(cursor..range.start)
                .filter(|part| !part.is_empty())
            {
                line = line.child(role(SharedString::from(before.to_string())));
            }
            if let Some(matched) = text.get(range.clone()) {
                line = line.child(
                    div()
                        .id(SharedString::from(format!(
                            "ssh-host-key-mark-{row}-{part}-{number}"
                        )))
                        .child(
                            role(SharedString::from(matched.to_string()))
                                .color(tint)
                                .font_weight(gpui::FontWeight::BOLD),
                        ),
                );
            }
            cursor = range.end;
        }
        if let Some(rest) = text.get(cursor..).filter(|part| !part.is_empty()) {
            line = line.child(role(SharedString::from(rest.to_string())));
        }

        line
    }

    /// One recorded host key: the host:port, its fingerprint, and Remove.
    pub(super) fn render_host_key_row(
        &self,
        index: usize,
        key: &RecordedHostKey,
        cx: &mut Context<Self>,
    ) -> Div {
        let host_port = format!("{}:{}", key.host, key.port);
        let row_id = host_key_remove_id(&key.host, key.port);
        let host = key.host.clone();
        let port = key.port;

        layout::cursor_ring(
            self.is_cursor_on(SshFormField::HostKeyRemove(index)),
            div()
                .flex()
                .items_center()
                .gap(Spacing::SM)
                .min_w_0()
                .h(HOST_KEY_ROW_HEIGHT)
                .px(Spacing::SM)
                .border_b_1()
                .border_color(cx.theme().border)
                .child(
                    Icon::new(AppIcon::Lock)
                        .size(ui(14.0))
                        .color(cx.theme().muted_foreground),
                )
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap(Spacing::XXS)
                        .min_w_0()
                        .flex_1()
                        .child(self.marked_text(index, "host", Text::code, &host_port, cx))
                        .child(self.marked_text(
                            index,
                            "fingerprint",
                            Text::key_hint,
                            &key.fingerprint,
                            cx,
                        )),
                )
                .child(
                    Button::new(
                        row_id,
                        dbflux_i18n::t!("settings.ssh_tunnels.host_keys.remove"),
                    )
                    .danger()
                    .inline()
                    .icon(AppIcon::Delete)
                    .aria_label(dbflux_i18n::t!(
                        "settings.ssh_tunnels.host_keys.remove_aria",
                        host = host_port
                    ))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.ssh_form_field = SshFormField::HostKeyRemove(index);
                        this.ssh_host_key_target = Some((host.clone(), port));
                        this.remove_ssh_host_key(&host, port, cx);
                    })),
                ),
            cx,
        )
        .h(HOST_KEY_ROW_HEIGHT)
    }
}

/// The stable element id of a recorded host key's Remove button. The host
/// is escaped to `[a-z0-9-]` — alphanumerics and hyphens pass through, every
/// other byte becomes `__` plus two hex digits — so distinct `(host, port)`
/// pairs can never collide: `a.b:22` and `a-b:22` produce different ids
/// where a plain dash replacement would give both `a-b-22` (a duplicate
/// node id is silently dropped from the accessibility tree).
fn host_key_remove_id(host: &str, port: u16) -> SharedString {
    let mut id = String::with_capacity(host.len() + 32);
    id.push_str("ssh-host-key-remove-");
    for byte in host.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'-' {
            id.push(byte as char);
        } else {
            id.push_str(&format!("__{:02x}", byte));
        }
    }
    id.push('-');
    id.push_str(&port.to_string());
    SharedString::from(id)
}
