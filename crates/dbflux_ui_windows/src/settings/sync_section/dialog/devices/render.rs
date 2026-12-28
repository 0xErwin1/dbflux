use std::time::{Duration, Instant};

use dbflux_app::sync::worker::Secret;
use dbflux_components::composites::help;
use dbflux_components::controls::{Button, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Chamfer, Icon, Text};
use dbflux_components::tokens::{ChamferCut, ChromeColors, ModalMetrics, Spacing, ui};
use dbflux_ui_base::sync::DeviceSystem;
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;
use gpui_component::input::InputState;

use super::super::FlowDialog;

/// How long a code lives, which the bar of the time left is drawn against.
const CODE_LIFETIME: Duration = Duration::from_secs(600);

/// The groups of the 26 characters of a code, three to a line.
const CODE_GROUPS: [usize; 6] = [4, 4, 5, 4, 4, 5];
const CHECK_GROUPS: [usize; 4] = [4; 4];

fn grouped(text: &str, groups: &[usize]) -> Vec<String> {
    let mut characters = text.chars();

    groups
        .iter()
        .map(|length| characters.by_ref().take(*length).collect())
        .collect()
}

/// A code in its frame. Nothing that reads the window gets it.
fn code_box(
    id: &'static str,
    text: &str,
    groups: &[usize],
    per_line: usize,
    cx: &App,
) -> AnyElement {
    let theme = cx.theme();
    let groups = grouped(text, groups);
    let lines = groups.chunks(per_line).map(|line| {
        div()
            .flex()
            .justify_center()
            .gap(Spacing::MD)
            .children(line.iter().map(|group| {
                // The code role sets its own size and weight.
                Text::code(group.clone())
                    .font_size(ui(if per_line == 3 { 26.0 } else { 19.0 }))
                    .font_weight(FontWeight::BOLD)
            }))
    });

    div()
        .debug_selector(move || id.to_owned())
        .id(id)
        .frame_redacted(true)
        .relative()
        .flex()
        .flex_col()
        .gap(Spacing::XS)
        .py(Spacing::MD)
        .child(
            Chamfer::new(ChamferCut::CONTROL)
                .fill(theme.background)
                .border(theme.border),
        )
        .children(lines)
        .into_any_element()
}

/// The time left of a code, as minutes and seconds.
fn time_left(left: Duration) -> String {
    let seconds = left.as_secs();
    let time = format!("{}:{:02}", seconds / 60, seconds % 60);

    dbflux_i18n::t!("sync.dialog.time_left", time = time)
}

impl FlowDialog {
    fn check_label(&self, key: &str, id: &'static str, different: bool, cx: &App) -> Div {
        let (state, label, text) = if different {
            (
                &self.differ_help,
                if key == "sync.dialog.request_check" {
                    "sync.dialog.request_check_help_label"
                } else {
                    "sync.dialog.new_check_help_label"
                },
                "sync.dialog.differ_help",
            )
        } else {
            (
                &self.check_help,
                "sync.dialog.check_help_label",
                "sync.dialog.check_help",
            )
        };
        let adornment = help(
            id,
            state.clone(),
            dbflux_i18n::t!(label),
            dbflux_i18n::t!(text),
        );

        Self::label(key, Some(adornment.into_any_element()), cx)
    }

    /// The question's two buttons. "They are different" has the keyboard.
    pub(in super::super) fn question_footer(&self, cx: &mut Context<Self>) -> Div {
        let busy = self.is_busy();
        let other = if busy {
            Button::new("sync-cancel", dbflux_i18n::t!("sync.action.close"))
                .focus_handle(&self.cancel_focus)
                .on_click(cx.listener(|this, _, window, cx| this.close(window, cx)))
        } else {
            Button::new("sync-different", dbflux_i18n::t!("sync.dialog.different"))
                .focus_handle(&self.cancel_focus)
                .on_click(cx.listener(|this, _, window, cx| this.answer_codes(false, window, cx)))
        };
        let label = if busy {
            "sync.dialog.adding"
        } else {
            "sync.dialog.match"
        };
        let matches = Button::new("sync-match", dbflux_i18n::t!(label))
            .primary()
            .icon(if busy {
                AppIcon::Loader
            } else {
                AppIcon::Check
            })
            .disabled(busy)
            .on_click(cx.listener(|this, event: &ClickEvent, window, cx| {
                // The second click of a double click on the button that was
                // here before is no answer.
                if event.click_count() <= 1 {
                    this.answer_codes(true, window, cx);
                }
            }));

        div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .child(other)
            .child(matches)
    }

    pub(in super::super) fn join_fields(
        &self,
        server: &Entity<InputState>,
        name: &Entity<InputState>,
        [server_error, name_error]: [Option<String>; 2],
        cx: &App,
    ) -> Vec<AnyElement> {
        let server = Input::new(server)
            .id("sync-server")
            .aria_label(dbflux_i18n::t!("sync.dialog.server"))
            .disabled(self.is_busy())
            .prefix(Icon::new(AppIcon::Server).size(ui(14.0)))
            .error(server_error)
            .ringed_errors()
            .caption_icon(AppIcon::CircleAlert);
        let name = Input::new(name)
            .id("sync-name")
            .aria_label(dbflux_i18n::t!("sync.dialog.device_name"))
            .disabled(self.is_busy())
            .error(name_error)
            .ringed_errors()
            .caption_icon(AppIcon::CircleAlert);

        vec![
            Self::field(Self::label("sync.dialog.server", None, cx), server),
            Self::field(Self::label("sync.dialog.device_name", None, cx), name),
        ]
    }

    pub(in super::super) fn code_field(
        &self,
        code: &Entity<InputState>,
        error: Option<String>,
        cx: &App,
    ) -> AnyElement {
        let input = Input::new(code)
            .id("sync-code-input")
            .aria_label(dbflux_i18n::t!("sync.dialog.code_label"))
            .secret(true)
            .disabled(self.is_busy())
            .error(error)
            .ringed_errors()
            .caption_icon(AppIcon::CircleAlert);

        Self::field(
            Self::label("sync.dialog.code_label", None, cx),
            Self::mono(input, cx),
        )
    }

    pub(in super::super) fn join_code(
        &self,
        code: &Secret,
        check: &Secret,
        deadline: Instant,
        copied: bool,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let left = deadline.saturating_duration_since(cx.background_executor().now());
        let share = (left.as_secs_f32() / CODE_LIFETIME.as_secs_f32()).min(1.0);
        let copy = Button::new("sync-copy-code", dbflux_i18n::t!("sync.dialog.copy_code"))
            .secondary()
            .icon(if copied {
                AppIcon::Check
            } else {
                AppIcon::Copy
            })
            .icon_only()
            .on_click(cx.listener(|this, _, _, cx| this.copy(cx)));
        let theme = cx.theme();
        let muted = theme.muted_foreground;
        let waiting = div()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .child(
                Icon::new(AppIcon::Loader)
                    .size(ui(14.0))
                    .color(ChromeColors::tint(theme)),
            )
            .child(Text::body(dbflux_i18n::t!("sync.dialog.waiting")))
            .child(
                div().flex_1().h(Spacing::XXS).bg(theme.secondary).child(
                    div()
                        .h_full()
                        .w(relative(share))
                        .bg(ChromeColors::tint(theme)),
                ),
            )
            .child(
                div()
                    .debug_selector(|| "sync-time-left".to_owned())
                    .id("sync-time-left")
                    .child(Text::code(time_left(left)).text_color(muted)),
            );

        vec![
            div()
                .flex()
                .items_center()
                .justify_between()
                .child(Self::label("sync.dialog.code_label", None, cx))
                .child(copy)
                .into_any_element(),
            code_box("sync-join-code", code.expose(), &CODE_GROUPS, 3, cx),
            self.check_label("sync.dialog.check_code", "sync-check-help", false, cx)
                .into_any_element(),
            code_box("sync-check-code", check.expose(), &CHECK_GROUPS, 4, cx),
            waiting.into_any_element(),
            Self::warning("sync-code-warning", "sync.dialog.code_secret"),
        ]
    }

    pub(in super::super) fn question(
        &self,
        check: &Secret,
        device: Option<&(String, DeviceSystem)>,
        cx: &App,
    ) -> Vec<AnyElement> {
        let theme = cx.theme();
        let label = if device.is_some() {
            self.check_label("sync.dialog.request_check", "sync-check-help", true, cx)
        } else {
            self.check_label(
                "sync.dialog.new_check_code",
                "sync-new-check-help",
                true,
                cx,
            )
        };
        let table = device.map(|(name, system)| {
            let system = match system {
                DeviceSystem::Linux => "Linux".to_owned(),
                DeviceSystem::Macos => "macOS".to_owned(),
                DeviceSystem::Windows => "Windows".to_owned(),
                DeviceSystem::Other => dbflux_i18n::t!("sync.dialog.system_other"),
            };
            let row = |key: &str, value: String| {
                div()
                    .flex()
                    .px(Spacing::MD)
                    .py(Spacing::SM)
                    .border_b_1()
                    .border_color(theme.table_row_border)
                    .child(
                        div()
                            .w(ui(140.0))
                            .child(Text::body(dbflux_i18n::t!(key)).muted_foreground()),
                    )
                    .child(Text::body(value))
            };

            div()
                .relative()
                .flex()
                .flex_col()
                .child(Chamfer::new(ChamferCut::CONTROL).border(theme.border))
                .child(row("sync.dialog.name_row", name.clone()))
                .child(row("sync.dialog.system_row", system))
                .into_any_element()
        });
        let line = if device.is_some() {
            "sync.dialog.gets_all"
        } else {
            "sync.dialog.compare_hint"
        };

        table
            .into_iter()
            .chain([
                label.into_any_element(),
                code_box("sync-check-code", check.expose(), &CHECK_GROUPS, 4, cx),
                Text::body(dbflux_i18n::t!(line)).into_any_element(),
            ])
            .collect()
    }

    pub(in super::super) fn added(&self, check: &Secret, cx: &App) -> Vec<AnyElement> {
        vec![
            self.check_label("sync.dialog.added_check", "sync-new-check-help", true, cx)
                .into_any_element(),
            code_box("sync-check-code", check.expose(), &CHECK_GROUPS, 4, cx),
        ]
    }
}
