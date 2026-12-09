use dbflux_components::composites::section_header;
use dbflux_components::controls::Button;
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{
    Badge, BadgeTone, BannerBlock, BannerVariant, Icon as AppIconElement, Text,
};
use dbflux_components::semantic::BannerColors;
use dbflux_components::tokens::{ChromeColors, Heights, Spacing, ui};
use dbflux_core::{
    CheckOutcome, CheckResult, DiagnosticGroup, DiagnosticReport, DiagnosticStep,
    DiagnosticVerdict, OutcomeCounts, ReportText,
};
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use super::text::{UiReportText, format_duration};
use super::{DiagnosticsPhase, FinishedDiagnostics, RunningDiagnostics};

use super::super::{ConnectionManagerWindow, EditState, FormFocus};

/// What one row shows: a result, the step running now, or a step still waiting.
enum RowState<'a> {
    Result(&'a CheckResult),
    Running,
    Pending,
}

/// The tone a chip and an icon take for an outcome.
fn outcome_tone(outcome: CheckOutcome) -> BadgeTone {
    match outcome {
        CheckOutcome::Passed => BadgeTone::Success,
        CheckOutcome::Warning => BadgeTone::Warning,
        CheckOutcome::Limited => BadgeTone::Info,
        CheckOutcome::Failed => BadgeTone::Danger,
        CheckOutcome::NotSupported | CheckOutcome::Skipped => BadgeTone::Neutral,
    }
}

fn outcome_icon(outcome: CheckOutcome) -> AppIcon {
    match outcome {
        CheckOutcome::Passed => AppIcon::CircleCheck,
        CheckOutcome::Warning => AppIcon::TriangleAlert,
        CheckOutcome::Limited => AppIcon::Info,
        CheckOutcome::Failed => AppIcon::CircleX,
        CheckOutcome::NotSupported | CheckOutcome::Skipped => AppIcon::Minus,
    }
}

fn outcome_color(outcome: CheckOutcome, muted: Hsla, banners: &BannerColors) -> Hsla {
    match outcome {
        CheckOutcome::Passed => banners.success_fg,
        CheckOutcome::Warning => banners.warning_fg,
        CheckOutcome::Limited => banners.info_fg,
        CheckOutcome::Failed => banners.error_fg,
        CheckOutcome::NotSupported | CheckOutcome::Skipped => muted,
    }
}

fn counts_of(results: &[CheckResult]) -> OutcomeCounts {
    let mut counts = OutcomeCounts::default();

    for result in results {
        match result.outcome {
            CheckOutcome::Passed => counts.passed += 1,
            CheckOutcome::Warning => counts.warning += 1,
            CheckOutcome::Limited => counts.limited += 1,
            CheckOutcome::Failed => counts.failed += 1,
            CheckOutcome::NotSupported => counts.not_supported += 1,
            CheckOutcome::Skipped => counts.skipped += 1,
        }
    }

    counts
}

/// The duration a row shows.
///
/// A step that did not run, or that the driver does not support, took no time
/// worth showing.
pub(super) fn row_duration(result: &CheckResult) -> String {
    if matches!(
        result.outcome,
        CheckOutcome::Skipped | CheckOutcome::NotSupported
    ) {
        return String::new();
    }

    result.duration.map(format_duration).unwrap_or_default()
}

/// The counts the running banner shows: what passed or needs attention. Steps
/// that were skipped or are not supported are not progress, and the rest are
/// the pending chip.
pub(super) fn running_counts(finished: &[CheckResult]) -> OutcomeCounts {
    OutcomeCounts {
        skipped: 0,
        not_supported: 0,
        ..counts_of(finished)
    }
}

/// The count chips under the summary: only the outcomes that occurred.
fn count_chips(counts: OutcomeCounts, pending: usize) -> Vec<Badge> {
    let chip = |key_count: usize, label: String, tone: BadgeTone| {
        (key_count > 0).then(|| Badge::new(label, tone))
    };

    [
        chip(
            counts.passed,
            dbflux_i18n::t!("connection_diagnostics.count.passed", count = counts.passed),
            BadgeTone::Success,
        ),
        chip(
            counts.warning,
            dbflux_i18n::t!(
                "connection_diagnostics.count.warning",
                count = counts.warning
            ),
            BadgeTone::Warning,
        ),
        chip(
            counts.limited,
            dbflux_i18n::t!(
                "connection_diagnostics.count.limited",
                count = counts.limited
            ),
            BadgeTone::Info,
        ),
        chip(
            counts.failed,
            dbflux_i18n::t!("connection_diagnostics.count.failed", count = counts.failed),
            BadgeTone::Danger,
        ),
        chip(
            counts.not_supported,
            dbflux_i18n::t!(
                "connection_diagnostics.count.not_supported",
                count = counts.not_supported
            ),
            BadgeTone::Neutral,
        ),
        chip(
            counts.skipped,
            dbflux_i18n::t!(
                "connection_diagnostics.count.skipped",
                count = counts.skipped
            ),
            BadgeTone::Neutral,
        ),
        chip(
            pending,
            dbflux_i18n::t!("connection_diagnostics.count.pending", count = pending),
            BadgeTone::Neutral,
        ),
    ]
    .into_iter()
    .flatten()
    .collect()
}

fn degraded_title(count: usize) -> String {
    if count == 1 {
        dbflux_i18n::t!("connection_diagnostics.title.degraded.one")
    } else {
        dbflux_i18n::t!("connection_diagnostics.title.degraded.many", count = count)
    }
}

fn unsupported_note(count: usize) -> String {
    if count == 1 {
        dbflux_i18n::t!("connection_diagnostics.subtitle.unsupported.one")
    } else {
        dbflux_i18n::t!(
            "connection_diagnostics.subtitle.unsupported.many",
            count = count
        )
    }
}

fn finished_title(finished: &FinishedDiagnostics) -> String {
    let report = &finished.report;

    match (report.verdict(), report.failing_step()) {
        (DiagnosticVerdict::Failed, Some(failing)) => dbflux_i18n::t!(
            "connection_diagnostics.title.failed",
            step = UiReportText.step_name(failing.step),
            number = failing.step.number()
        ),
        _ if finished.stopped => dbflux_i18n::t!("connection_diagnostics.title.stopped"),
        (DiagnosticVerdict::Degraded, _) => {
            let counts = report.counts();
            degraded_title(counts.warning + counts.limited)
        }
        _ => dbflux_i18n::t!("connection_diagnostics.title.passed"),
    }
}

fn finished_subtitle(report: &DiagnosticReport) -> String {
    let counts = report.counts();
    let closing = if counts.not_supported > 0 {
        unsupported_note(counts.not_supported)
    } else {
        dbflux_i18n::t!("connection_diagnostics.subtitle.read_only")
    };

    [
        report.profile_name.clone(),
        report.driver_name.clone(),
        format_duration(report.total_duration),
        closing,
    ]
    .join(" · ")
}

impl ConnectionManagerWindow {
    pub(in super::super) fn render_diagnostics_tab(
        &mut self,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let focusable = self.edit_state == EditState::Navigating;
        let focus = self.form_focus;
        let focused = move |stop: FormFocus| focusable && focus == stop;
        let banners = BannerColors::for_current(cx);
        let show_go_to_auth = self.diagnostics.authentication_failed();

        let (summary, states, footnote) = match &self.diagnostics.phase {
            DiagnosticsPhase::Idle => {
                return vec![
                    div()
                        .id("diag-idle")
                        .py(Spacing::MD)
                        .child(
                            BannerBlock::new(
                                BannerVariant::Info,
                                dbflux_i18n::t!("connection_diagnostics.idle.title"),
                            )
                            .with_body(dbflux_i18n::t!("connection_diagnostics.idle.body")),
                        )
                        .into_any_element(),
                ];
            }
            DiagnosticsPhase::Running(running) => (
                self.render_running_summary(running, focused(FormFocus::DiagStop), &banners, cx),
                running_states(running),
                false,
            ),
            DiagnosticsPhase::Finished(finished) => (
                self.render_finished_summary(
                    finished,
                    focused(FormFocus::DiagCopy),
                    focused(FormFocus::DiagRunAgain),
                    &banners,
                    cx,
                ),
                finished_states(&finished.report),
                finished.report.counts().not_supported + finished.report.counts().skipped > 0,
            ),
        };

        let mut elements = vec![summary];

        for group in [DiagnosticGroup::ReachServer, DiagnosticGroup::UseDatabase] {
            let title = match group {
                DiagnosticGroup::ReachServer => {
                    dbflux_i18n::t!("connection_diagnostics.group.reach_server")
                }
                DiagnosticGroup::UseDatabase => {
                    dbflux_i18n::t!("connection_diagnostics.group.use_database")
                }
            };

            let rows = states
                .iter()
                .filter(|(step, _)| step.group() == group)
                .map(|(step, state)| {
                    self.render_diagnostic_row(
                        *step,
                        state,
                        show_go_to_auth,
                        focused(FormFocus::DiagGoToAuth),
                        &banners,
                        cx,
                    )
                })
                .collect::<Vec<_>>();

            elements.push(
                div()
                    .flex()
                    .flex_col()
                    .child(section_header(title, None, cx))
                    .children(rows)
                    .into_any_element(),
            );
        }

        if footnote {
            elements.push(
                div()
                    .id("diag-footnote")
                    .mt(Spacing::MD)
                    .child(
                        Text::caption(dbflux_i18n::t!("connection_diagnostics.footnote"))
                            .muted_foreground(),
                    )
                    .into_any_element(),
            );
        }

        elements
    }

    fn render_running_summary(
        &self,
        running: &RunningDiagnostics,
        stop_focused: bool,
        banners: &BannerColors,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let counts = running_counts(&running.finished);
        let pending = DiagnosticStep::ALL
            .len()
            .saturating_sub(running.finished.len() + usize::from(running.current.is_some()));

        let banner = BannerBlock::new(
            BannerVariant::Info,
            dbflux_i18n::t!(
                "connection_diagnostics.title.running",
                name = running.profile_name.as_str()
            ),
        )
        .with_icon(
            AppIconElement::new(AppIcon::Loader)
                .size(Heights::ICON_SM)
                .color(banners.info_fg),
        )
        .with_body(dbflux_i18n::t!(
            "connection_diagnostics.subtitle.running",
            number = running.step_number()
        ))
        .with_actions(
            Button::new(
                "diag-stop",
                dbflux_i18n::t!("connection_diagnostics.action.stop"),
            )
            .secondary()
            .icon(AppIcon::X)
            .focused(stop_focused)
            .on_click(cx.listener(|this, _, _, cx| this.stop_diagnostics(cx))),
        );

        summary_block(banner, count_chips(counts, pending))
    }

    fn render_finished_summary(
        &self,
        finished: &FinishedDiagnostics,
        copy_focused: bool,
        run_again_focused: bool,
        banners: &BannerColors,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let report = &finished.report;
        let (variant, icon, color) = match report.verdict() {
            DiagnosticVerdict::Degraded | DiagnosticVerdict::Passed if finished.stopped => {
                (BannerVariant::Info, AppIcon::Info, banners.info_fg)
            }
            DiagnosticVerdict::Failed => {
                (BannerVariant::Danger, AppIcon::CircleX, banners.error_fg)
            }
            DiagnosticVerdict::Degraded => (
                BannerVariant::Warning,
                AppIcon::TriangleAlert,
                banners.warning_fg,
            ),
            DiagnosticVerdict::Passed => (
                BannerVariant::Success,
                AppIcon::CircleCheck,
                banners.success_fg,
            ),
        };

        let banner = BannerBlock::new(variant, finished_title(finished))
            .with_icon(
                AppIconElement::new(icon)
                    .size(Heights::ICON_SM)
                    .color(color),
            )
            .with_body(finished_subtitle(report))
            .with_actions(
                div()
                    .flex()
                    .gap(Spacing::SM)
                    .child(
                        Button::new(
                            "diag-copy-markdown",
                            dbflux_i18n::t!("connection_diagnostics.action.copy_markdown"),
                        )
                        .secondary()
                        .icon(AppIcon::Copy)
                        .focused(copy_focused)
                        .on_click(cx.listener(|this, _, _, cx| this.copy_diagnostics_markdown(cx))),
                    )
                    .child(
                        Button::new(
                            "diag-run-again",
                            dbflux_i18n::t!("connection_diagnostics.action.run_again"),
                        )
                        .secondary()
                        .icon(AppIcon::RefreshCcw)
                        .focused(run_again_focused)
                        .on_click(
                            cx.listener(|this, _, window, cx| this.start_diagnostics(window, cx)),
                        ),
                    ),
            );

        summary_block(banner, count_chips(report.counts(), 0))
    }

    fn render_diagnostic_row(
        &self,
        step: DiagnosticStep,
        state: &RowState<'_>,
        show_go_to_auth: bool,
        go_to_auth_focused: bool,
        banners: &BannerColors,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let muted = theme.muted_foreground;
        let strong = ChromeColors::strong(theme);
        let body = theme.foreground;
        let text = UiReportText;

        let (icon, icon_color, summary, summary_color, chip, duration, tint) = match state {
            RowState::Result(result) => {
                let tint = (result.outcome == CheckOutcome::Failed).then_some(banners.error_bg);
                let summary_color = match result.outcome {
                    CheckOutcome::Failed => strong,
                    CheckOutcome::Skipped | CheckOutcome::NotSupported => muted,
                    _ => body,
                };
                let chip = (!matches!(result.outcome, CheckOutcome::Passed)).then(|| {
                    Badge::new(
                        text.outcome_label(result.outcome),
                        outcome_tone(result.outcome),
                    )
                });

                (
                    outcome_icon(result.outcome),
                    outcome_color(result.outcome, muted, banners),
                    text.summary(&result.summary),
                    summary_color,
                    chip,
                    row_duration(result),
                    tint,
                )
            }
            RowState::Running => (
                AppIcon::Loader,
                ChromeColors::tint(theme),
                dbflux_i18n::t!("connection_diagnostics.row.running"),
                body,
                None,
                String::new(),
                None,
            ),
            RowState::Pending => (
                AppIcon::Clock,
                muted,
                String::new(),
                muted,
                None,
                String::new(),
                None,
            ),
        };

        let name_color = if matches!(state, RowState::Pending) {
            muted
        } else {
            strong
        };
        let number = step.number();

        let row = div()
            .id(SharedString::from(format!("diag-row-{number}")))
            .role(Role::Row)
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .min_h(ui(31.0))
            .px(Spacing::MD)
            .when_some(tint, |row, tint| row.bg(tint))
            .child(
                div()
                    .w(ui(22.0))
                    .flex()
                    .justify_end()
                    .child(Text::code(number.to_string()).color(muted)),
            )
            .child(
                div().w(ui(22.0)).flex().child(
                    AppIconElement::new(icon)
                        .size(Heights::ICON_SM)
                        .color(icon_color),
                ),
            )
            .child(
                div().w(ui(170.0)).flex_shrink_0().child(
                    Text::body(text.step_name(step))
                        .color(name_color)
                        .font_weight(FontWeight::BOLD),
                ),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .child(Text::body(summary).color(summary_color)),
            )
            .when_some(chip, |row, chip| row.child(chip))
            .child(
                div()
                    .w(ui(64.0))
                    .flex()
                    .justify_end()
                    .child(Text::code(duration).color(muted)),
            );

        let detail = match state {
            RowState::Result(result)
                if matches!(
                    result.outcome,
                    CheckOutcome::Failed | CheckOutcome::Warning | CheckOutcome::Limited
                ) && (!result.details.is_empty() || result.suggested_fix.is_some()) =>
            {
                Some(self.render_diagnostic_detail(
                    result,
                    show_go_to_auth && result.step == DiagnosticStep::Authentication,
                    go_to_auth_focused,
                    banners,
                    cx,
                ))
            }
            _ => None,
        };

        div()
            .flex()
            .flex_col()
            .child(row)
            .when_some(detail, |group, detail| group.child(detail))
            .into_any_element()
    }

    fn render_diagnostic_detail(
        &self,
        result: &CheckResult,
        show_go_to_auth: bool,
        go_to_auth_focused: bool,
        banners: &BannerColors,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let edge = match result.outcome {
            CheckOutcome::Failed => banners.error_fg,
            CheckOutcome::Warning => banners.warning_fg,
            _ => banners.info_fg,
        };
        let strong = ChromeColors::strong(theme);
        let body = theme.foreground;
        let fix_title = if result.outcome == CheckOutcome::Limited {
            dbflux_i18n::t!("connection_diagnostics.detail.not_a_failure")
        } else {
            UiReportText.label(dbflux_core::ReportLabel::SuggestedFix)
        };

        div()
            .id(SharedString::from(format!(
                "diag-detail-{}",
                result.step.number()
            )))
            .flex()
            .flex_col()
            .gap(Spacing::SM)
            .mb(Spacing::XXS)
            .ml(ui(60.0))
            .px(Spacing::MD)
            .py(Spacing::MD)
            .bg(theme.background)
            .border_l(px(3.0))
            .border_color(edge)
            .when(!result.details.is_empty(), |block| {
                block.child(
                    div().flex().flex_col().children(
                        result
                            .details
                            .iter()
                            .map(|line| Text::code(line.clone()).color(body)),
                    ),
                )
            })
            .when_some(result.suggested_fix, |block, fix| {
                block.child(
                    div()
                        .flex()
                        .items_start()
                        .gap(Spacing::SM)
                        .child(
                            AppIconElement::new(AppIcon::Info)
                                .size(Heights::ICON_SM)
                                .color(edge),
                        )
                        .child(
                            div()
                                .flex()
                                .flex_col()
                                .gap(Spacing::XS)
                                .child(Text::body(fix_title).color(strong))
                                .child(Text::body(UiReportText.suggested_fix(fix)).color(body)),
                        ),
                )
            })
            .when(show_go_to_auth, |block| {
                block.child(
                    div().flex().child(
                        Button::new(
                            "diag-go-to-auth",
                            dbflux_i18n::t!("connection_diagnostics.action.go_to_authentication"),
                        )
                        .secondary()
                        .icon(AppIcon::KeyRound)
                        .focused(go_to_auth_focused)
                        .on_click(cx.listener(|this, _, _, cx| this.go_to_authentication(cx))),
                    ),
                )
            })
            .into_any_element()
    }
}

/// The summary banner with its count chips under it.
fn summary_block(banner: BannerBlock, chips: Vec<Badge>) -> AnyElement {
    div()
        .id("diag-summary")
        .flex()
        .flex_col()
        .gap(Spacing::XXS)
        .pt(Spacing::MD)
        .child(banner)
        .when(!chips.is_empty(), |block| {
            block.child(
                div()
                    .id("diag-counts")
                    .flex()
                    .gap(Spacing::XXS)
                    .children(chips),
            )
        })
        .into_any_element()
}

fn running_states(running: &RunningDiagnostics) -> Vec<(DiagnosticStep, RowState<'_>)> {
    DiagnosticStep::ALL
        .iter()
        .map(|step| {
            let state = running
                .finished
                .iter()
                .find(|result| result.step == *step)
                .map(RowState::Result)
                .unwrap_or_else(|| {
                    if running.current == Some(*step) {
                        RowState::Running
                    } else {
                        RowState::Pending
                    }
                });
            (*step, state)
        })
        .collect()
}

fn finished_states(report: &DiagnosticReport) -> Vec<(DiagnosticStep, RowState<'_>)> {
    DiagnosticStep::ALL
        .iter()
        .map(|step| {
            let state = report
                .checks
                .iter()
                .find(|check| check.step == *step)
                .map(RowState::Result)
                .unwrap_or(RowState::Pending);
            (*step, state)
        })
        .collect()
}
