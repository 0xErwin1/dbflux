use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use super::SchemaVizDocument;
use dbflux_components::primitives::Spinner;
use dbflux_components::tokens::{FontSizes, Spacing};

impl SchemaVizDocument {
    pub(super) fn render_loading(&self, cx: &mut Context<Self>) -> Div {
        let theme = cx.theme();
        let card_bg = theme.secondary;
        let border = theme.border;

        // A diagram skeleton instead of a spinner floating in a void: an empty
        // schema panel is large, and six placeholder cards read as "tables are
        // coming" while the metadata load runs.
        let placeholder = |rows: usize| {
            div()
                .w(px(200.0))
                .rounded_md()
                .border_1()
                .border_color(border.opacity(0.45))
                .bg(card_bg.opacity(0.35))
                .p(Spacing::SM)
                .flex()
                .flex_col()
                .gap(Spacing::XXS)
                .child(
                    div()
                        .h(px(10.0))
                        .w(px(110.0))
                        .rounded_sm()
                        .bg(border.opacity(0.55)),
                )
                .children((0..rows).map(|_| {
                    div()
                        .h(Spacing::SM)
                        .w_full()
                        .rounded_sm()
                        .bg(border.opacity(0.25))
                }))
        };

        div()
            .flex()
            .flex_col()
            .size_full()
            .items_center()
            .justify_center()
            .gap(Spacing::XL)
            .bg(theme.background)
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::XS)
                    .child(Spinner::live())
                    .child(
                        div()
                            .text_size(FontSizes::SM)
                            .text_color(theme.muted_foreground)
                            .child(dbflux_i18n::t!("document.schema_viz.status.loading")),
                    ),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(Spacing::XL)
                    .opacity(0.75)
                    .child(
                        div()
                            .flex()
                            .gap(Spacing::XL)
                            .child(placeholder(4))
                            .child(placeholder(6))
                            .child(placeholder(3)),
                    )
                    .child(
                        div()
                            .flex()
                            .gap(Spacing::XL)
                            .child(placeholder(5))
                            .child(placeholder(3))
                            .child(placeholder(6)),
                    ),
            )
    }

    pub(super) fn render_error(&self, msg: &str) -> Div {
        div()
            .flex()
            .size_full()
            .items_center()
            .justify_center()
            .child(div().text_color(gpui::red()).child(dbflux_i18n::t!(
                "document.shared.error_prefix",
                message = msg
            )))
    }

    pub(super) fn render_not_supported(&self) -> Div {
        div()
            .flex()
            .size_full()
            .items_center()
            .justify_center()
            .child(dbflux_i18n::t!("document.schema_viz.status.unsupported"))
    }
}
