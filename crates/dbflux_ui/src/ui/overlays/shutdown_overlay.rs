use crate::app::AppStateEntity;
use crate::ui::icons::AppIcon;
use bolt::motion::{live_phase, request_live_frame};
use bolt::tokens::Motion;
use dbflux_components::primitives::{Icon, SurfaceRole, Text, overlay_bg, surface};
use dbflux_components::tokens::{ChromeColors, Spacing, ui};
use gpui::*;
use gpui_component::ActiveTheme;

/// Overlay shown during graceful shutdown.
///
/// Displays a semi-transparent background with a spinner and status message
/// indicating the current shutdown phase.
pub struct ShutdownOverlay {
    app_state: Entity<AppStateEntity>,
}

impl ShutdownOverlay {
    pub fn new(
        app_state: Entity<AppStateEntity>,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        // `render` reads the shutdown phase, and a cached view only draws
        // again when it is notified.
        cx.observe(&app_state, |_, _, cx| cx.notify()).detach();

        Self { app_state }
    }

    #[allow(dead_code)]
    pub fn is_visible(&self, cx: &Context<Self>) -> bool {
        self.app_state.read(cx).shutdown_phase().is_active()
    }
}

impl Render for ShutdownOverlay {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let phase = self.app_state.read(cx).shutdown_phase();

        if !phase.is_active() {
            return div().into_any_element();
        }

        let spin_turns = live_phase(Motion::SPIN_PERIOD, cx);
        request_live_frame(Motion::LIVE_FRAME, window, cx);

        let theme = cx.theme();
        let message = crate::ui::labels::shutdown_phase_label(phase);

        div()
            .id("shutdown-overlay")
            .absolute()
            .inset_0()
            .bg(overlay_bg(theme))
            .flex()
            .items_center()
            .justify_center()
            .child(
                surface(SurfaceRole::Card, cx)
                    .p(Spacing::LG)
                    .min_w(px(250.0))
                    .flex()
                    .flex_col()
                    .items_center()
                    .gap(Spacing::MD)
                    .child(
                        Icon::new(AppIcon::Loader)
                            .size(ui(32.0))
                            .color(ChromeColors::tint(theme))
                            .with_transformation(Transformation::rotate(gpui::radians(
                                std::f32::consts::TAU * spin_turns,
                            ))),
                    )
                    .child(Text::body(message)),
            )
            .into_any_element()
    }
}
