use gpui::{
    Context, Font, IntoElement, ParentElement as _, Render, SharedString, Styled as _,
    TestAppContext, VisualTestContext, Window, div, font,
};

use super::{BannerBlock, BannerVariant, BodySegment, segment_runs};

fn plain_font() -> Font {
    font("Inter")
}

#[test]
fn a_code_in_a_sentence_is_cut_into_ordered_segments() {
    let segments = BodySegment::split_code(
        "locked (secrets_locked). Nothing removed.",
        "secrets_locked",
    );
    assert_eq!(
        segments,
        vec![
            BodySegment::plain("locked ("),
            BodySegment::code("secrets_locked"),
            BodySegment::plain("). Nothing removed."),
        ]
    );
    assert_eq!(
        BodySegment::split_code("no code here", "secrets_locked"),
        vec![BodySegment::plain("no code here")]
    );
    assert_eq!(
        BodySegment::split_code("anything", ""),
        vec![BodySegment::plain("anything")]
    );
}

#[test]
fn code_spans_run_in_the_mono_family_and_the_rest_in_the_base_font() {
    let segments = [
        BodySegment::plain("a "),
        BodySegment::code("code"),
        BodySegment::plain(" z"),
    ];
    let mono = SharedString::from("JetBrains Mono");
    let (text, runs) = segment_runs(&segments, &plain_font(), &mono, gpui::white());

    assert_eq!(text.as_ref(), "a code z");
    assert_eq!(
        runs.iter().map(|run| run.len).collect::<Vec<_>>(),
        [2, 4, 2]
    );
    assert_eq!(runs[0].font, plain_font());
    assert_eq!(runs[1].font.family, mono);
    assert_eq!(runs[2].font, plain_font());
}

struct Host;

impl Render for Host {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .size_full()
            .flex()
            .flex_col()
            .child(
                BannerBlock::new(BannerVariant::Warning, "Locked")
                    .id("seg-banner")
                    .with_body_segments(BodySegment::split_code(
                        "is (secrets_locked).",
                        "secrets_locked",
                    )),
            )
            .child(
                BannerBlock::new(BannerVariant::Info, "Plain")
                    .id("plain-banner")
                    .with_body("text"),
            )
    }
}

fn open(cx: &mut TestAppContext) -> &mut VisualTestContext {
    cx.update(gpui_component::init);
    cx.update(|cx| {
        crate::theme::install(
            crate::brand::Brand::neutral(),
            crate::palette::PaletteMode::Dark,
            crate::density::Density::Default,
            cx,
        );
    });
    let (_view, window) = cx.add_window_view(|_, _| Host);
    window.run_until_parked();
    window
}

#[gpui::test]
fn both_body_forms_render_under_the_banners_id(cx: &mut TestAppContext) {
    let window = open(cx);
    assert!(window.debug_bounds("seg-banner").is_some());
    assert!(window.debug_bounds("plain-banner").is_some());
}
