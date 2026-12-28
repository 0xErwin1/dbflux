use gpui::{
    Context, Font, InteractiveElement as _, IntoElement, ParentElement as _, Render, SharedString,
    Styled as _, TestAppContext, VisualTestContext, Window, div, font, px,
};

use super::{BannerBlock, BannerVariant, BodySegment, TitleLook, segment_runs, title_style};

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

struct Adorned;

impl Render for Adorned {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        let mark = div()
            .debug_selector(|| "mark".to_owned())
            .w(gpui::px(10.0))
            .h(gpui::px(10.0));

        div()
            .size_full()
            .flex()
            .flex_col()
            .child(BannerBlock::new(BannerVariant::Info, "Offline").id("bare"))
            .child(
                BannerBlock::new(BannerVariant::Info, "Offline")
                    .id("adorned")
                    .with_title_adornment(mark),
            )
    }
}

#[gpui::test]
fn a_title_adornment_sits_after_the_title_and_leaves_other_banners_alone(cx: &mut TestAppContext) {
    open(cx);
    let (_view, window) = cx.add_window_view(|_, _| Adorned);
    window.run_until_parked();

    let bare = window.debug_bounds("bare").expect("bare banner");
    let adorned = window.debug_bounds("adorned").expect("adorned banner");
    let mark = window.debug_bounds("mark").expect("the adornment is drawn");

    assert_eq!(bare.size, adorned.size);
    assert!(adorned.contains(&mark.center()));
    assert!(
        mark.right() < adorned.center().x,
        "next to the title, not at the far end"
    );
}

#[gpui::test]
fn only_a_banner_with_an_accent_leaves_its_variant_color(cx: &mut TestAppContext) {
    open(cx);
    cx.update(|cx| {
        let plain = BannerBlock::new(BannerVariant::Info, "a");
        assert_eq!(plain.accent_color(cx), BannerVariant::Info.accent(cx));

        let toned = BannerBlock::new(BannerVariant::Info, "a").with_accent(gpui::red());
        assert_eq!(toned.accent_color(cx), gpui::red());
    });
}

#[test]
fn a_title_is_emphasised_only_where_it_is_asked() {
    let [text, strong, accent] = [gpui::red(), gpui::green(), gpui::blue()];
    let style = |look, multiline| title_style(look, multiline, [text, strong, accent], false);

    assert_eq!(style(TitleLook::Plain, false), (false, text));
    assert_eq!(style(TitleLook::Plain, true), (true, strong));
    assert_eq!(style(TitleLook::Strong, false), (true, strong));
    assert_eq!(style(TitleLook::Accent, false), (true, accent));
    assert_eq!(style(TitleLook::Accent, true), (true, accent));
}

#[test]
fn a_coloured_title_that_would_not_read_is_set_strong() {
    let [text, strong, accent] = [gpui::red(), gpui::green(), gpui::blue()];
    let style = |look| title_style(look, false, [text, strong, accent], true);

    assert_eq!(style(TitleLook::Accent), (true, strong));
    assert_eq!(style(TitleLook::Strong), (true, strong));
    assert_eq!(style(TitleLook::Plain), (false, text));
}

struct TwoLines;

impl Render for TwoLines {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        let banner = |id: &'static str, icon: &'static str| {
            BannerBlock::new(BannerVariant::Info, "Up to date")
                .id(id)
                .with_body("Last sync just now")
                .with_icon(
                    div()
                        .debug_selector(move || icon.to_owned())
                        .w(gpui::px(15.0))
                        .h(gpui::px(15.0)),
                )
        };

        div()
            .size_full()
            .flex()
            .flex_col()
            .child(banner("loose", "loose-icon"))
            .child(banner("centred", "centred-icon").centred())
    }
}

#[gpui::test]
fn only_a_centred_banner_is_compact_with_its_icon_in_the_middle(cx: &mut TestAppContext) {
    open(cx);
    let (_view, window) = cx.add_window_view(|_, _| TwoLines);
    window.run_until_parked();
    let mut bounds = |id| window.debug_bounds(id).expect("drawn");
    let (loose, centred) = (bounds("loose"), bounds("centred"));
    let (loose_icon, centred_icon) = (bounds("loose-icon"), bounds("centred-icon"));

    assert!(
        centred.size.height < loose.size.height,
        "{centred:?} {loose:?}"
    );
    let off = |icon: gpui::Bounds<gpui::Pixels>, banner: gpui::Bounds<gpui::Pixels>| {
        (icon.center().y - banner.center().y).abs()
    };
    assert!(off(centred_icon, centred) <= gpui::px(1.0));
    assert!(
        off(loose_icon, loose) > gpui::px(5.0),
        "the others keep theirs"
    );
}

struct LongTitle;

impl Render for LongTitle {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div().w(px(240.)).child(
            div().debug_selector(|| "long".to_string()).child(
                BannerBlock::new(
                    BannerVariant::Warning,
                    "Offline: your saved queries and snippets cannot be changed until the server answers",
                )
                .with_title_adornment(
                    div()
                        .debug_selector(|| "long-mark".to_string())
                        .size(px(14.)),
                ),
            ),
        )
    }
}

#[gpui::test]
fn a_long_title_wraps_before_its_adornment(cx: &mut TestAppContext) {
    open(cx);
    let (_view, window) = cx.add_window_view(|_, _| LongTitle);
    window.run_until_parked();

    let banner = window.debug_bounds("long").expect("banner");
    let mark = window.debug_bounds("long-mark").expect("the adornment");

    assert!(mark.right() <= banner.right(), "{mark:?} in {banner:?}");
}
