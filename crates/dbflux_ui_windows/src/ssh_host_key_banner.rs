//! The host-key banners of an SSH tunnel test, shared by the Settings SSH
//! tunnels form and the Connection Manager's inline SSH form so both draw the
//! approved artboards (`design/redesign-islands-ssh-host-key-*`) from one
//! component. The caller owns the actions (their ids, focus ring and click
//! handlers); this module owns the layout, the fingerprints and the copy.

use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Badge, BadgeTone, Chamfer, Icon, Text};
use dbflux_components::tokens::{ChamferCut, ChromeColors, Feedback, Spacing};
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

/// A host-key refusal carried by a test banner: the host, the fingerprint the
/// server presented, and — when the recorded key changed — the recorded
/// fingerprint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HostKeyRefusal {
    pub(crate) host: String,
    pub(crate) port: u16,
    /// The recorded fingerprint; `None` while the host is unknown.
    pub(crate) recorded: Option<String>,
    /// The fingerprint the server presented.
    pub(crate) presented: String,
}

impl HostKeyRefusal {
    /// `host:port` of the refusal, shown as the banner's chip.
    pub(crate) fn host_port(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// The unknown-host-key banner. `trust_action` is the caller's Trust this
/// host button: it must pin exactly the fingerprint this banner shows —
/// never a key the user did not compare.
pub(crate) fn unknown_host_key_banner(
    refusal: &HostKeyRefusal,
    trust_action: impl IntoElement,
    cx: &App,
) -> Stateful<Div> {
    let content = div()
        .flex()
        .flex_col()
        .gap(Spacing::XS)
        .child(
            Text::caption(dbflux_i18n::t!(
                "settings.ssh_tunnels.host_key.presented_fingerprint"
            ))
            .muted_foreground(),
        )
        .child(fingerprint_block(
            "ssh-host-key-presented",
            &refusal.presented,
            false,
            cx,
        ))
        .child(
            div()
                .id("ssh-host-key-actions")
                .flex()
                .flex_wrap()
                .items_center()
                .gap(Spacing::SM)
                .child(trust_action)
                .child(
                    div()
                        .id("ssh-host-key-trust-hint")
                        .flex_1()
                        .min_w(px(160.))
                        .child(
                            Text::caption(dbflux_i18n::t!(
                                "settings.ssh_tunnels.host_key.trust_hint"
                            ))
                            .muted_foreground(),
                        ),
                ),
        );

    host_key_banner_shell(
        cx,
        dbflux_i18n::t!("settings.ssh_tunnels.host_key.unknown_title"),
        refusal.host_port(),
        dbflux_i18n::t!("settings.ssh_tunnels.host_key.unknown_body"),
        content,
    )
}

/// The changed-host-key banner: a hard stop with no trust action, since a
/// changed key must never be trusted from the connection that reported it.
/// Both fingerprints render in full width — the out-of-band comparison is the
/// whole point of the banner. `open_settings` is the caller's action that
/// leads to the recorded host keys, where the old key is removed; a surface
/// that already is that page passes `None`.
pub(crate) fn changed_host_key_banner(
    refusal: &HostKeyRefusal,
    open_settings: Option<AnyElement>,
    cx: &App,
) -> Stateful<Div> {
    let recorded = refusal.recorded.clone().unwrap_or_default();

    let content = div()
        .flex()
        .flex_col()
        .gap(Spacing::XS)
        .child(
            Text::caption(dbflux_i18n::t!("settings.ssh_tunnels.host_key.recorded"))
                .muted_foreground(),
        )
        .child(fingerprint_block(
            "ssh-host-key-recorded",
            &recorded,
            false,
            cx,
        ))
        .child(
            div()
                .id("ssh-host-key-presented-now")
                .flex()
                .flex_wrap()
                .items_center()
                .gap(Spacing::XS)
                .child(
                    Text::caption(dbflux_i18n::t!(
                        "settings.ssh_tunnels.host_key.presented_now"
                    ))
                    .danger(),
                )
                .child(div().id("ssh-host-key-mismatch").child(Badge::new(
                    dbflux_i18n::t!("settings.ssh_tunnels.host_key.mismatch"),
                    BadgeTone::Danger,
                ))),
        )
        .child(fingerprint_block(
            "ssh-host-key-presented",
            &refusal.presented,
            true,
            cx,
        ))
        .child(
            div()
                .id("ssh-host-key-callout")
                .pt(Spacing::XS)
                .child(attack_callout(cx)),
        )
        .when_some(open_settings, |content, action| {
            content.child(
                div()
                    .id("ssh-host-key-actions")
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap(Spacing::SM)
                    .child(action)
                    .child(
                        div()
                            .id("ssh-host-key-open-settings-hint")
                            .flex_1()
                            .min_w(px(160.))
                            .child(
                                Text::caption(dbflux_i18n::t!(
                                    "settings.ssh_tunnels.host_key.open_settings_hint"
                                ))
                                .muted_foreground(),
                            ),
                    ),
            )
        });

    host_key_banner_shell(
        cx,
        dbflux_i18n::t!("settings.ssh_tunnels.host_key.changed_title"),
        refusal.host_port(),
        dbflux_i18n::t!("settings.ssh_tunnels.host_key.changed_body"),
        content,
    )
}

/// The "This can be an attack" callout of the changed-key banner: the
/// artboards' warning stripe and fill with the title in the warning colour,
/// which BannerBlock's title slot cannot colour.
fn attack_callout(cx: &App) -> Div {
    let theme = cx.theme();
    let accent = theme.warning;

    div()
        .relative()
        .flex()
        .gap(Spacing::SM)
        .w_full()
        .min_w_0()
        .py(Spacing::SM)
        .px(Feedback::BANNER_PADDING_X)
        .child(
            div().absolute().top_0().left_0().size_full().child(
                Chamfer::new(ChamferCut::INPUT)
                    .fill(accent.opacity(Feedback::BANNER_FILL_ALPHA))
                    .left_edge(accent, Feedback::BANNER_STRIPE),
            ),
        )
        .child(
            Icon::new(AppIcon::TriangleAlert)
                .size(Feedback::BANNER_ICON)
                .color(accent),
        )
        .child(
            div()
                .flex()
                .flex_col()
                .flex_1()
                .min_w_0()
                .gap(Spacing::XXS)
                .child(
                    Text::body(dbflux_i18n::t!(
                        "settings.ssh_tunnels.host_key.attack_title"
                    ))
                    .font_weight(FontWeight::SEMIBOLD)
                    .warning(),
                )
                .child(Text::body(dbflux_i18n::t!(
                    "settings.ssh_tunnels.host_key.attack_body"
                ))),
        )
}

/// The banner shell the two host-key states share: the chamfered field,
/// danger stripe, icon, title and host:port chip of the approved artboards.
/// Built from the same tokens and cut BannerBlock uses, because its slots
/// (trailing actions, unlabeled pre) do not cover the artboards' layout:
/// the chip on the title row, the labeled fingerprint blocks and the action
/// row under them.
fn host_key_banner_shell(
    cx: &App,
    title: impl Into<SharedString>,
    host_port: String,
    body: impl Into<SharedString>,
    content: Div,
) -> Stateful<Div> {
    let theme = cx.theme();
    let accent = theme.danger;
    let field = accent.opacity(Feedback::BANNER_FILL_ALPHA);

    let head = div()
        .id("ssh-host-key-banner-head")
        .flex()
        .items_center()
        .w_full()
        .min_w_0()
        .gap(Spacing::XS)
        .child(
            Icon::new(AppIcon::TriangleAlert)
                .size(Feedback::BANNER_ICON)
                .color(accent),
        )
        .child(
            div().id("ssh-host-key-title").child(
                Text::body(title)
                    .font_weight(FontWeight::SEMIBOLD)
                    .text_color(ChromeColors::strong(theme)),
            ),
        )
        .child(div().flex_1())
        .child(
            div()
                .id("ssh-host-key-chip")
                .child(Badge::new(host_port, BadgeTone::Neutral)),
        );

    div()
        .id("ssh-host-key-banner")
        .relative()
        .flex()
        .flex_col()
        .w_full()
        .min_w_0()
        .flex_shrink_0()
        // A flex column child shrinks below its content when the pane is
        // short; the absolutely placed fill then ends above the content.
        .gap(Spacing::XS)
        .py(Feedback::BANNER_PADDING_Y)
        .px(Feedback::BANNER_PADDING_X)
        .child(
            div()
                .id("ssh-host-key-fill")
                .absolute()
                .top_0()
                .left_0()
                .size_full()
                .child(
                    Chamfer::new(ChamferCut::INPUT)
                        .fill(field)
                        .left_edge(accent, Feedback::BANNER_STRIPE),
                ),
        )
        .child(head)
        .child(
            div()
                .w_full()
                .min_w_0()
                .flex()
                .flex_col()
                .gap(Spacing::XS)
                .child(div().id("ssh-host-key-body").child(Text::body(body)))
                .child(content),
        )
}

/// The monospace fingerprint block of the host-key banners, in the shape
/// of BannerBlock's pre block; danger-tinted for the presented-now key.
/// The value spans the banner's full width and wraps when it cannot fit —
/// a fingerprint the user cannot read in full is useless for the
/// out-of-band comparison, so it is never truncated with an ellipsis.
/// The block's accessible label carries the full value, so automation and
/// assistive technology read the same fingerprint the banner draws.
fn fingerprint_block(id: &'static str, fingerprint: &str, danger: bool, cx: &App) -> Stateful<Div> {
    let theme = cx.theme();
    let block = if danger {
        Text::code(fingerprint).danger()
    } else {
        Text::code(fingerprint)
    };

    div()
        .id(id)
        .role(Role::Label)
        .aria_label(fingerprint)
        .w_full()
        .min_w_0()
        .px(Spacing::SM)
        .py(Spacing::XS)
        .bg(if danger {
            theme.danger.opacity(Feedback::BANNER_FILL_ALPHA)
        } else {
            theme.background
        })
        .border_1()
        .border_color(if danger { theme.danger } else { theme.border })
        .child(block)
}
