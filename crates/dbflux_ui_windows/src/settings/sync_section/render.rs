use dbflux_app::sync::worker::{DeviceInfo, FlowKind, KindInfo, SyncState};
use dbflux_components::composites::{help, page_header_with_adornment, section_header};
use dbflux_components::controls::{Button, Checkbox};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{
    Badge, BadgeTone, BannerBlock, BannerVariant, Chamfer, Icon, Text, TitleLook,
};
use dbflux_components::tokens::{ChamferCut, ChromeColors, Spacing, ui};
use dbflux_ui_base::sync::{
    SectionView, SyncAction, SyncBanner, SyncDialog, SyncTone, added_label, kind_label,
    last_seen_label, short_id,
};
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use dbflux_core::chrono::Local;

use super::{SyncItem, SyncSection};
use crate::settings::layout;
use crate::tokens::SettingsMetrics;

fn slug(kind: FlowKind) -> &'static str {
    match kind {
        FlowKind::Creating => "creating",
        FlowKind::Joining => "joining",
        FlowKind::Recovering => "recovering",
        FlowKind::ChangingWords => "changing-words",
        FlowKind::Approval => "approval",
        FlowKind::Revocation => "revocation",
        FlowKind::Rotation => "rotation",
    }
}

/// The columns after the first one of a table, with their widths.
const DEVICE_COLUMNS: [f32; 4] = [112.0, 92.0, 122.0, 96.0];
const KIND_COLUMNS: [f32; 1] = [96.0];

impl SyncSection {
    fn is_at(&self, item: SyncItem) -> bool {
        self.content_focused && self.stops.get(self.cursor) == Some(&item)
    }

    /// A button that is also the cursor stop `item`.
    fn item_button(
        &self,
        id: impl Into<ElementId>,
        label: String,
        item: SyncItem,
        cx: &mut Context<Self>,
    ) -> Button {
        Button::new(id, label)
            .secondary()
            .focused(self.is_at(item))
            .on_click(cx.listener(move |this, _, window, cx| this.activate(item, window, cx)))
    }

    fn action_button(&self, action: SyncAction, enabled: bool, cx: &mut Context<Self>) -> Button {
        let (id, key, icon): (SharedString, &str, Option<AppIcon>) = match action {
            SyncAction::SyncNow => (
                "sync-now".into(),
                "sync.action.sync_now",
                Some(AppIcon::RefreshCcw),
            ),
            SyncAction::Review => ("sync-review".into(), "sync.action.review", None),
            SyncAction::Retry => (
                "sync-retry".into(),
                "sync.action.retry",
                Some(AppIcon::RefreshCcw),
            ),
            SyncAction::CheckAgain => (
                "sync-check-again".into(),
                "sync.action.check_again",
                Some(AppIcon::RefreshCcw),
            ),
            SyncAction::ViewInAudit => (
                "sync-view-audit".into(),
                "sync.action.view_in_audit",
                Some(AppIcon::FingerprintPattern),
            ),
            SyncAction::Dismiss(index) => (
                format!("sync-dismiss-{index}").into(),
                "sync.action.close",
                None,
            ),
            SyncAction::Discard(kind) => (
                format!("sync-discard-{}", slug(kind)).into(),
                "sync.action.discard",
                None,
            ),
            SyncAction::Continue(kind) => (
                format!("sync-continue-{}", slug(kind)).into(),
                "sync.action.continue",
                None,
            ),
            SyncAction::CloseApproval => ("sync-close-approval".into(), "sync.action.close", None),
        };
        let button = self
            .item_button(id, dbflux_i18n::t!(key), SyncItem::Act(action), cx)
            .disabled(!enabled)
            .when_some(icon, Button::icon);

        match action {
            SyncAction::SyncNow | SyncAction::Retry | SyncAction::CheckAgain => button.icon_only(),
            SyncAction::Continue(_) | SyncAction::Review => button.primary(),
            _ => button,
        }
    }

    fn render_banner(
        &self,
        id: SharedString,
        banner: &SyncBanner,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let variant = match banner.tone {
            SyncTone::Success => BannerVariant::Success,
            SyncTone::Progress => BannerVariant::Info,
            SyncTone::Warning => BannerVariant::Warning,
            SyncTone::Danger => BannerVariant::Danger,
        };
        let mut block = BannerBlock::new(variant, banner.title.clone())
            .title_look(TitleLook::Strong)
            .id(id.clone())
            .default_icon(banner.icon);

        if banner.tone == SyncTone::Progress {
            block = block.with_accent(ChromeColors::tint(cx.theme()));
        }
        if let Some(detail) = &banner.detail {
            block = block.with_body(detail.clone());
        }
        if let Some(text) = &banner.help {
            block = block.with_title_adornment(
                help(
                    "sync-offline-help",
                    self.offline_help.clone(),
                    dbflux_i18n::t!("sync.help.offline_label"),
                    text.clone(),
                )
                .focused(self.is_at(SyncItem::OfflineHelp)),
            );
        }
        if !banner.actions.is_empty() {
            let buttons: Vec<Button> = banner
                .actions
                .iter()
                .map(|(action, enabled)| self.action_button(*action, *enabled, cx))
                .collect();
            block = block.with_actions(div().flex().gap(Spacing::MD).children(buttons));
        }

        let note = banner.note.clone().map(|note| {
            let selector = format!("{id}-note");
            div()
                .debug_selector(move || selector)
                .flex()
                .items_center()
                .gap(Spacing::SM)
                .px(Spacing::XS)
                .child(
                    Icon::new(AppIcon::Info)
                        .size(ui(13.0))
                        .color(cx.theme().muted_foreground),
                )
                .child(Text::caption(note).muted_foreground())
        });

        div()
            .flex()
            .flex_col()
            .gap(Spacing::SM)
            .pt(Spacing::SM)
            .child(block)
            .children(note)
            .into_any_element()
    }

    /// A row of a group: its icon and name, and the button that acts on it.
    fn render_row(&self, icon: AppIcon, label: String, button: Button, cx: &App) -> Div {
        let theme = cx.theme();

        div()
            .flex()
            .items_center()
            .gap(Spacing::MD)
            .py(Spacing::MD)
            .border_b_1()
            .border_color(theme.table_row_border)
            .child(
                Icon::new(icon)
                    .size(ui(15.0))
                    .color(ChromeColors::tint(theme)),
            )
            .child(
                Text::body(label)
                    .font_weight(FontWeight::SEMIBOLD)
                    .text_color(ChromeColors::strong(theme)),
            )
            .child(div().flex_1())
            .child(button)
    }

    fn render_turn_on(&self, cx: &mut Context<Self>) -> Div {
        let group = section_header(
            dbflux_i18n::t!("sync.turn_on.group"),
            Some(AppIcon::RefreshCcw.into()),
            cx,
        );
        let rows = [
            (
                AppIcon::Plus,
                "sync.turn_on.create",
                "sync-create",
                "sync.turn_on.create_button",
                SyncDialog::CreateAccount,
            ),
            (
                AppIcon::ArrowRight,
                "sync.turn_on.join",
                "sync-join",
                "sync.turn_on.join_button",
                SyncDialog::AddThisDevice,
            ),
            (
                AppIcon::KeyRound,
                "sync.turn_on.recover",
                "sync-recover",
                "sync.turn_on.recover_button",
                SyncDialog::Recover,
            ),
        ];
        let rows: Vec<Div> = rows
            .into_iter()
            .map(|(icon, label, id, action, dialog)| {
                let button = self
                    .item_button(id, dbflux_i18n::t!(action), SyncItem::Open(dialog), cx)
                    .when(dialog == SyncDialog::CreateAccount, Button::primary);
                self.render_row(icon, dbflux_i18n::t!(label), button, cx)
            })
            .collect();

        div().flex().flex_col().child(group).children(rows)
    }

    pub(super) fn table_row(cells: Vec<AnyElement>, widths: &[f32]) -> Div {
        let mut cells = cells.into_iter();
        let first = cells.next();

        div()
            .flex()
            .items_center()
            .gap(Spacing::MD)
            .px(Spacing::MD)
            .py(Spacing::SM)
            .child(div().flex_1().min_w_0().children(first))
            .children(
                cells
                    .zip(widths)
                    .map(|(cell, width)| div().w(ui(*width)).flex_shrink_0().child(cell)),
            )
    }

    /// A table: the column names over its rows, in a cut frame.
    pub(super) fn table(
        id: &'static str,
        columns: Vec<String>,
        widths: &[f32],
        rows: Vec<Div>,
        cx: &App,
    ) -> Div {
        let theme = cx.theme();
        let heads = columns
            .into_iter()
            .map(|column| Text::caption(column).muted_foreground().into_any_element())
            .collect();

        div().pt(Spacing::SM).child(
            div()
                .debug_selector(move || id.to_owned())
                .id(id)
                .relative()
                .flex()
                .flex_col()
                .child(Chamfer::new(ChamferCut::CONTROL).border(theme.border))
                .child(
                    Self::table_row(heads, widths)
                        .border_b_1()
                        .border_color(theme.border),
                )
                .children(
                    rows.into_iter()
                        .map(|row| row.border_b_1().border_color(theme.table_row_border)),
                ),
        )
    }

    fn device_row(&self, device: &DeviceInfo, cx: &mut Context<Self>) -> Div {
        let theme = cx.theme();
        let muted = theme.muted_foreground;
        let name = device.name.clone().unwrap_or_else(|| short_id(device.id));
        let name = div()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .child(Icon::new(AppIcon::Server).size(ui(14.0)).color(muted))
            .child(Text::body(name))
            .when(device.this_device, |row| {
                row.child(Badge::new(
                    dbflux_i18n::t!("sync.devices.this_device"),
                    BadgeTone::Accent,
                ))
            });
        let revoke = (!device.this_device).then(|| {
            self.item_button(
                SharedString::from(format!("sync-revoke-{}", device.id)),
                dbflux_i18n::t!("sync.devices.revoke"),
                SyncItem::Open(SyncDialog::Revoke(device.id)),
                cx,
            )
            .danger()
            .inline()
        });

        Self::table_row(
            vec![
                name.into_any_element(),
                Text::code(short_id(device.id))
                    .muted_foreground()
                    .into_any_element(),
                Text::body(added_label(device)).into_any_element(),
                Text::body(last_seen_label(device, Local::now())).into_any_element(),
                div().children(revoke).into_any_element(),
            ],
            &DEVICE_COLUMNS,
        )
    }

    fn render_told(&self, view: &SectionView, cx: &mut Context<Self>) -> Vec<AnyElement> {
        view.notices
            .iter()
            .enumerate()
            .map(|(index, banner)| {
                self.render_banner(format!("sync-told-{index}").into(), banner, cx)
            })
            .collect()
    }

    fn render_devices(&self, view: &SectionView, state: &SyncState, cx: &mut Context<Self>) -> Div {
        let group = section_header(
            dbflux_i18n::t!("sync.devices.group"),
            Some(AppIcon::Server.into()),
            cx,
        );
        let approval = view
            .approval
            .as_ref()
            .map(|banner| self.render_banner("sync-approval".into(), banner, cx));
        let told = self.render_told(view, cx);
        let rows = state
            .devices
            .iter()
            .map(|device| self.device_row(device, cx))
            .collect();
        let columns = [
            "sync.devices.device",
            "sync.devices.id",
            "sync.devices.added",
            "sync.devices.last_seen",
        ]
        .map(|key| dbflux_i18n::t!(key))
        .into_iter()
        .chain([String::new()])
        .collect();
        let add = self
            .item_button(
                "sync-add-device",
                dbflux_i18n::t!("sync.devices.add"),
                SyncItem::Open(SyncDialog::AddDevice),
                cx,
            )
            .primary()
            .icon(AppIcon::Plus);

        div()
            .flex()
            .flex_col()
            .child(group)
            .children(approval)
            .children(told)
            .child(Self::table(
                "sync-devices",
                columns,
                &DEVICE_COLUMNS,
                rows,
                cx,
            ))
            .child(div().flex().pt(Spacing::MD).child(add))
    }

    fn kind_row(&self, kind: &KindInfo, cx: &mut Context<Self>) -> Div {
        let on = Self::is_on(kind.state);
        let item = SyncItem::Open(Self::kind_dialog(kind.kind, !on));
        let checkbox = Checkbox::new(SharedString::from(format!(
            "sync-kind-{}",
            kind.kind.name()
        )))
        .checked(on)
        .label(kind_label(kind.kind))
        .on_click(cx.listener(move |this, _, window, cx| this.activate(item, window, cx)));

        Self::table_row(
            vec![
                div()
                    .flex()
                    .child(layout::cursor_ring(self.is_at(item), checkbox, cx))
                    .into_any_element(),
                Text::body(kind.items.to_string()).into_any_element(),
            ],
            &KIND_COLUMNS,
        )
    }

    fn render_kinds(&self, state: &SyncState, cx: &mut Context<Self>) -> Div {
        let group = section_header(
            dbflux_i18n::t!("sync.kinds.group"),
            Some(AppIcon::RefreshCcw.into()),
            cx,
        )
        .child(
            help(
                "sync-kinds-help",
                self.kinds_help.clone(),
                dbflux_i18n::t!("sync.help.kinds_label"),
                dbflux_i18n::t!("sync.help.kinds"),
            )
            .focused(self.is_at(SyncItem::KindsHelp)),
        );
        let rows = state
            .kinds
            .iter()
            .map(|kind| self.kind_row(kind, cx))
            .collect();
        let columns = ["sync.kinds.kind", "sync.kinds.items"]
            .map(|key| dbflux_i18n::t!(key))
            .to_vec();

        div().flex().flex_col().child(group).child(Self::table(
            "sync-kinds",
            columns,
            &KIND_COLUMNS,
            rows,
            cx,
        ))
    }

    /// The groups of the 24 words and of this device.
    fn render_last_groups(&self, cx: &mut Context<Self>) -> Div {
        let change = self.item_button(
            "sync-change-words",
            dbflux_i18n::t!("sync.recovery.change"),
            SyncItem::Open(SyncDialog::ChangeWords),
            cx,
        );
        let turn_off = self.item_button(
            "sync-turn-off",
            dbflux_i18n::t!("sync.this_device.turn_off_button"),
            SyncItem::Open(SyncDialog::TurnOff),
            cx,
        );

        div()
            .flex()
            .flex_col()
            .child(section_header(
                dbflux_i18n::t!("sync.recovery.group"),
                Some(AppIcon::KeyRound.into()),
                cx,
            ))
            .child(self.render_row(
                AppIcon::KeyRound,
                dbflux_i18n::t!("sync.recovery.words"),
                change,
                cx,
            ))
            .child(section_header(
                dbflux_i18n::t!("sync.this_device.group"),
                Some(AppIcon::Server.into()),
                cx,
            ))
            .child(self.render_row(
                AppIcon::CircleSlash,
                dbflux_i18n::t!("sync.this_device.turn_off"),
                turn_off,
                cx,
            ))
    }

    fn render_header(&self, cx: &mut Context<Self>) -> Div {
        let title_help = help(
            "sync-title-help",
            self.title_help.clone(),
            dbflux_i18n::t!("sync.help.title_label"),
            dbflux_i18n::t!("sync.help.title"),
        )
        .focused(self.is_at(SyncItem::TitleHelp));

        div()
            .flex_shrink_0()
            .pb(SettingsMetrics::PAGE_HEAD_PADDING_BOTTOM - Spacing::SM)
            .border_b_1()
            .border_color(cx.theme().border)
            .child(page_header_with_adornment(
                dbflux_i18n::t!("sync.title"),
                dbflux_i18n::t!("sync.subtitle"),
                title_help,
            ))
    }
}

impl Render for SyncSection {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let state = self.state(cx);
        let view = self.view(&state, cx);
        self.stops = Self::items(&view, &state);
        self.cursor = self.cursor.min(self.stops.len().saturating_sub(1));

        let banners: Vec<AnyElement> = view
            .banners
            .iter()
            .map(|banner| {
                let id = match banner.actions.last() {
                    Some((SyncAction::Continue(kind), _)) => {
                        format!("sync-unfinished-{}", slug(*kind)).into()
                    }
                    _ => "sync-status".into(),
                };
                self.render_banner(id, banner, cx)
            })
            .collect();

        let mut body = div().flex().flex_col().gap(Spacing::SM).children(banners);
        if !view.account {
            body = body.children(self.render_told(&view, cx));
        }
        if view.turn_on {
            body = body.child(self.render_turn_on(cx));
        }
        if view.account {
            body = body
                .child(self.render_devices(&view, &state, cx))
                .child(self.render_kinds(&state, cx))
                .child(self.render_last_groups(cx));
        }

        layout::single_form_section_shell(self.render_header(cx), body)
    }
}
