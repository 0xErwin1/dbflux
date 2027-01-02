use dbflux_app::sync::worker::Reason;
use dbflux_components::composites::help;
use dbflux_components::controls::Checkbox;
use dbflux_components::primitives::{BannerBlock, BannerVariant, Text, TitleLook};
use dbflux_components::tokens::{Fields, Spacing};
use dbflux_storage::SyncCollection;
use gpui::prelude::*;
use gpui::*;

use super::super::screen::{RevokeForm, Screen};
use super::super::{DialogKind, FlowDialog};
use dbflux_ui_base::sync::DeviceId;

impl FlowDialog {
    /// A box with the "?" after its label.
    fn box_with_help(checkbox: Checkbox, adornment: impl IntoElement) -> AnyElement {
        div()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .child(checkbox)
            .child(adornment)
            .into_any_element()
    }

    pub(in super::super) fn revoke_body(
        &self,
        form: &RevokeForm,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let mut body = Vec::new();

        if self.target.is_some() {
            let wipe = Checkbox::new("sync-wipe")
                .checked(form.wipe)
                .disabled(form.decided)
                .label(dbflux_i18n::t!("sync.dialog.wipe"))
                .on_click(cx.listener(|this, wipe: &bool, _, cx| {
                    if let Screen::Revoke(form) = &mut this.screen {
                        form.wipe = *wipe;
                        cx.notify();
                    }
                }));
            let wipe_help = help(
                "sync-wipe-help",
                self.wipe_help.clone(),
                dbflux_i18n::t!("sync.dialog.wipe_help_label"),
                dbflux_i18n::t!("sync.dialog.wipe_help"),
            );
            body.push(Self::box_with_help(wipe, wipe_help));
        }

        for added in &form.added {
            let device = added.device;
            let checkbox = Checkbox::new(SharedString::from(format!("sync-also-{device}")))
                .checked(added.revoke)
                .disabled(form.decided)
                .label(dbflux_i18n::t!(
                    "sync.dialog.also_revoke",
                    device = added.label
                ))
                .on_click(cx.listener(move |this, revoke: &bool, _, cx| {
                    if let Screen::Revoke(form) = &mut this.screen {
                        for added in &mut form.added {
                            if added.device == device {
                                added.revoke = *revoke;
                            }
                        }
                        cx.notify();
                    }
                }));
            body.push(div().flex().child(checkbox).into_any_element());
        }

        if form.keys_lost || matches!(self.reason, Some(Reason::KeysNotHeld(_))) {
            body.push(self.keys_banner(cx));
        }

        body
    }

    /// The device the revocation is about now: the first of the decision that
    /// is still in the list.
    fn revoking_now(&self, cx: &App) -> Option<String> {
        let (DialogKind::Revoke(Some(target)), Screen::Revoke(form)) = (self.kind, &self.screen)
        else {
            return None;
        };
        let devices = &self.sync.read(cx).state().devices;
        let listed = |device: DeviceId| devices.iter().any(|known| known.id == device);
        if listed(target) {
            return self.target.clone();
        }

        form.added
            .iter()
            .find(|added| added.revoke && listed(added.device))
            .map(|added| added.label.clone())
    }

    fn keys_banner(&self, cx: &App) -> AnyElement {
        let text = match &self.revoking_now(cx) {
            Some(device) => dbflux_i18n::t!("sync.dialog.keys_lost", device = device),
            None => dbflux_i18n::t!("sync.dialog.keys_lost_unnamed"),
        };

        BannerBlock::new(BannerVariant::Danger, text)
            .title_look(TitleLook::Accent)
            .id("sync-dialog-banner")
            .with_title_adornment(help(
                "sync-keys-help",
                self.keys_help.clone(),
                dbflux_i18n::t!("sync.dialog.keys_help_label"),
                dbflux_i18n::t!("sync.dialog.keys_help"),
            ))
            .into_any_element()
    }

    pub(in super::super) fn still_on_server(&self) -> String {
        dbflux_i18n::t!(match self.kind {
            DialogKind::KindOff(SyncCollection::SavedSqlQuery) => "sync.dialog.still_queries",
            DialogKind::KindOff(SyncCollection::SshTunnel) => "sync.dialog.still_tunnels",
            _ => "sync.dialog.still_snippets",
        })
    }

    /// The box, with how many items the server holds of the kind, and the one
    /// line under it.
    pub(in super::super) fn kind_off_body(
        &self,
        delete: bool,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let DialogKind::KindOff(kind) = self.kind else {
            return Vec::new();
        };
        let count = self
            .sync
            .read(cx)
            .state()
            .kinds
            .iter()
            .find(|held| held.kind == kind)
            .map(|held| held.items)
            .unwrap_or_default();
        // Nothing of the kind to delete, so there is nothing to ask.
        if count == 0 {
            return Vec::new();
        }
        let label = match (kind, count) {
            (SyncCollection::SavedSqlQuery, 1) => {
                dbflux_i18n::t!("sync.dialog.delete_queries_one")
            }
            (SyncCollection::SavedSqlQuery, _) => {
                dbflux_i18n::t!("sync.dialog.delete_queries", count = count)
            }
            (SyncCollection::Snippet, 1) => dbflux_i18n::t!("sync.dialog.delete_snippets_one"),
            (SyncCollection::Snippet, _) => {
                dbflux_i18n::t!("sync.dialog.delete_snippets", count = count)
            }
            (SyncCollection::SshTunnel, 1) => dbflux_i18n::t!("sync.dialog.delete_tunnels_one"),
            (SyncCollection::SshTunnel, _) => {
                dbflux_i18n::t!("sync.dialog.delete_tunnels", count = count)
            }
        };
        let checkbox = Checkbox::new("sync-delete-kind")
            .checked(delete)
            .disabled(self.is_busy())
            .label(label)
            .on_click(cx.listener(|this, value: &bool, _, cx| {
                if let Screen::KindOff { delete } = &mut this.screen {
                    *delete = *value;
                    this.reason = None;
                    cx.notify();
                }
            }));
        let keep_help = help(
            "sync-keep-help",
            self.delete_help.clone(),
            dbflux_i18n::t!("sync.dialog.keep_help_label"),
            dbflux_i18n::t!("sync.dialog.keep_help"),
        );

        vec![
            Self::box_with_help(checkbox, keep_help),
            // Under the label of the box, not under the box.
            div()
                .pl(Fields::CHECKBOX_SIZE.to_pixels(window.rem_size()) + Fields::CHECKBOX_GAP)
                .child(Text::caption(dbflux_i18n::t!("sync.dialog.undone")).muted_foreground())
                .into_any_element(),
        ]
    }

    pub(in super::super) fn turn_off_body(
        &self,
        delete: bool,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let checkbox = Checkbox::new("sync-delete-local")
            .checked(delete)
            .disabled(self.is_busy())
            .label(dbflux_i18n::t!("sync.dialog.delete_local"))
            .on_click(cx.listener(|this, value: &bool, _, cx| {
                if let Screen::TurnOff { delete, .. } = &mut this.screen {
                    *delete = *value;
                    cx.notify();
                }
            }));
        let delete_help = help(
            "sync-delete-help",
            self.delete_help.clone(),
            dbflux_i18n::t!("sync.dialog.delete_help_label"),
            dbflux_i18n::t!("sync.dialog.delete_help"),
        );
        let mut body = vec![Self::box_with_help(checkbox, delete_help)];

        if self.sync.read(cx).state().devices.len() == 1 {
            // A failure takes the banner's name, as in every dialog.
            let id = if self.reason.is_some() {
                "sync-last-device"
            } else {
                "sync-dialog-banner"
            };
            body.push(
                BannerBlock::new(
                    BannerVariant::Danger,
                    dbflux_i18n::t!("sync.dialog.only_device"),
                )
                .title_look(TitleLook::Accent)
                .id(id)
                .into_any_element(),
            );
        }

        body
    }
}
