//! The dialogs of revoking a device and of turning sync off.
//!
//! Neither is confirmed by Enter: the keyboard starts on Cancel.

use dbflux_app::sync::worker::{Answer, Reason, Refused, Request, Step};
use dbflux_ui_base::sync::{Choice, DeviceId, short_id};
use gpui::{Context, Window};

use super::screen::{Added, RevokeForm, Screen};
use super::{DialogKind, FlowDialog, report_line};

mod render;
#[cfg(test)]
mod tests;

impl FlowDialog {
    pub(super) fn open_removal(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        match self.kind {
            DialogKind::Revoke(Some(device)) => {
                self.target = Some(self.name_of(device, cx));
                self.show_form(window, cx);
                self.open_flow(Request::Revoke { device }, window, cx);
            }
            // It was decided before: what is left is to finish it or drop it.
            DialogKind::Revoke(None) => {
                let form = RevokeForm {
                    asked: true,
                    decided: true,
                    ..RevokeForm::default()
                };
                self.set_screen(Screen::Revoke(form), window, cx);
                if let Some(flow) = self.kind.flow() {
                    self.open_flow(Request::Continue(flow), window, cx);
                }
            }
            _ => self.show_form(window, cx),
        }
    }

    fn name_of(&self, device: DeviceId, cx: &gpui::App) -> String {
        self.sync
            .read(cx)
            .state()
            .devices
            .iter()
            .find(|known| known.id == device)
            .and_then(|known| known.name.clone())
            .unwrap_or_else(|| short_id(device))
    }

    /// The worker asks what to do with what the target added.
    pub(super) fn ask_about(&mut self, added: &[DeviceId], cx: &mut Context<Self>) {
        let devices = self.sync.read(cx).state().devices.clone();
        let added = added
            .iter()
            .map(|device| {
                let name = self.name_of(*device, cx);
                let shared = devices
                    .iter()
                    .filter(|known| known.name.as_deref() == Some(name.as_str()))
                    .count()
                    > 1;
                let label = if shared {
                    format!("{name} ({})", short_id(*device))
                } else {
                    name
                };

                Added {
                    device: *device,
                    label,
                    revoke: false,
                }
            })
            .collect();

        if let Screen::Revoke(form) = &mut self.screen {
            form.added = added;
            form.asked = true;
        }
    }

    pub(super) fn act_on_removal(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let alive = self.alive && self.flow.is_some();

        match &mut self.screen {
            Screen::TurnOff { delete, anyway } => {
                let request = Request::TurnOff {
                    delete_local: *delete,
                    without_server: *anyway,
                };
                self.reason = None;
                self.pending = self.send(request, window, cx);
                cx.notify();
            }
            Screen::KindOff { delete } => {
                let DialogKind::KindOff(kind) = self.kind else {
                    return;
                };
                let choice = if *delete {
                    Choice::OffAndDelete
                } else {
                    Choice::Off
                };
                self.reason = None;
                self.pending = self.send(Request::SetKind { kind, choice }, window, cx);
                cx.notify();
            }
            Screen::Revoke(_) if !alive => {
                self.open_removal_again(window, cx);
            }
            Screen::Revoke(form) if !form.decided => {
                form.decided = true;
                let step = Step::Revoke {
                    wipe: form.wipe,
                    also: form
                        .added
                        .iter()
                        .filter(|added| added.revoke)
                        .map(|added| added.device)
                        .collect(),
                };
                self.step(step, window, cx);
            }
            Screen::Revoke(form) => {
                let step = if std::mem::take(&mut form.keys_lost) {
                    Step::GiveUpKeys
                } else {
                    Step::TryAgain
                };
                self.step(step, window, cx);
            }
            _ => {}
        }
    }

    /// The flow is over and the person tries again.
    fn open_removal_again(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let request = match self.kind {
            DialogKind::Revoke(Some(device)) => Request::Revoke { device },
            _ => match self.kind.flow() {
                Some(flow) => Request::Continue(flow),
                None => return,
            },
        };
        self.open_flow(request, window, cx);
    }

    /// Cancel, Escape and the cross. A decision that was sent is taken back by
    /// the worker, and the dialog stays until it says it did.
    pub(super) fn dismiss(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.cancelling {
            return;
        }
        let decided = matches!(&self.screen, Screen::Revoke(form) if form.decided);
        let Some(flow) = self.flow.filter(|_| decided && !self.closed_by_worker) else {
            self.close(window, cx);
            return;
        };

        self.cancelling = true;
        self.reason = None;
        self.pending = self.send(Request::Cancel(flow), window, cx);
        cx.notify();
    }

    pub(super) fn answered_removal(
        &mut self,
        answer: &Answer,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if std::mem::take(&mut self.cancelling) {
            self.answered_cancel(answer, window, cx);
            return;
        }
        let reason = match answer {
            Answer::Done => {
                let turned_off = matches!(self.kind, DialogKind::TurnOff | DialogKind::KindOff(_));
                if turned_off || self.closed_by_worker {
                    self.close(window, cx);
                }
                return;
            }
            // There is nothing to turn off.
            Answer::Refused(Refused::NoAccount) => {
                self.close(window, cx);
                return;
            }
            Answer::Refused(refused) => {
                log::warn!("sync: a request of a dialog was refused: {refused:?}");
                Reason::TryAgain
            }
            Answer::Failed(reason) => reason.clone(),
        };

        if std::mem::take(&mut self.closed_by_worker) {
            self.flow = None;
            self.alive = false;
        }
        match &mut self.screen {
            Screen::TurnOff { anyway, .. } => *anyway = true,
            // A new question is needed, unless it was decided before.
            Screen::Revoke(form) if self.flow.is_none() => {
                form.keys_lost = false;
                if matches!(self.kind, DialogKind::Revoke(Some(_))) {
                    *form = RevokeForm::default();
                }
            }
            _ => {}
        }
        self.reason = Some(reason);
    }

    fn answered_cancel(&mut self, answer: &Answer, window: &mut Window, cx: &mut Context<Self>) {
        match answer {
            Answer::Done | Answer::Refused(_) => {
                self.flow = None;
                self.close(window, cx);
            }
            // It cannot be taken back: the worker goes on with it.
            Answer::Failed(Reason::StillRevoking) => {
                report_line(dbflux_i18n::t!("sync.dialog.revoke_still"), cx);
                self.flow = None;
                self.close(window, cx);
            }
            Answer::Failed(reason) if self.closed_by_worker => {
                report_line(self.general(reason), cx);
                self.close(window, cx);
            }
            Answer::Failed(reason) => self.reason = Some(reason.clone()),
        }
    }
}
