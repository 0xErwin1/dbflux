//! The dialogs of joining and of approving a device.
//!
//! Only the two buttons of the question answer it: no key of the dialog does,
//! and closing it is never a yes.

use std::time::{Duration, SystemTime};

use dbflux_app::sync::worker::{Reason, Request, Secret, Step};
use dbflux_ui_base::sync::{DeviceId, short_id};
use gpui::{Context, Subscription, Window};

use super::screen::{self, Retry, Screen, secret_of, text_of};
use super::{DialogKind, FlowDialog};

mod render;
#[cfg(test)]
mod tests;

/// How often the time left of a code is drawn again.
const TICK: Duration = Duration::from_secs(1);

impl FlowDialog {
    pub(super) fn adds_a_device(&self) -> bool {
        matches!(self.kind, DialogKind::Join | DialogKind::Approve)
    }

    pub(super) fn join_form(
        &mut self,
        fields: &mut Vec<Subscription>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Screen {
        Screen::Join {
            server: screen::input("https://sync.example.com", &self.server, fields, window, cx),
            name: screen::input("", &self.name, fields, window, cx),
        }
    }

    pub(super) fn code_form(
        &mut self,
        fields: &mut Vec<Subscription>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Screen {
        let placeholder = dbflux_i18n::t!("sync.dialog.code_placeholder");

        Screen::Code(screen::input(placeholder, "", fields, window, cx))
    }

    pub(super) fn show_join_code(
        &mut self,
        code: Secret,
        check: Secret,
        until: SystemTime,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let left = until.duration_since(SystemTime::now()).unwrap_or_default();
        let deadline = cx.background_executor().now() + left;
        let tick = cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(TICK).await;
                if let Err(error) = this.update(cx, |_, cx| cx.notify()) {
                    log::debug!("sync: the dialog closed: {error}");
                    return;
                }
            }
        });
        let screen = Screen::JoinCode {
            code,
            check,
            deadline,
            copied: false,
            _tick: tick,
        };
        self.fields.clear();
        self.set_screen(screen, window, cx);
    }

    /// The answer to the question. There is one for each time it is asked.
    pub(super) fn answer_codes(
        &mut self,
        matches: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.is_busy() || !matches!(self.screen, Screen::Compare { .. }) {
            return;
        }
        self.differed = !matches;
        let step = if matches {
            Step::CodesMatch
        } else {
            Step::CodesDiffer
        };
        self.step(step, window, cx);
    }

    /// The main button of the screens of this module.
    pub(super) fn act_on_devices(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let request = match &self.screen {
            Screen::Join { server, name } => {
                self.server = text_of(server, cx);
                self.name = text_of(name, cx);
                self.join_request()
            }
            Screen::Code(code) => Request::Approve {
                code: secret_of(code, cx),
            },
            Screen::Ended { retry, .. } => match retry {
                Retry::Join | Retry::NewCode => self.join_request(),
                Retry::Approve(code) => Request::Approve { code: code.clone() },
                Retry::Step => return self.step(Step::TryAgain, window, cx),
                Retry::None => return self.close(window, cx),
            },
            _ => return self.close(window, cx),
        };

        self.open_flow(request, window, cx);
    }

    fn join_request(&self) -> Request {
        Request::Join {
            server: self.server.clone(),
            name: self.name.clone(),
        }
    }

    fn show_ending(
        &mut self,
        message: String,
        retry: Retry,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.reason = None;
        self.fields.clear();
        self.set_screen(Screen::Ended { message, retry }, window, cx);
    }

    /// The worker ended the flow and no request says why.
    pub(super) fn ended_screen(
        &mut self,
        reason: &Reason,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let message = self.ending(reason, cx);
        let retry = if self.kind == DialogKind::Join && !self.server.is_empty() {
            Retry::NewCode
        } else {
            Retry::None
        };
        self.flow = None;
        self.show_ending(message, retry, window, cx);
    }

    /// The person said that the check codes differ, and the flow is over.
    pub(super) fn show_differ(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let (message, retry) = if self.kind == DialogKind::Join {
            (
                dbflux_i18n::t!("sync.dialog.differ_join", name = self.name),
                Retry::NewCode,
            )
        } else {
            (dbflux_i18n::t!("sync.dialog.differ_approve"), Retry::None)
        };
        self.flow = None;
        self.show_ending(message, retry, window, cx);
    }

    /// A request of a join or an approval failed.
    pub(super) fn failed_to_add(
        &mut self,
        reason: Reason,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if std::mem::take(&mut self.closed_by_worker) {
            self.flow = None;
            // They differ whatever happened to the reply that was to be dropped.
            if self.differed {
                self.show_differ(window, cx);
                return;
            }
        }
        let lost = matches!(
            reason,
            Reason::Offline | Reason::Server(_) | Reason::TryAgain
        );

        let retry = match &self.screen {
            // What a form refuses is said on it.
            Screen::Join { .. } if reason != Reason::Offline => {
                self.reason = Some(reason);
                return;
            }
            Screen::Join { .. } => Retry::Join,
            Screen::Code(_)
                if matches!(
                    reason,
                    Reason::BadCode
                        | Reason::NoRequest
                        | Reason::NotThisCode
                        | Reason::Expired { added: None }
                ) =>
            {
                self.reason = Some(reason);
                return;
            }
            Screen::Code(code) if lost => Retry::Approve(secret_of(code, cx)),
            Screen::Code(_) => Retry::None,
            // A retry of an approval that was not reached keeps its code.
            Screen::Ended {
                retry: Retry::Approve(code),
                ..
            } if lost => Retry::Approve(code.clone()),
            Screen::Ended {
                retry: Retry::Join, ..
            } if lost => Retry::Join,
            _ if self.alive && self.flow.is_some() && lost => Retry::Step,
            _ if self.kind == DialogKind::Join && !self.server.is_empty() => Retry::NewCode,
            _ => Retry::None,
        };
        let message = self.ending(&reason, cx);
        self.show_ending(message, retry, window, cx);
    }

    /// What an ending says.
    fn ending(&self, reason: &Reason, cx: &gpui::App) -> String {
        let joining = self.kind == DialogKind::Join;
        let text = |key: &str| dbflux_i18n::t!(key);

        match reason {
            Reason::Offline if joining => text("sync.dialog.join_unreachable"),
            Reason::Offline => text("sync.dialog.approve_lost"),
            Reason::Expired { added: Some(added) } if !joining => dbflux_i18n::t!(
                "sync.dialog.expired_added",
                device = self.added_name(*added, cx)
            ),
            Reason::Expired { .. } => text("sync.dialog.expired"),
            Reason::ReplyRefused => {
                dbflux_i18n::t!("sync.dialog.reply_refused", name = self.name)
            }
            Reason::RevokedWhileJoining => text("sync.dialog.revoked_joining"),
            Reason::AnsweredByOther { added, also } => {
                // With two, the second is the one that was compared here.
                let added: Vec<String> = match (added, also) {
                    (Some(other), Some(compared)) => {
                        vec![self.known_name(*other, cx), self.added_name(*compared, cx)]
                    }
                    _ => added
                        .iter()
                        .chain(also)
                        .map(|device| self.added_name(*device, cx))
                        .collect(),
                };
                if added.is_empty() {
                    text("sync.dialog.code_taken")
                } else {
                    dbflux_i18n::t!("sync.dialog.answered_added", device = added.join(", "))
                }
            }
            Reason::CodeTaken => text("sync.dialog.code_taken"),
            Reason::BadCode | Reason::NoRequest | Reason::NotThisCode => {
                text("sync.dialog.no_request")
            }
            reason => self.general(reason),
        }
    }

    /// The device that was compared, or what the account knows of it.
    fn added_name(&self, device: DeviceId, cx: &gpui::App) -> String {
        self.compared
            .clone()
            .unwrap_or_else(|| self.known_name(device, cx))
    }

    /// The name the account has for `device`, or its id.
    fn known_name(&self, device: DeviceId, cx: &gpui::App) -> String {
        self.sync
            .read(cx)
            .state()
            .devices
            .iter()
            .find(|known| known.id == device)
            .and_then(|known| known.name.clone())
            .unwrap_or_else(|| short_id(device))
    }
}
