//! The first sync of the kinds that wait. Nothing is drawn while there is
//! nothing to decide.

use dbflux_app::sync::worker::{Answer, PreviewView, Reason, Refused, Request, Step};
use dbflux_storage::SyncCollection;
use dbflux_ui_base::sync::Choice;
use gpui::{Context, Window};

use super::screen::{ReviewForm, Screen};
use super::{DialogKind, FlowDialog};

mod render;
#[cfg(test)]
mod tests;

/// Whether accepting `view` would do more than add what the account has to this
/// device: something of this device goes up, is renamed or copied, stays
/// behind, or cannot be read.
fn needs_review(view: &PreviewView) -> bool {
    !view.differences.is_empty()
        || !view.stays_here.is_empty()
        || view.unreadable > 0
        || view
            .kinds
            .iter()
            .any(|(_, counts)| counts.added_to_account > 0 || counts.conflicts > 0)
}

impl FlowDialog {
    /// Whether nothing is drawn: the dialog works, and takes no keys.
    pub(in super::super) fn is_silent(&self) -> bool {
        matches!(&self.screen, Screen::Review(form) if !form.shown)
    }

    /// Whether it opened by itself, after this device became a member.
    pub(in super::super) fn is_automatic(&self) -> bool {
        self.kind == DialogKind::FirstSync(None)
    }

    /// Adds what the first sync that this one replaces was asked for.
    pub(in super::super) fn ask_also(&mut self, before: Option<Vec<SyncCollection>>) {
        self.ticked = match (self.ticked.take(), before) {
            (Some(mut ticked), Some(before)) => {
                ticked.extend(before);
                Some(ticked)
            }
            _ => None,
        };
    }

    /// Asks for the preview, after turning the kind on if the account has it
    /// off.
    pub(super) fn open_review(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let DialogKind::FirstSync(kind) = self.kind else {
            return;
        };
        let waits = |kind: SyncCollection| {
            self.sync
                .read(cx)
                .state()
                .kinds
                .iter()
                .any(|held| held.kind == kind && held.waiting)
        };
        let turning_on = kind.filter(|kind| !waits(*kind));
        let form = ReviewForm {
            turning_on,
            ..ReviewForm::default()
        };
        self.set_screen(Screen::Review(form), window, cx);

        match turning_on {
            Some(kind) => self.turn_on(kind, window, cx),
            None => self.open_flow(Request::Preview, window, cx),
        }
    }

    fn turn_on(&mut self, kind: SyncCollection, window: &mut Window, cx: &mut Context<Self>) {
        let request = Request::SetKind {
            kind,
            choice: Choice::On,
        };
        self.reason = None;
        self.pending = self.send(request, window, cx);
        cx.notify();
    }

    /// The worker says what a first sync would do.
    pub(super) fn show_preview(
        &mut self,
        view: &PreviewView,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Screen::Review(form) = &mut self.screen else {
            return;
        };
        form.view = Some(Box::new(view.clone()));

        if form.shown {
            return;
        }
        let asked_for = self
            .ticked
            .as_ref()
            .is_none_or(|ticked| view.kinds.iter().all(|(kind, _)| ticked.contains(kind)));
        if !form.tried && asked_for && !needs_review(view) {
            form.tried = true;
            self.step(Step::Accept, window, cx);
        } else if !form.tried {
            form.shown = true;
            self.focus_next = true;
        }
    }

    pub(super) fn act_on_review(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let alive = self.alive && self.flow.is_some();
        let Screen::Review(form) = &mut self.screen else {
            return;
        };

        if let Some(kind) = form.turning_on {
            self.turn_on(kind, window, cx);
        } else if alive && form.view.is_some() {
            form.tried = true;
            self.step(Step::Accept, window, cx);
        } else {
            self.open_flow(Request::Preview, window, cx);
        }
    }

    pub(super) fn answered_review(
        &mut self,
        answer: &Answer,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let reason = match answer {
            Answer::Done => {
                let Screen::Review(form) = &mut self.screen else {
                    return;
                };
                if self.closed_by_worker {
                    self.close(window, cx);
                } else if form.turning_on.take().is_some() {
                    self.open_flow(Request::Preview, window, cx);
                }
                return;
            }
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
        if let Screen::Review(form) = &mut self.screen {
            form.shown = true;
        }
        self.focus_next = true;
        self.reason = Some(reason);
    }
}
