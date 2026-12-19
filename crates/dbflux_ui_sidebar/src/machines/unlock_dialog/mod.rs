//! Unlocking a machine's encrypted secret store (04): the passphrase prompt
//! and what it says in each state.
//!
//! Every number on the prompt comes from the machine: the attempts left and
//! the wait travel in the refusal, and the store's state arrives as the
//! machine reports it, so the prompt follows a store that was unlocked or
//! created elsewhere without a refresh. The desktop counts nothing itself;
//! the one thing it keeps is the moment a wait ends, to count the button
//! down.

mod view;

use std::time::{Duration, Instant};

use dbflux_app::machine_links::{StoreView, StoreWatch};
use dbflux_components::controls::{InputEvent, InputState};
use dbflux_components::modals::ModalFocus;
use dbflux_ipc::daemon_socket::{OperatorOp, StoreState};
use dbflux_machine_link::{UnlockPhase, UnlockPrompt};
use dbflux_ui_base::toast::Toast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::*;
use gpui::{Context, Entity, EventEmitter, Subscription, Task, Window};

use super::model::{StoreKind, age_unit};
use super::panel::MachinesPanel;

#[cfg(test)]
mod tests;

/// What the toast after an unlock says of the connections that are back.
pub(crate) fn unlocked_body(waiting: u32) -> String {
    match waiting {
        0 => dbflux_i18n::t!("machines.unlock.done_body_none"),
        1 => dbflux_i18n::t!("machines.unlock.done_body_one"),
        count => dbflux_i18n::t!("machines.unlock.done_body", count = count),
    }
}

/// Names as a sentence reads them: "a", "a and b", "a, b and c".
pub(crate) fn join_names(names: &[String]) -> String {
    match names {
        [] => String::new(),
        [only] => only.clone(),
        [head @ .., last] => dbflux_i18n::t!(
            "machines.unlock.names_and",
            head = head.join(", "),
            last = last.clone()
        ),
    }
}

/// Emitted when the prompt closes, whatever the way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnlockMachineClosed;

struct Target {
    machine_id: String,
    name: String,
}

pub struct UnlockMachineDialog {
    panel: Entity<MachinesPanel>,
    visible: bool,
    focus: ModalFocus,
    target: Option<Target>,
    passphrase: Entity<InputState>,
    revealed: bool,
    prompt: UnlockPrompt,
    store: Option<StoreView>,
    /// Follows what the machine reports of its store while the prompt is open.
    watcher: Option<Task<()>>,
    /// Counts the button down while a wait runs.
    ticker: Option<Task<()>>,
    task: Option<Task<()>>,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<UnlockMachineClosed> for UnlockMachineDialog {}

impl UnlockMachineDialog {
    pub fn new(panel: Entity<MachinesPanel>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let passphrase = cx.new(|cx| InputState::new(window, cx).masked(true));
        let subscriptions = vec![
            cx.observe(&passphrase, |_, _, cx| cx.notify()),
            cx.subscribe(&passphrase, |this, _, event: &InputEvent, cx| {
                if matches!(event, InputEvent::PressEnter { .. }) {
                    this.submit(cx);
                }
            }),
        ];
        Self {
            panel,
            visible: false,
            focus: ModalFocus::new(cx),
            target: None,
            passphrase,
            revealed: false,
            prompt: UnlockPrompt::new(),
            store: None,
            watcher: None,
            ticker: None,
            task: None,
            _subscriptions: subscriptions,
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    pub fn open(&mut self, machine_id: &str, window: &mut Window, cx: &mut Context<Self>) {
        let Some(record) = self.panel.read(cx).record(machine_id) else {
            return;
        };
        let name = record.display_name().to_string();
        let host = self.panel.read(cx).host();
        self.target = Some(Target {
            machine_id: machine_id.to_string(),
            name,
        });
        self.prompt = UnlockPrompt::new();
        self.revealed = false;
        self.passphrase.update(cx, |input, cx| {
            input.set_value("", window, cx);
            input.set_masked(true, window, cx);
        });
        self.store = host.as_ref().and_then(|host| host.store_view(machine_id));
        if let Some(view) = &self.store {
            self.prompt.observe(view);
        }
        self.visible = true;
        self.focus.focus_on_next_render();
        if let Some(host) = host {
            self.follow_store(host.subscribe_store(machine_id), cx);
        }
        cx.notify();
    }

    /// Applies each report of the machine's store to the prompt.
    fn follow_store(&mut self, mut receiver: StoreWatch, cx: &mut Context<Self>) {
        self.watcher = Some(cx.spawn(async move |this, cx| {
            while receiver.changed().await.is_ok() {
                let view = receiver.borrow_and_update().clone();
                let alive = this.update(cx, |this, cx| this.store_reported(view, cx));
                if alive.is_err() {
                    return;
                }
            }
        }));
    }

    pub(crate) fn store_reported(&mut self, view: Option<StoreView>, cx: &mut Context<Self>) {
        if let Some(view) = &view {
            self.prompt.observe(view);
            if view.state == StoreState::Unlocked && self.visible {
                self.store = Some(view.clone());
                self.close(cx);
                return;
            }
        }
        if view.is_some() {
            self.store = view;
        }
        cx.notify();
    }

    pub(crate) fn machine_name(&self) -> &str {
        self.target
            .as_ref()
            .map_or("", |target| target.name.as_str())
    }

    #[cfg(test)]
    pub(crate) fn prompt(&self) -> &UnlockPrompt {
        &self.prompt
    }

    /// Whether Unlock does anything now: something is typed and the machine
    /// would check it.
    pub(crate) fn can_submit(&self, cx: &gpui::App) -> bool {
        !self.passphrase.read(cx).value().is_empty() && self.prompt.can_submit(Instant::now())
    }

    pub(crate) fn submit(&mut self, cx: &mut Context<Self>) {
        if !self.can_submit(cx) {
            return;
        }
        let (Some(target), Some(host)) = (self.target.as_ref(), self.panel.read(cx).host()) else {
            return;
        };
        let machine_id = target.machine_id.clone();
        let machine = target.name.clone();
        let passphrase = dbflux_ipc::daemon_socket::SecretValue::new(
            self.passphrase.read(cx).value().to_string(),
        );
        self.prompt.begin(Instant::now());
        cx.notify();

        let request = host.request(&machine_id, OperatorOp::UnlockStore { passphrase });
        self.task = Some(cx.spawn(async move |this, cx| {
            let answer = match cx.background_executor().spawn(request).await {
                Ok(Ok(reply)) => Ok(reply),
                Ok(Err(error)) => Err(error.to_string()),
                Err(error) => Err(error.to_string()),
            };
            this.update(cx, |this, cx| this.answered(&machine, answer, cx))
                .ok();
        }));
    }

    fn answered(
        &mut self,
        machine: &str,
        answer: Result<dbflux_ipc::daemon_socket::OperatorReply, String>,
        cx: &mut Context<Self>,
    ) {
        match answer {
            Ok(reply) => self.prompt.finish(&reply, Instant::now()),
            Err(error) => self.prompt.fail(error),
        }

        match self.prompt.phase() {
            UnlockPhase::Unlocked => {
                self.announce_unlocked(machine, cx);
                self.close(cx);
                return;
            }
            UnlockPhase::Throttled => self.ensure_ticker(cx),
            UnlockPhase::Failed { detail } => {
                report_error(
                    UserFacingError::new(
                        ErrorKind::Auth,
                        dbflux_i18n::t!("machines.unlock.failed_title", machine = machine),
                    )
                    .with_cause(detail.clone()),
                    cx,
                );
            }
            _ => {}
        }
        cx.notify();
    }

    fn announce_unlocked(&self, machine: &str, cx: &mut Context<Self>) {
        // A store that just opened reports none waiting, so the count is the
        // one the machine gave while it was locked.
        let waiting = self
            .prompt
            .waiting_while_locked()
            .unwrap_or_else(|| u32::try_from(self.waiting_names(cx).len()).unwrap_or(u32::MAX));
        Toast::success(dbflux_i18n::t!(
            "machines.unlock.done_title",
            machine = machine
        ))
        .body(unlocked_body(waiting))
        .push(cx);
    }

    /// The names of the machine's connections that keep a value in its
    /// store, from the listing the panel holds.
    pub(crate) fn waiting_names(&self, cx: &gpui::App) -> Vec<String> {
        self.target
            .as_ref()
            .map(|target| {
                self.panel
                    .read(cx)
                    .profile_names_needing_secrets(&target.machine_id)
            })
            .unwrap_or_default()
    }

    /// Re-renders once a second while a wait runs, so the button counts down
    /// and enables itself when the machine would check a passphrase again.
    fn ensure_ticker(&mut self, cx: &mut Context<Self>) {
        if self.ticker.is_some() {
            return;
        }
        self.ticker = Some(cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(Duration::from_secs(1)).await;
                let keep = this.update(cx, |this, cx| {
                    let waiting = this.prompt.retry_seconds(Instant::now()).is_some();
                    if !waiting {
                        this.ticker = None;
                    }
                    cx.notify();
                    waiting
                });
                if !matches!(keep, Ok(true)) {
                    return;
                }
            }
        }));
    }

    pub(crate) fn toggle_reveal(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.revealed = !self.revealed;
        let masked = !self.revealed;
        self.passphrase
            .update(cx, |input, cx| input.set_masked(masked, window, cx));
        cx.notify();
    }

    pub(crate) fn cancel(&mut self, cx: &mut Context<Self>) {
        self.close(cx);
    }

    fn close(&mut self, cx: &mut Context<Self>) {
        self.visible = false;
        self.target = None;
        self.watcher = None;
        self.ticker = None;
        self.task = None;
        self.store = None;
        self.focus.restore(cx);
        cx.emit(UnlockMachineClosed);
        cx.notify();
    }

    /// What the prompt's lead line says of when the machine started.
    pub(crate) fn restarted_ago(&self) -> Option<String> {
        let view = self.store.as_ref()?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as i64)
            .ok()?;
        let elapsed = now.saturating_sub(view.started_at_epoch_ms).max(0) as u64;
        let (unit, count) = age_unit(elapsed);
        Some(dbflux_i18n::t!(unit, count = count))
    }

    pub(crate) fn store_kind(&self) -> Option<StoreKind> {
        self.store.as_ref().map(|view| view.state.into())
    }
}
