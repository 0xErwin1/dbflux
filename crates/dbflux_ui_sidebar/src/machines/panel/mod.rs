//! The linked machines the connections tree shows (01, 06, 08).
//!
//! The model owns each machine's record and the state of its link, and the
//! tree draws them. It asks the workspace, through [`MachinesPanelEvent`], to
//! open the dialogs; it never opens a window itself. Every link state reaches
//! it from the link's own `watch` channel, so a row reads what the link
//! reports and nothing probes the machine from here.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dbflux_app::machine_links::MachinesHost;
use dbflux_machine_link::{LinkState, LinksError, MachineRecord};
use dbflux_ui_base::app_state_entity::AppStateEntity;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use gpui::{Context, Entity, EventEmitter, Task};

use super::model::{MachineAction, MachineRow, RowState};

/// What the section asks the workspace to open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MachinesPanelEvent {
    /// The "Link a machine" wizard.
    LinkRequested,
    /// The host key step for a machine that has no pin.
    EnrollRequested { machine_id: String },
    /// The pin-problem dialog of a stopped link.
    DetailsRequested { machine_id: String },
    /// The unlink confirmation.
    UnlinkRequested { machine_id: String },
}

pub struct MachinesPanel {
    host: Result<Arc<MachinesHost>, String>,
    records: Vec<MachineRecord>,
    watchers: HashMap<String, Task<()>>,
    /// When each unreachable machine's next attempt starts, by the attempt
    /// it was noted for.
    retry_deadlines: HashMap<String, (u32, Instant)>,
    ticker: Option<Task<()>>,
    /// Bumped by every refresh, so a slow one cannot overwrite a newer result.
    refresh_generation: u64,
    #[cfg(test)]
    test_rows: Option<Vec<MachineRow>>,
}

impl EventEmitter<MachinesPanelEvent> for MachinesPanel {}

impl MachinesPanel {
    pub fn new(app_state: &Entity<AppStateEntity>, cx: &mut Context<Self>) -> Self {
        let host = app_state
            .read(cx)
            .machines_host()
            .map_err(|error| error.to_string());
        Self::with_host(host, cx)
    }

    pub(crate) fn with_host(
        host: Result<Arc<MachinesHost>, String>,
        cx: &mut Context<Self>,
    ) -> Self {
        let mut panel = Self {
            host,
            records: Vec::new(),
            watchers: HashMap::new(),
            retry_deadlines: HashMap::new(),
            ticker: None,
            refresh_generation: 0,
            #[cfg(test)]
            test_rows: None,
        };
        panel.refresh(cx);
        panel
    }

    pub fn host(&self) -> Option<Arc<MachinesHost>> {
        self.host.as_ref().ok().cloned()
    }

    pub fn unavailable_reason(&self) -> Option<&str> {
        self.host.as_ref().err().map(String::as_str)
    }

    pub fn record(&self, machine_id: &str) -> Option<&MachineRecord> {
        self.records.iter().find(|record| record.id() == machine_id)
    }

    /// Reads the machines again and starts the link of each enrolled one.
    pub fn refresh(&mut self, cx: &mut Context<Self>) {
        let Some(host) = self.host() else {
            return;
        };
        self.refresh_generation += 1;
        let generation = self.refresh_generation;
        cx.spawn(async move |this, cx| {
            let worker = host.clone();
            let loaded = cx
                .background_executor()
                .spawn(async move {
                    let machines = worker.machines()?;
                    let failures = worker.start_links(&machines);
                    Ok::<_, LinksError>((machines, failures))
                })
                .await;

            match loaded {
                Ok((machines, failures)) => {
                    for (_, error) in failures {
                        report_error_async(
                            UserFacingError::new(
                                ErrorKind::Network,
                                dbflux_i18n::t!("machines.section.load_failed"),
                            )
                            .with_cause(error.to_string()),
                            cx,
                        );
                    }
                    this.update(cx, |this, cx| {
                        if this.refresh_generation == generation {
                            this.apply(machines, cx);
                        }
                    })
                    .ok();
                }
                Err(error) => report_error_async(
                    UserFacingError::new(
                        ErrorKind::Storage,
                        dbflux_i18n::t!("machines.section.load_failed"),
                    )
                    .with_cause(error.to_string()),
                    cx,
                ),
            }
        })
        .detach();
    }

    fn apply(&mut self, machines: Vec<MachineRecord>, cx: &mut Context<Self>) {
        self.watchers
            .retain(|id, _| machines.iter().any(|machine| machine.id() == id));
        self.retry_deadlines
            .retain(|id, _| machines.iter().any(|machine| machine.id() == id));
        for machine in &machines {
            self.watch_link(machine.id(), true, cx);
        }
        self.records = machines;
        cx.notify();
    }

    /// Re-renders the row on every state its link publishes. The watcher is
    /// replaced whenever the machine gets a new link, whose channel is new,
    /// and then the countdown of the old link is forgotten.
    pub(crate) fn watch(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        self.watch_link(machine_id, false, cx);
    }

    /// `keep_countdown` is for watching the link the machine already had, as
    /// a refresh does: its retry moment is still the one the supervisor holds.
    fn watch_link(&mut self, machine_id: &str, keep_countdown: bool, cx: &mut Context<Self>) {
        if !keep_countdown {
            self.retry_deadlines.remove(machine_id);
        }
        let Some(mut receiver) = self.host().and_then(|host| host.subscribe(machine_id)) else {
            self.watchers.remove(machine_id);
            return;
        };
        self.note_link_state(machine_id, cx);
        let id = machine_id.to_string();
        let task = cx.spawn(async move |this, cx| {
            while receiver.changed().await.is_ok() {
                let updated = this.update(cx, |this, cx| {
                    this.note_link_state(&id, cx);
                    cx.notify();
                });
                if updated.is_err() {
                    return;
                }
            }
            this.update(cx, |_, cx| cx.notify()).ok();
        });
        self.watchers.insert(machine_id.to_string(), task);
    }

    /// Fixes the moment an unreachable machine retries, the first time its
    /// attempt is seen, so the row can count down to it.
    fn note_link_state(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let state = self.host().and_then(|host| host.link_state(machine_id));
        let Some(LinkState::Unreachable {
            attempt, retry_in, ..
        }) = state
        else {
            self.retry_deadlines.remove(machine_id);
            return;
        };
        if self
            .retry_deadlines
            .get(machine_id)
            .is_none_or(|(noted, _)| *noted != attempt)
        {
            self.retry_deadlines
                .insert(machine_id.to_string(), (attempt, Instant::now() + retry_in));
        }
        self.ensure_ticker(cx);
    }

    /// Re-renders once a second while a machine counts down to a retry.
    fn ensure_ticker(&mut self, cx: &mut Context<Self>) {
        if self.ticker.is_some() {
            return;
        }
        self.ticker = Some(cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(Duration::from_secs(1)).await;
                let keep_going = this.update(cx, |this, cx| {
                    if this.retry_deadlines.is_empty() {
                        this.ticker = None;
                        return false;
                    }
                    cx.notify();
                    true
                });
                if !matches!(keep_going, Ok(true)) {
                    return;
                }
            }
        }));
    }

    pub(crate) fn rows(&self) -> Vec<MachineRow> {
        #[cfg(test)]
        if let Some(rows) = &self.test_rows {
            return rows.clone();
        }

        let host = self.host();
        self.records
            .iter()
            .map(|record| {
                let link = host.as_ref().and_then(|host| host.link_state(record.id()));
                let row = MachineRow::new(record, link);
                match (&row.state, self.retry_deadlines.get(record.id())) {
                    (RowState::Unreachable { attempt, .. }, Some((noted, deadline)))
                        if attempt == noted =>
                    {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        row.with_retry_remaining(remaining)
                    }
                    _ => row,
                }
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn set_rows_for_test(&mut self, rows: Vec<MachineRow>, cx: &mut Context<Self>) {
        self.test_rows = Some(rows);
        cx.notify();
    }

    pub(crate) fn run_action(
        &mut self,
        machine_id: &str,
        action: MachineAction,
        cx: &mut Context<Self>,
    ) {
        let machine_id = machine_id.to_string();
        match action {
            MachineAction::Enroll => cx.emit(MachinesPanelEvent::EnrollRequested { machine_id }),
            MachineAction::Details => cx.emit(MachinesPanelEvent::DetailsRequested { machine_id }),
            MachineAction::Unlink => cx.emit(MachinesPanelEvent::UnlinkRequested { machine_id }),
            MachineAction::Connect | MachineAction::CheckAgain => self.reconnect(machine_id, cx),
            MachineAction::Disconnect => self.disconnect(machine_id, cx),
        }
        cx.notify();
    }

    /// Closing a link waits on the host's lifecycle lock, which a reconnect
    /// in flight may hold while its old link ends, so it runs off the UI
    /// thread.
    fn disconnect(&mut self, machine_id: String, cx: &mut Context<Self>) {
        let Some(host) = self.host() else {
            return;
        };
        cx.spawn(async move |this, cx| {
            cx.background_executor()
                .spawn(async move { host.disconnect(&machine_id) })
                .await;
            this.update(cx, |_, cx| cx.notify()).ok();
        })
        .detach();
    }

    fn reconnect(&mut self, machine_id: String, cx: &mut Context<Self>) {
        let Some(host) = self.host() else {
            return;
        };
        cx.spawn(async move |this, cx| {
            let id = machine_id.clone();
            let result = cx
                .background_executor()
                .spawn(async move { host.reconnect(&id) })
                .await;
            if let Err(error) = result {
                report_error_async(
                    UserFacingError::new(ErrorKind::Network, error.to_string()),
                    cx,
                );
            }
            this.update(cx, |this, cx| this.watch(&machine_id, cx)).ok();
        })
        .detach();
    }
}

#[cfg(test)]
mod tests;
