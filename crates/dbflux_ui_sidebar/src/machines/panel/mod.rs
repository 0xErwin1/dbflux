//! The linked machines the connections tree shows (01, 06, 08).
//!
//! The model owns each machine's record and the state of its link, and the
//! tree draws them. It asks the workspace, through [`MachinesPanelEvent`], to
//! open the dialogs; it never opens a window itself. Every link state reaches
//! it from the link's own `watch` channel, so a row reads what the link
//! reports and nothing probes the machine from here.

use std::collections::HashMap;
use std::sync::Arc;

use dbflux_app::machine_links::MachinesHost;
use dbflux_machine_link::{LinksError, MachineRecord};
use dbflux_ui_base::app_state_entity::AppStateEntity;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use gpui::{Context, Entity, EventEmitter, Task};

use super::model::{MachineAction, MachineRow};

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
            #[cfg(test)]
            test_rows: None,
        };
        panel.refresh(cx);
        panel
    }

    pub fn host(&self) -> Option<Arc<MachinesHost>> {
        self.host.as_ref().ok().cloned()
    }

    /// Why linked machines are unavailable on this system, when they are.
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
                    this.update(cx, |this, cx| this.apply(machines, cx)).ok();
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
        for machine in &machines {
            self.watch(machine.id(), cx);
        }
        self.records = machines;
        cx.notify();
    }

    /// Re-renders the row on every state its link publishes. The watcher is
    /// replaced whenever the machine gets a new link, whose channel is new.
    fn watch(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let Some(mut receiver) = self.host().and_then(|host| host.subscribe(machine_id)) else {
            self.watchers.remove(machine_id);
            return;
        };
        let task = cx.spawn(async move |this, cx| {
            while receiver.changed().await.is_ok() {
                if this.update(cx, |_, cx| cx.notify()).is_err() {
                    return;
                }
            }
            this.update(cx, |_, cx| cx.notify()).ok();
        });
        self.watchers.insert(machine_id.to_string(), task);
    }

    /// The rows of every linked machine, in the order they were linked.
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
                MachineRow::new(record, link)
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
            MachineAction::Disconnect => {
                if let Some(host) = self.host() {
                    host.disconnect(&machine_id);
                }
            }
        }
        cx.notify();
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
