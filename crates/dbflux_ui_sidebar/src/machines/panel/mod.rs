//! The linked machines section of the connections sidebar (01, 06, 08).
//!
//! The section owns what the sidebar shows for each machine: its record, the
//! state of its link and the menu. It asks the workspace, through
//! [`MachinesPanelEvent`], to open the dialogs; it never opens a window itself.
//! Every link state reaches it from the link's own `watch` channel, so the row
//! reads what the link reports and nothing probes the machine from here.

use std::collections::HashMap;
use std::sync::Arc;

use dbflux_app::machine_links::MachinesHost;
use dbflux_components::composites::menu_frame;
use dbflux_components::controls::Button;
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Icon, Spinner, Status, StatusIndicator, Text};
use dbflux_components::tokens::{FontSizes, Heights, Spacing};
use dbflux_machine_link::{LinksError, MachineRecord};
use dbflux_ui_base::app_state_entity::AppStateEntity;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use gpui::prelude::*;
use gpui::{Context, Entity, EventEmitter, FontWeight, SharedString, Task, Window, div, px};
use gpui_component::ActiveTheme;

use super::model::{MachineAction, MachineRow, RowState, RowTone};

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
    menu_open: Option<String>,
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
            menu_open: None,
            #[cfg(test)]
            test_rows: None,
        };
        panel.refresh(cx);
        panel
    }

    pub fn host(&self) -> Option<Arc<MachinesHost>> {
        self.host.as_ref().ok().cloned()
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

    fn rows(&self) -> Vec<MachineRow> {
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
        self.menu_open = None;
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

    fn toggle_menu(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        self.menu_open = match self.menu_open.as_deref() {
            Some(open) if open == machine_id => None,
            _ => Some(machine_id.to_string()),
        };
        cx.notify();
    }
}

fn status_of(tone: RowTone) -> Status {
    match tone {
        RowTone::Connected => Status::Connected,
        RowTone::Busy => Status::Busy,
        RowTone::Warning => Status::Warning,
        RowTone::Danger => Status::Error,
        RowTone::Idle => Status::Idle,
    }
}

fn action_label(action: MachineAction, menu: bool) -> String {
    let key = match (action, menu) {
        (MachineAction::Enroll, false) => "machines.action.enroll",
        (MachineAction::Connect, false) => "machines.action.connect",
        (MachineAction::Disconnect, false) => "machines.action.disconnect",
        (MachineAction::Details, false) => "machines.action.details",
        (MachineAction::CheckAgain, false) => "machines.action.check_again",
        (MachineAction::Unlink, false) => "machines.action.unlink",
        (MachineAction::Enroll, true) => "machines.menu.enroll",
        (MachineAction::Connect, true) => "machines.menu.connect",
        (MachineAction::Disconnect, true) => "machines.menu.disconnect",
        (MachineAction::Details, true) => "machines.menu.details",
        (MachineAction::CheckAgain, true) => "machines.menu.check_again",
        (MachineAction::Unlink, true) => "machines.menu.unlink",
    };
    dbflux_i18n::t!(key)
}

fn state_badge_text(state: &RowState) -> String {
    match state {
        RowState::Connected { server_version } => format!("v{server_version}"),
        other => dbflux_i18n::t!(other.label_key()),
    }
}

/// The muted line under the name: the link's own message and the countdown.
fn detail_text(row: &MachineRow) -> Option<String> {
    match &row.state {
        RowState::NotEnrolled => Some(dbflux_i18n::t!("machines.hint.not_enrolled")),
        RowState::Disconnected => Some(dbflux_i18n::t!("machines.hint.disconnected")),
        RowState::Connecting { attempt } => {
            Some(dbflux_i18n::t!("machines.row.attempt", attempt = attempt))
        }
        RowState::Connected { .. } => None,
        RowState::Unreachable {
            detail,
            attempt,
            retry_in_seconds,
        } => Some(format!(
            "{detail}\n{}",
            dbflux_i18n::t!(
                "machines.row.attempt_retry",
                attempt = attempt,
                seconds = retry_in_seconds
            )
        )),
        _ => row.detail(),
    }
}

impl Render for MachinesPanel {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let border = cx.theme().border;
        let rows = self.rows();

        let header = div()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .px(Spacing::SM)
            .py(Spacing::XS)
            .child(div().flex_1().min_w_0().truncate().child(
                Text::label(dbflux_i18n::t!("machines.section.title")).font_size(FontSizes::SM),
            ))
            .child(
                Button::new("machines-link", dbflux_i18n::t!("machines.section.link"))
                    .ghost()
                    .inline()
                    .icon(AppIcon::Plus)
                    .icon_only()
                    .on_click(
                        cx.listener(|_, _, _, cx| cx.emit(MachinesPanelEvent::LinkRequested)),
                    ),
            );

        let body = if !rows.is_empty() {
            let rendered: Vec<_> = rows
                .iter()
                .map(|row| self.render_row(row, cx).into_any_element())
                .collect();
            div().flex().flex_col().children(rendered)
        } else {
            let text = match &self.host {
                Err(reason) => {
                    dbflux_i18n::t!("machines.section.unavailable", reason = reason)
                }
                Ok(_) => dbflux_i18n::t!("machines.section.empty"),
            };
            div()
                .px(Spacing::SM)
                .py(Spacing::XS)
                .child(Text::body(text).muted_foreground())
        };

        div()
            .id("machines-panel")
            .flex()
            .flex_col()
            .flex_shrink_0()
            .max_h(px(320.0))
            .overflow_y_scroll()
            .border_t_1()
            .border_color(border)
            .child(header)
            .child(body)
    }
}

impl MachinesPanel {
    fn render_row(&self, row: &MachineRow, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme();
        let id = row.id.clone();
        let menu_open = self.menu_open.as_deref() == Some(row.id.as_str());
        let connecting = matches!(row.state, RowState::Connecting { .. });

        let badge = StatusIndicator::new(status_of(row.tone())).label(state_badge_text(&row.state));
        let menu_button = {
            let id = id.clone();
            Button::new(
                SharedString::from(format!("machine-menu-{id}")),
                dbflux_i18n::t!("machines.row.menu", name = row.name),
            )
            .ghost()
            .inline()
            .icon(AppIcon::ChevronDown)
            .icon_only()
            .on_click(cx.listener(move |this, _, _, cx| this.toggle_menu(&id, cx)))
        };

        let actions = row.inline_actions().into_iter().map(|action| {
            let id = id.clone();
            Button::new(
                SharedString::from(format!("machine-{}-{}", action.id(), id)),
                action_label(action, false),
            )
            .ghost()
            .inline()
            .on_click(cx.listener(move |this, _, _, cx| this.run_action(&id, action, cx)))
        });

        div()
            .id(SharedString::from(format!("machine-row-{}", row.id)))
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .px(Spacing::SM)
            .py(Spacing::XS)
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::SM)
                    .child(
                        Icon::new(AppIcon::Server)
                            .size(Heights::ICON_SM)
                            .color(theme.muted_foreground),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .truncate()
                            .child(Text::body(row.name.clone()).font_weight(FontWeight::SEMIBOLD)),
                    )
                    .when(connecting, |el| el.child(Spinner::live()))
                    .child(badge)
                    .child(menu_button),
            )
            .child(
                Text::body(row.address.clone())
                    .font_size(FontSizes::SM)
                    .muted_foreground(),
            )
            .when_some(detail_text(row), |el, text| {
                el.child(Text::body(text).font_size(FontSizes::SM).muted_foreground())
            })
            .child(div().flex().flex_wrap().gap(Spacing::XS).children(actions))
            .when(menu_open, |el| el.child(self.render_menu(row, cx)))
    }

    fn render_menu(&self, row: &MachineRow, cx: &mut Context<Self>) -> impl IntoElement {
        let danger = cx.theme().danger;
        let entries = row.menu_actions().into_iter().map(|action| {
            let id = row.id.clone();
            let entry = Button::new(
                SharedString::from(format!("machine-menu-{}-{}", action.id(), id)),
                action_label(action, true),
            )
            .ghost()
            .inline()
            .w_full()
            .on_click(cx.listener(move |this, _, _, cx| this.run_action(&id, action, cx)));
            if action == MachineAction::Unlink {
                entry.text_color(danger)
            } else {
                entry
            }
        });

        menu_frame(cx).children(entries)
    }
}

#[cfg(test)]
mod tests;
