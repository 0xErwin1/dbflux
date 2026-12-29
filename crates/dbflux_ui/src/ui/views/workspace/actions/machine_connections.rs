//! The connection window on a linked machine, and the sign-in it asks for.

use dbflux_app::machine_links::RemoteProfileEntry;
use dbflux_ipc::daemon_socket::OperatorOp;
use dbflux_machine_link::{AdminRefusal, read_drivers};
use dbflux_ui_base::MachineSignInRequested;
use dbflux_ui_base::machine_text::{refusal_lines, report_machine_lines};
use dbflux_ui_windows::connection_manager::{
    MachineConnection, MachineTarget, machine_drivers, read_machine_connection,
};

use super::*;
use crate::ui::labels::{connections_edit_window_title, connections_manager_window_title};

/// The options of a connection window, its title naming the machine.
fn machine_window_options(title: String, machine: &str, cx: &App) -> WindowOptions {
    let mut options = WindowOptions {
        app_id: Some(dbflux_core::ReleaseChannel::current().app_id().into()),
        titlebar: Some(TitlebarOptions {
            title: Some(format!("{title} — {machine}").into()),
            ..Default::default()
        }),
        window_bounds: Some(WindowBounds::Windowed(
            dbflux_ui_windows::connection_manager::window_bounds(cx),
        )),
        focus: true,
        ..Default::default()
    };
    platform::apply_window_options(
        &mut options,
        dbflux_ui_windows::connection_manager::WINDOW_MIN_WIDTH,
        dbflux_ui_windows::connection_manager::WINDOW_MIN_HEIGHT,
    );
    options
}

fn open_machine_window(
    options: WindowOptions,
    cx: &mut App,
    build: impl FnOnce(&mut Window, &mut Context<ConnectionManagerWindow>) -> ConnectionManagerWindow
    + 'static,
) {
    let title = options
        .titlebar
        .as_ref()
        .and_then(|titlebar| titlebar.title.clone())
        .unwrap_or_default();
    let opened = cx.open_window(options, move |window, cx| {
        dbflux_ui_base::ui_automation::install(window, cx);
        let manager = cx.new(|cx| build(window, cx));
        cx.new(|cx| Root::new(manager, window, cx))
    });
    cx.spawn(async move |cx| {
        if let Err(error) = opened.await {
            report_error_async(
                UserFacingError::new(
                    ErrorKind::User,
                    dbflux_i18n::t!(
                        "document.delimited.error.open_failed",
                        name = title.as_ref()
                    ),
                )
                .with_cause(format!("{error}")),
                cx,
            );
        }
    })
    .detach();
}

impl Workspace {
    pub(in crate::ui::views::workspace) fn open_machine_connection_editor(
        &self,
        entry: RemoteProfileEntry,
        cx: &mut Context<Self>,
    ) {
        let app_state = self.app_state.clone();
        let Ok(host) = app_state.read(cx).machines_host() else {
            return;
        };
        let title = connections_edit_window_title();
        let target = MachineTarget {
            host,
            machine_id: entry.machine_id,
            machine_name: entry.machine_name,
        };
        let remote_id = entry.summary.id;
        let read = read_machine_connection(&target, &remote_id);

        // The window opens with the settings, so nothing typed can be
        // overwritten by them.
        cx.spawn(async move |_this, cx| {
            let settings = cx.background_executor().spawn(read).await;
            cx.update(|cx| match settings {
                Ok(settings) => {
                    let options = machine_window_options(title, &target.machine_name, cx);
                    let connection = MachineConnection {
                        remote_id,
                        settings,
                    };
                    open_machine_window(options, cx, move |window, cx| {
                        ConnectionManagerWindow::new_for_edit_on_machine(
                            app_state, target, connection, window, cx,
                        )
                    });
                }
                Err(lines) => report_machine_lines(ErrorKind::Network, lines, cx),
            });
        })
        .detach();
    }

    /// Asks the machine which drivers it serves, then opens the window of a
    /// new connection with them.
    pub(in crate::ui::views::workspace) fn open_connection_manager_on_machine(
        &self,
        machine_id: String,
        cx: &mut Context<Self>,
    ) {
        let app_state = self.app_state.clone();
        let Ok(host) = app_state.read(cx).machines_host() else {
            return;
        };
        let machines = match host.machines() {
            Ok(machines) => machines,
            Err(error) => {
                report_error(
                    UserFacingError::new(ErrorKind::Storage, error.to_string()),
                    cx,
                );
                return;
            }
        };
        let Some(machine_name) = machines
            .iter()
            .find(|machine| machine.id() == machine_id)
            .map(|machine| machine.display_name().to_string())
        else {
            return;
        };
        let request = host.request(&machine_id, OperatorOp::ListDrivers);
        let target = MachineTarget {
            host,
            machine_id,
            machine_name,
        };

        cx.spawn(async move |_this, cx| {
            let drivers = match cx.background_executor().spawn(request).await {
                Ok(Ok(reply)) => read_drivers(&reply),
                Ok(Err(error)) => Err(AdminRefusal::unreachable(error.to_string())),
                Err(error) => Err(AdminRefusal::unreachable(error.to_string())),
            };
            cx.update(|cx| match drivers {
                Ok(served) => {
                    let drivers = machine_drivers(app_state.read(cx), &served);
                    let options = machine_window_options(
                        connections_manager_window_title(),
                        &target.machine_name,
                        cx,
                    );
                    open_machine_window(options, cx, move |window, cx| {
                        ConnectionManagerWindow::new_on_machine(
                            app_state, target, &drivers, window, cx,
                        )
                    });
                }
                Err(refusal) => {
                    let lines = refusal_lines(&refusal, &target.machine_name);
                    report_machine_lines(ErrorKind::Network, lines, cx);
                }
            });
        })
        .detach();
    }

    /// Shows the sign-in dialog for a login a connection window waits on.
    pub(in crate::ui::views::workspace) fn show_machine_sign_in(
        &mut self,
        request: &MachineSignInRequested,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        window.activate_window();
        self.start_pipeline_progress(
            request.profile_id,
            request.profile_name.clone(),
            Some(request.machine_name.clone()),
            request.watcher.clone(),
            window,
            cx,
        );
    }
}
