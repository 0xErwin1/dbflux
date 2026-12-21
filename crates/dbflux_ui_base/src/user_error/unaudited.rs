//! What the operator is told when a linked machine ran an action and could not
//! write its audit row.

use dbflux_app::machine_links::RemoteConfirmations;
use dbflux_core::observability::EventSeverity;
use futures::StreamExt as _;
use gpui::Context;

use super::{ErrorKind, UserFacingError, report_error};

/// The warning for an action that ran on a linked machine and is not in that
/// machine's audit log: the machine could not write its audit row. It names
/// the machine and keeps the machine's own words as the cause.
pub fn audit_unavailable_error(machine: &str, detail: &str) -> UserFacingError {
    UserFacingError::new(
        ErrorKind::Driver,
        dbflux_i18n::t!("machines.audit_unavailable.summary", machine = machine),
    )
    .with_cause(dbflux_i18n::t!(
        "machines.audit_unavailable.cause",
        machine = machine,
        detail = detail
    ))
    .with_severity(EventSeverity::Warn)
}

/// Starts telling the operator, as a warning toast, about each action that ran
/// on a machine without an audit row and whose answer holds no result to say it
/// on. It stops with `host`. Until it runs, such a notice is only logged.
pub fn show_unaudited_actions<T: 'static>(
    confirmations: &RemoteConfirmations,
    cx: &mut Context<T>,
) {
    let Some(mut notices) = confirmations.take_notices() else {
        return;
    };

    cx.spawn(async move |host, cx| {
        while let Some(notice) = notices.next().await {
            let told = host.update(cx, |_, cx| {
                report_error(audit_unavailable_error(&notice.machine, &notice.detail), cx);
            });
            if told.is_err() {
                return;
            }
        }
    })
    .detach();
}
