//! What the operator is told when a linked machine ran an action and could not
//! write its audit row.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use dbflux_app::machine_links::AuditNotices;
use dbflux_core::observability::EventSeverity;
use futures::StreamExt as _;
use gpui::{App, AsyncApp, Context, Global};

use super::{ErrorKind, UserFacingError, record_error, report_error};

/// How long after a machine's last gap another one still updates that
/// machine's count instead of opening a new toast.
pub(super) const WINDOW: Duration = Duration::from_secs(30);

/// The warning for an action that ran on a linked machine and is not in that
/// machine's audit log: the machine could not write its audit row. It names
/// the machine and keeps the machine's own words as the cause.
#[cfg(test)]
pub(super) fn audit_unavailable_error(machine: &str, detail: &str) -> UserFacingError {
    audit_unavailable_error_counted(machine, detail, 1)
}

/// The same warning for `count` actions of one machine; `detail` is the
/// machine's latest words.
pub(super) fn audit_unavailable_error_counted(
    machine: &str,
    detail: &str,
    count: u32,
) -> UserFacingError {
    let (summary, cause) = if count <= 1 {
        (
            dbflux_i18n::t!("machines.audit_unavailable.summary", machine = machine),
            dbflux_i18n::t!(
                "machines.audit_unavailable.cause",
                machine = machine,
                detail = detail
            ),
        )
    } else {
        (
            dbflux_i18n::t!(
                "machines.audit_unavailable.summary_many",
                machine = machine,
                count = count
            ),
            dbflux_i18n::t!(
                "machines.audit_unavailable.cause_many",
                machine = machine,
                detail = detail
            ),
        )
    };

    UserFacingError::new(ErrorKind::Driver, summary)
        .with_cause(cause)
        .with_severity(EventSeverity::Warn)
}

struct Shown {
    count: u32,
    toast: Option<u64>,
    last: Instant,
}

/// What to do about one more gap of a machine.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Step {
    /// Actions of the machine in the toast, this one included.
    pub count: u32,
    /// Whether a toast carries this count; otherwise the operator already
    /// closed it and the gap is only recorded.
    pub show: bool,
    /// The toast this one replaces.
    pub dismiss: Option<u64>,
}

/// The toast each machine's audit gaps share, so a machine that keeps running
/// actions without its audit row updates one toast instead of stacking them.
#[derive(Default)]
pub(super) struct GapToasts {
    machines: HashMap<String, Shown>,
}

impl Global for GapToasts {}

impl GapToasts {
    pub(super) fn note(
        &mut self,
        machine: &str,
        now: Instant,
        on_screen: impl Fn(u64) -> bool,
    ) -> Step {
        if let Some(shown) = self.machines.get_mut(machine) {
            let live = shown.toast.filter(|id| on_screen(*id));
            if live.is_some() || now.saturating_duration_since(shown.last) < WINDOW {
                shown.count += 1;
                shown.last = now;
                return Step {
                    count: shown.count,
                    show: live.is_some(),
                    dismiss: live,
                };
            }
        }

        self.machines.insert(
            machine.to_string(),
            Shown {
                count: 1,
                toast: None,
                last: now,
            },
        );

        Step {
            count: 1,
            show: true,
            dismiss: None,
        }
    }

    /// Remembers the toast now showing `machine`'s count.
    pub(super) fn shown(&mut self, machine: &str, toast: Option<u64>) {
        if let Some(shown) = self.machines.get_mut(machine) {
            shown.toast = toast;
        }
    }
}

/// Tells the operator that `machine` ran an action without its audit row.
/// While a toast for that machine is on screen, or the operator closed one
/// moments ago, the gap updates it (a count, and the machine's latest words)
/// instead of adding another. Every gap is still recorded.
pub fn report_audit_gap(machine: &str, detail: &str, cx: &mut App) {
    use crate::toast::{ToastGlobal, ToastHost};

    let mut toasts = std::mem::take(cx.default_global::<GapToasts>());
    let host = cx.try_global::<ToastGlobal>().map(|g| g.host.clone());
    let on_screen = |id: u64| {
        host.as_ref()
            .is_some_and(|host| host.read(cx).toast_controls(id).is_some())
    };

    let step = toasts.note(machine, Instant::now(), on_screen);
    let error = audit_unavailable_error_counted(machine, detail, step.count);

    if let (Some(host), Some(id)) = (&host, step.dismiss) {
        host.update(cx, |host: &mut ToastHost, cx| host.dismiss(id, cx));
    }

    if step.show {
        let before = host
            .as_ref()
            .and_then(|host| host.read(cx).latest_toast_id());
        report_error(error, cx);
        let after = host
            .as_ref()
            .and_then(|host| host.read(cx).latest_toast_id());
        toasts.shown(machine, after.filter(|id| Some(*id) != before));
    } else {
        record_error(error, cx);
    }

    *cx.default_global::<GapToasts>() = toasts;
}

/// [`report_audit_gap`] from a background task.
pub fn report_audit_gap_async(machine: &str, detail: &str, cx: &AsyncApp) {
    let (machine, detail) = (machine.to_string(), detail.to_string());
    cx.clone()
        .update(move |cx| report_audit_gap(&machine, &detail, cx));
}

/// Starts telling the operator, as a warning toast, about each action that ran
/// on a machine without an audit row and whose answer holds no result to say it
/// on. It stops with `host`. Until it runs, such a notice is only logged.
pub fn show_unaudited_actions<T: 'static>(audit_notices: &AuditNotices, cx: &mut Context<T>) {
    let Some(mut notices) = audit_notices.take() else {
        return;
    };

    cx.spawn(async move |host, cx| {
        while let Some(notice) = notices.next().await {
            let told = host.update(cx, |_, cx| {
                report_audit_gap(&notice.machine, &notice.detail, cx);
            });
            if told.is_err() {
                return;
            }
        }
    })
    .detach();
}
