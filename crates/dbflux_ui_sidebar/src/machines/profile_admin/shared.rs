//! What both administration dialogs share: the connection they act on, what
//! they ask the workspace to open, how a request reaches the machine, and the
//! pieces of the layout the boards repeat.

use dbflux_app::machine_links::{MachinesHost, RemoteProfileEntry};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::BodySegment;
use dbflux_components::primitives::{BannerVariant, Icon, Text};
use dbflux_components::tokens::{Heights, ModalMetrics, ShellMetrics, Spacing};
use dbflux_driver_remote::sanitize_machine_text;
use dbflux_ipc::daemon_socket::{BoundAgent, OperatorOp, OperatorReply, PendingApprovalSummary};
use dbflux_machine_link::AdminRefusal;
use gpui::prelude::*;
use gpui::{AnyElement, App, FontWeight, div};
use gpui_component::ActiveTheme;
use uuid::Uuid;

use crate::machines::model::age_unit;

/// A connection of a linked machine, as the dialogs name it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminTarget {
    /// The id the desktop gave the connection, which names its tree row.
    pub local_id: Uuid,
    pub machine_id: String,
    pub machine_name: String,
    /// The connection's id on the machine, which the requests carry.
    pub remote_id: String,
    pub name: String,
}

impl AdminTarget {
    pub fn from_entry(entry: &RemoteProfileEntry) -> Self {
        Self {
            local_id: entry.local_id,
            machine_id: entry.machine_id.clone(),
            machine_name: entry.machine_name.clone(),
            remote_id: entry.summary.id.clone(),
            name: entry.summary.name.clone(),
        }
    }
}

/// What a dialog asks the workspace to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteAdminEvent {
    /// The unlock prompt of the machine's store.
    OpenUnlock {
        machine_id: String,
    },
    /// The queue of executions waiting for a person, showing the calls of
    /// this machine.
    OpenApprovals {
        machine_id: String,
    },
    Closed,
}

/// Sends one request on the machine's link and reads the answer as a reply
/// or as the refusal that nothing was answered.
pub(crate) fn request(
    host: &MachinesHost,
    target: &AdminTarget,
    operation: OperatorOp,
) -> impl std::future::Future<Output = Result<OperatorReply, AdminRefusal>> + Send + 'static {
    let handle = host.request(&target.machine_id, operation);
    async move {
        match handle.await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(error)) => Err(AdminRefusal::unreachable(sanitize_machine_text(
                &error.to_string(),
            ))),
            Err(error) => Err(AdminRefusal::unreachable(sanitize_machine_text(
                &error.to_string(),
            ))),
        }
    }
}

pub(super) fn section_label(key: &str) -> Text {
    section_text(dbflux_i18n::t!(key))
}

pub(super) fn section_text(text: String) -> Text {
    Text::label(text)
        .font_size(ShellMetrics::SECTION_LABEL_FONT)
        .muted_foreground()
}

/// An icon and one line, as the board's "Removed" and "Not touched" lists.
pub(super) fn list_line(text: String, icon: AppIcon, color: gpui::Hsla) -> AnyElement {
    div()
        .flex()
        .items_start()
        .gap(Spacing::SM)
        .child(Icon::new(icon).size(Heights::ICON_SM).color(color))
        .child(div().flex_1().min_w_0().child(Text::body(text)))
        .into_any_element()
}

/// An icon, a title and the sentence under it, as "What it affects" lists.
pub(super) fn effect_line(
    icon: AppIcon,
    color: gpui::Hsla,
    title: String,
    body: String,
    cx: &App,
) -> AnyElement {
    div()
        .flex()
        .items_start()
        .gap(Spacing::SM)
        .child(Icon::new(icon).size(Heights::ICON_SM).color(color))
        .child(
            div()
                .flex_1()
                .min_w_0()
                .flex()
                .flex_col()
                .child(Text::body(title).font_weight(FontWeight::SEMIBOLD))
                .child(
                    div()
                        .text_size(ModalMetrics::FIELD_LABEL_FONT)
                        .text_color(cx.theme().muted_foreground)
                        .child(body),
                ),
        )
        .into_any_element()
}

/// The title of the replacement dialog's pending-approvals row.
pub(super) fn replace_pending_title(count: usize) -> String {
    match count {
        1 => dbflux_i18n::t!("machines.admin.replace.pending_title_one"),
        count => dbflux_i18n::t!("machines.admin.replace.pending_title", count = count),
    }
}

/// A refusal banner whose body names the machine's error code in monospace,
/// as boards 11 and 12 draw it. The chrome is bolt's `BannerBlock`.
pub(super) fn code_banner(
    id: &'static str,
    variant: BannerVariant,
    title: String,
    body: &str,
    code: &str,
    detail: Option<String>,
) -> AnyElement {
    let icon = match variant {
        BannerVariant::Warning => AppIcon::Lock,
        _ => AppIcon::TriangleAlert,
    };
    dbflux_components::primitives::BannerBlock::new(variant, title)
        .id(id)
        .default_icon(icon)
        .with_body_segments(BodySegment::split_code(body, code))
        .when_some(detail, |banner, detail| banner.with_pre(detail))
        .into_any_element()
}

/// Names as a sentence reads them: "a", "a and b", "a, b and c".
pub(super) fn names_sentence(names: &[String]) -> String {
    crate::machines::unlock_dialog::join_names(names)
}

/// The agents bound by policy, as a sentence: "claude and cursor (analyst →
/// approval)" for each distinct grant.
pub(super) fn bound_agents_text(agents: &[BoundAgent]) -> String {
    let names: Vec<String> = agents
        .iter()
        .map(|agent| {
            agent
                .label
                .clone()
                .unwrap_or_else(|| agent.actor_id.clone())
        })
        .collect();
    names_sentence(&names)
}

/// How long ago a pending execution was queued, as "4 min".
pub(super) fn waiting_text(pending: &PendingApprovalSummary, now_epoch_ms: i64) -> String {
    let elapsed = now_epoch_ms
        .saturating_sub(pending.created_at_epoch_ms)
        .max(0) as u64;
    let (unit, count) = age_unit(elapsed);
    dbflux_i18n::t!(unit, count = count)
}

pub(super) fn now_epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}
