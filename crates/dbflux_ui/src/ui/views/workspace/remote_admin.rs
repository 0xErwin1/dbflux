//! The workspace's half of administering a connection on a linked machine
//! (11, 12): resolving the connection a row menu named, and following what
//! the dialogs ask to open next.

use dbflux_ui_sidebar::{AdminTarget, RemoteAdminEvent};
use gpui::{Context, Window};
use uuid::Uuid;

use super::Workspace;

impl Workspace {
    /// The connection of a linked machine that tree row `profile_id` stands
    /// for, or `None` when the machine's listing no longer has it.
    pub(super) fn remote_admin_target(
        &self,
        profile_id: Uuid,
        cx: &Context<Self>,
    ) -> Option<AdminTarget> {
        self.app_state
            .read(cx)
            .remote_profile(profile_id)
            .map(AdminTarget::from_entry)
    }

    pub(super) fn follow_remote_admin(
        &mut self,
        event: &RemoteAdminEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        match event {
            RemoteAdminEvent::OpenUnlock { machine_id } => {
                self.unlock_machine_dialog
                    .update(cx, |dialog, cx| dialog.open(machine_id, window, cx));
            }
            #[cfg(feature = "mcp")]
            RemoteAdminEvent::OpenApprovals { machine_id } => {
                crate::ui::document::McpApprovalsView::request_machine_source(
                    machine_id.clone(),
                    cx,
                );
                self.open_mcp_approvals(window, cx);
            }
            #[cfg(not(feature = "mcp"))]
            RemoteAdminEvent::OpenApprovals { .. } => {}
            RemoteAdminEvent::Closed => {}
        }
    }
}
