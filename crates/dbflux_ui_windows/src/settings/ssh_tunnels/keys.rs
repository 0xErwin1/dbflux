use super::*;

impl SshTunnelsSection {
    pub(in crate::settings) fn handle_key_event(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.pending_delete_tunnel_id.is_some() {
            return;
        }

        if !self.content_focused && !self.ssh_editing_field {
            return;
        }

        if self.handle_host_key_search_key(event, cx) {
            return;
        }

        if self.handle_editing_keys(event, window, cx) {
            return;
        }

        // The search field takes its own text; only the keys above are the
        // form's while it is focused.
        if self.ssh_editing_field && self.ssh_form_field == SshFormField::HostKeySearch {
            return;
        }

        let chord = key_chord_from_gpui(&event.keystroke);
        let was_in_host_keys = self.ring_in_host_keys();

        match self.ssh_focus {
            SshFocus::ProfileList => {
                self.handle_profile_list_key(chord.key.as_str(), chord.modifiers, window, cx)
            }
            SshFocus::Form => self.handle_form_key(chord.key.as_str(), chord.modifiers, window, cx),
        }

        // The cursor may have landed on (or left) a Remove row; keep the
        // removal target bound to the key under the cursor.
        self.sync_host_key_cursor_target();
        self.scroll_host_key_cursor_into_view();

        // The group is the last block of a long form: bring it into view
        // when the ring first reaches it.
        if !was_in_host_keys && self.ring_in_host_keys() {
            self.scroll_host_keys_header_to_top();
        }
    }

    pub(in crate::settings) fn sync_from_app_state(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let tunnels = self.app_state.read(cx).ssh_tunnels().to_vec();

        if tunnels.is_empty() {
            self.ssh_selected_idx = None;
            if self.editing_tunnel_id.is_some() && !self.has_unsaved_ssh_changes(cx) {
                self.clear_form(window, cx);
            }
            return;
        }

        if let Some(selected_idx) = self.ssh_selected_idx
            && selected_idx >= tunnels.len()
        {
            self.ssh_selected_idx = Some(tunnels.len() - 1);
        }

        if let Some(tunnel_id) = self.editing_tunnel_id
            && !tunnels.iter().any(|tunnel| tunnel.id == tunnel_id)
            && !self.has_unsaved_ssh_changes(cx)
        {
            self.clear_form(window, cx);
        }
    }

    pub(in crate::settings) fn edit_tunnel_at_selected_index(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let tunnels = self.app_state.read(cx).ssh_tunnels().to_vec();

        if let Some(idx) = self.ssh_selected_idx
            && let Some(tunnel) = tunnels.get(idx)
        {
            self.edit_tunnel(tunnel, window, cx);
        }
    }

    pub(super) fn ssh_move_next_profile(&mut self, cx: &App) {
        let count = self.ssh_tunnel_count(cx);
        if count == 0 {
            self.ssh_selected_idx = None;
            return;
        }

        match self.ssh_selected_idx {
            None => self.ssh_selected_idx = Some(0),
            Some(idx) if idx + 1 < count => self.ssh_selected_idx = Some(idx + 1),
            _ => {}
        }
    }

    pub(super) fn ssh_move_prev_profile(&mut self, cx: &App) {
        let count = self.ssh_tunnel_count(cx);
        if count == 0 {
            self.ssh_selected_idx = None;
            return;
        }

        match self.ssh_selected_idx {
            Some(idx) if idx > 0 => self.ssh_selected_idx = Some(idx - 1),
            Some(0) => self.ssh_selected_idx = None,
            _ => {}
        }
    }

    pub(super) fn ssh_load_selected_profile(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let tunnels = self.app_state.read(cx).ssh_tunnels().to_vec();

        if let Some(idx) = self.ssh_selected_idx
            && idx >= tunnels.len()
        {
            self.ssh_selected_idx = if tunnels.is_empty() {
                None
            } else {
                Some(tunnels.len() - 1)
            };
        }

        if let Some(idx) = self.ssh_selected_idx
            && let Some(tunnel) = tunnels.get(idx)
        {
            self.edit_tunnel(tunnel, window, cx);
            return;
        }

        self.clear_form(window, cx);
        self.ssh_focus = SshFocus::ProfileList;
    }

    pub(super) fn ssh_enter_form(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.ssh_focus = SshFocus::Form;
        self.ssh_form_field = SshFormField::Name;
        self.ssh_editing_field = false;

        if self.ssh_selected_idx.is_some() {
            self.ssh_load_selected_profile(window, cx);
        } else {
            self.clear_form(window, cx);
        }
    }

    pub(in crate::settings) fn validate_ssh_form_field(&mut self) {
        let mut nav = self.form_nav();
        nav.validate_field();
        self.ssh_form_field = nav.field();
    }

    pub(super) fn handle_profile_list_key(
        &mut self,
        key: &str,
        modifiers: Modifiers,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        match (key, modifiers) {
            ("j", modifiers) | ("down", modifiers) if modifiers == Modifiers::none() => {
                self.ssh_move_next_profile(cx);
                self.ssh_load_selected_profile(window, cx);
                cx.notify();
            }
            ("k", modifiers) | ("up", modifiers) if modifiers == Modifiers::none() => {
                self.ssh_move_prev_profile(cx);
                self.ssh_load_selected_profile(window, cx);
                cx.notify();
            }
            ("l", modifiers) | ("right", modifiers) | ("enter", modifiers)
                if modifiers == Modifiers::none() =>
            {
                self.ssh_enter_form(window, cx);
                cx.notify();
            }
            ("d", modifiers) if modifiers == Modifiers::none() => {
                if let Some(idx) = self.ssh_selected_idx {
                    let tunnels = self.app_state.read(cx).ssh_tunnels().to_vec();
                    if let Some(tunnel) = tunnels.get(idx) {
                        self.request_delete_tunnel(tunnel.id, cx);
                    }
                }
            }
            ("i", modifiers) if modifiers == Modifiers::none() => {
                self.request_import(cx);
            }
            ("n", modifiers) if modifiers == Modifiers::none() => {
                self.ssh_selected_idx = None;
                self.ssh_load_selected_profile(window, cx);
                self.ssh_enter_form(window, cx);
                cx.notify();
            }
            ("g", modifiers) if modifiers == Modifiers::none() => {
                self.ssh_selected_idx = None;
                self.ssh_load_selected_profile(window, cx);
                cx.notify();
            }
            ("G", modifiers) if modifiers == Modifiers::none() => {
                let count = self.ssh_tunnel_count(cx);
                if count > 0 {
                    self.ssh_selected_idx = Some(count - 1);
                    self.ssh_load_selected_profile(window, cx);
                }
                cx.notify();
            }
            _ => {}
        }
    }

    pub(super) fn handle_form_key(
        &mut self,
        key: &str,
        modifiers: Modifiers,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        match (key, modifiers) {
            // Escape empties a filter before it leaves the form.
            ("escape", modifiers)
                if modifiers == Modifiers::none()
                    && self.ring_in_host_keys()
                    && !self.host_key_query.is_empty() =>
            {
                self.clear_host_key_filter(cx);
            }
            ("escape", modifiers) if modifiers == Modifiers::none() => {
                self.exit_form(window, cx);
                cx.notify();
            }
            ("pageup", modifiers) | ("pagedown", modifiers) if modifiers == Modifiers::none() => {
                self.move_host_key_page(key == "pagedown");
                cx.notify();
            }
            ("j", modifiers) | ("down", modifiers) if modifiers == Modifiers::none() => {
                self.move_down();
                cx.notify();
            }
            ("k", modifiers) | ("up", modifiers) if modifiers == Modifiers::none() => {
                self.move_up();
                cx.notify();
            }
            ("h", modifiers) if modifiers == Modifiers::none() => {
                self.exit_form(window, cx);
                cx.notify();
            }
            ("left", modifiers) if modifiers == Modifiers::none() => {
                self.move_left();
                cx.notify();
            }
            ("l", modifiers) | ("right", modifiers) if modifiers == Modifiers::none() => {
                self.move_right();
                cx.notify();
            }
            ("enter", modifiers) if modifiers == Modifiers::none() => {
                self.activate_current_field(window, cx);
                cx.notify();
            }
            ("tab", modifiers) if modifiers == Modifiers::none() => {
                self.tab_next();
                cx.notify();
            }
            ("tab", modifiers) if modifiers == Modifiers::shift() => {
                self.tab_prev();
                cx.notify();
            }
            // D removes the recorded host key under the cursor, as the
            // Environments page's D removes a custom environment.
            ("d", modifiers) if modifiers == Modifiers::none() => {
                if matches!(self.ssh_form_field, SshFormField::HostKeyRemove(_)) {
                    self.remove_cursor_host_key(cx);
                }
            }
            ("g", modifiers) if modifiers == Modifiers::none() => {
                self.move_first();
                cx.notify();
            }
            ("G", modifiers) if modifiers == Modifiers::none() => {
                self.move_last();
                cx.notify();
            }
            _ => {}
        }
    }
}
