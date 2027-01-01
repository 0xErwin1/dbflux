use super::*;

impl SshTunnelsSection {
    /// The tunnel config and secret the form currently describes, shared by
    /// the test and trust actions so both dial what the form shows.
    pub(super) fn form_ssh_config(
        &self,
        cx: &App,
    ) -> (dbflux_core::SshTunnelConfig, Option<String>) {
        let host = self.input_ssh_host.read(cx).value().trim().to_string();
        let port_str = self.input_ssh_port.read(cx).value().trim().to_string();
        let user = self.input_ssh_user.read(cx).value().trim().to_string();
        let key_path_str = self.input_ssh_key_path.read(cx).value().trim().to_string();
        let passphrase = self.input_ssh_key_passphrase.read(cx).value().to_string();
        let password = self.input_ssh_password.read(cx).value().to_string();
        let ssh_config_host = self
            .ssh_host_picker
            .read(cx)
            .selected_alias()
            .map(str::to_string);

        let config = ssh_shared::build_ssh_config_with_alias(
            &host,
            &port_str,
            &user,
            self.ssh_auth_method,
            &key_path_str,
            ssh_config_host.as_deref(),
        );
        let secret = ssh_shared::get_ssh_secret(self.ssh_auth_method, &passphrase, &password);
        (config, secret)
    }

    pub(in crate::settings) fn test_ssh_tunnel(&mut self, cx: &mut Context<Self>) {
        // With an alias the alias is the only source of the target (A7);
        // the manual host and user stay empty and are not required.
        if self.ssh_host_picker.read(cx).selected_alias().is_none()
            && (self.input_ssh_host.read(cx).value().trim().is_empty()
                || self.input_ssh_user.read(cx).value().trim().is_empty())
        {
            self.ssh_test_status = SshTestStatus::Failed;
            self.ssh_test_error = Some(dbflux_i18n::t!(
                "settings.ssh_tunnels.error.host_and_user_required"
            ));
            cx.notify();
            return;
        }

        let (config, secret) = self.form_ssh_config(cx);

        self.leave_trust_row();
        self.ssh_test_status = SshTestStatus::Testing;
        self.ssh_test_error = None;
        self.ssh_host_key_refusal = None;
        cx.notify();

        let this = cx.entity().clone();
        let revision = self.ssh_form_revision;

        let task = cx
            .background_executor()
            .spawn(async move { dbflux_ssh::test_tunnel_connection(&config, secret.as_deref()) });

        cx.spawn(async move |_this, cx| {
            let outcome = task.await;

            cx.update(|cx| {
                this.update(cx, |this, cx| {
                    // A profile opened or an edit made while the dial ran
                    // invalidates the result: it belongs to a form the user
                    // is no longer looking at.
                    if revision == this.ssh_form_revision {
                        this.apply_test_outcome(outcome, cx);
                    }
                    cx.notify();
                });
            });
        })
        .detach();
    }

    /// The Trust row only exists while the unknown-host banner shows. Every
    /// state that hides it must also move a cursor resting on it — arrows
    /// cannot navigate from a row that no longer renders. Test is the
    /// natural landing: the action that produces a fresh fingerprint.
    pub(super) fn leave_trust_row(&mut self) {
        if self.ssh_form_field == SshFormField::TrustButton {
            self.ssh_form_field = SshFormField::TestButton;
        }
    }

    /// Applies a test outcome to the banner state, carrying the fingerprints
    /// the host-key refusals show.
    pub(super) fn apply_test_outcome(
        &mut self,
        outcome: dbflux_ssh::SshTestOutcome,
        cx: &mut Context<Self>,
    ) {
        use dbflux_ssh::SshTestOutcome;

        match outcome {
            SshTestOutcome::Connected => {
                self.leave_trust_row();
                self.ssh_test_status = SshTestStatus::Success;
                self.ssh_test_error = None;
                self.ssh_host_key_refusal = None;
            }
            SshTestOutcome::UnknownHostKey {
                host,
                port,
                presented,
            } => {
                self.ssh_test_status = SshTestStatus::UnknownHostKey;
                self.ssh_test_error = None;
                self.ssh_tested_target = Some(self.form_ssh_config(cx).0);
                self.ssh_host_key_refusal = Some(HostKeyRefusal {
                    host,
                    port,
                    recorded: None,
                    presented,
                });
            }
            SshTestOutcome::ChangedHostKey {
                host,
                port,
                recorded,
                presented,
            } => {
                self.leave_trust_row();
                self.ssh_test_status = SshTestStatus::ChangedHostKey;
                self.ssh_test_error = None;
                self.ssh_tested_target = Some(self.form_ssh_config(cx).0);
                self.ssh_host_key_refusal = Some(HostKeyRefusal {
                    host,
                    port,
                    recorded: Some(recorded),
                    presented,
                });
            }
            SshTestOutcome::Failed(message) => {
                self.leave_trust_row();
                self.ssh_test_status = SshTestStatus::Failed;
                self.ssh_test_error = Some(message.clone());
                self.ssh_host_key_refusal = None;

                // The banner keeps the detail; the shared error record and
                // status-bar badge come from the centralized seam.
                report_error(
                    UserFacingError::new(
                        ErrorKind::Network,
                        dbflux_i18n::t!("settings.ssh_tunnels.error.test_failed", error = message),
                    ),
                    cx,
                );
            }
        }
    }

    /// Drops a host-key refusal whose target the form no longer names: the
    /// banner, its Trust action and the ring stop all go with it.
    pub(in crate::settings) fn drop_stale_host_key_refusal(&mut self, cx: &App) {
        let Some(tested) = self.ssh_tested_target.as_ref() else {
            return;
        };
        let (current, _secret) = self.form_ssh_config(cx);
        if *tested == current {
            return;
        }

        self.leave_trust_row();
        self.ssh_host_key_refusal = None;
        self.ssh_tested_target = None;
        if matches!(
            self.ssh_test_status,
            SshTestStatus::UnknownHostKey | SshTestStatus::ChangedHostKey
        ) {
            self.ssh_test_status = SshTestStatus::None;
            self.ssh_test_error = None;
        }
    }

    /// Scrolls the detail pane so the recorded-host-keys group header is at
    /// the top of the view.
    pub(in crate::settings) fn scroll_host_keys_header_to_top(&self) {
        let group = self.ssh_host_keys_group_bounds.get();
        let viewport = self.ssh_form_scroll.bounds();
        if group.size.height <= px(0.) || viewport.size.height <= px(0.) {
            return;
        }

        let offset = self.ssh_form_scroll.offset();
        let lowest = -self.ssh_form_scroll.max_offset().y.abs();
        let target = (offset.y - (group.top() - viewport.top())).clamp(lowest, px(0.));
        self.ssh_form_scroll.set_offset(point(offset.x, target));
    }

    /// The Trust this host action of the unknown-host banner: pins the host
    /// key, accepting only the fingerprint the banner showed (C1's
    /// show-then-pin flow). On success the recorded-keys group refreshes and
    /// the test runs again to prove the tunnel now connects; on failure the
    /// banner says why and the host stays untrusted.
    pub(in crate::settings) fn trust_ssh_host_key(&mut self, cx: &mut Context<Self>) {
        self.drop_stale_host_key_refusal(cx);
        let Some(refusal) = self.ssh_host_key_refusal.clone() else {
            return;
        };
        if self.ssh_test_status != SshTestStatus::UnknownHostKey {
            return;
        }
        // The tested target, never the form's current values: the banner
        // showed this host:port and fingerprint, so only they are enrolled.
        let Some(config) = self.ssh_tested_target.clone() else {
            return;
        };
        let (_, secret) = self.form_ssh_config(cx);
        let shown = refusal.presented.clone();
        self.leave_trust_row();
        self.ssh_test_status = SshTestStatus::Testing;
        self.ssh_test_error = None;
        cx.notify();
        let this = cx.entity().clone();
        let revision = self.ssh_form_revision;
        let task = cx.background_executor().spawn(async move {
            dbflux_ssh::trust_presented_host_key_with_secret(&config, &shown, secret.as_deref())
        });

        cx.spawn(async move |_this, cx| {
            let result = task.await;

            cx.update(|cx| {
                this.update(cx, |this, cx| {
                    let form_is_current = revision == this.ssh_form_revision;
                    match result {
                        Ok(_enrolled) => {
                            // The enrollment committed to the shared store,
                            // so the group refreshes whatever form shows; the
                            // banner and retest belong to the form that
                            // started the trust.
                            this.refresh_host_keys(cx);
                            if form_is_current {
                                this.test_ssh_tunnel(cx);
                            }
                        }
                        Err(error) => {
                            if form_is_current {
                                this.leave_trust_row();
                                this.ssh_test_status = SshTestStatus::TrustFailed;
                                this.ssh_test_error = Some(error.to_string());

                                report_error(
                                    UserFacingError::new(
                                        ErrorKind::Network,
                                        dbflux_i18n::t!(
                                            "settings.ssh_tunnels.host_key.trust_failed",
                                            error = error.to_string()
                                        ),
                                    ),
                                    cx,
                                );
                            }
                        }
                    }
                    cx.notify();
                });
            });
        })
        .detach();
    }

    /// Clears the changed-key banner when it names `host:port`: the recorded
    /// key it compares against is gone, so the user tests again.
    fn clear_changed_banner_naming(&mut self, host: &str, port: u16) {
        let names_removed_key = self
            .ssh_host_key_refusal
            .as_ref()
            .is_some_and(|refusal| refusal.host == host && refusal.port == port);
        if !names_removed_key || self.ssh_test_status != SshTestStatus::ChangedHostKey {
            return;
        }

        self.leave_trust_row();
        self.ssh_host_key_refusal = None;
        self.ssh_tested_target = None;
        self.ssh_test_status = SshTestStatus::None;
        self.ssh_test_error = None;
    }

    /// Removes the recorded host key of `host:port`, through the store the
    /// group reads; the group refreshes from the store afterwards.
    pub(in crate::settings) fn remove_ssh_host_key(
        &mut self,
        host: &str,
        port: u16,
        cx: &mut Context<Self>,
    ) {
        // No test may write the user's known-hosts store (S7): removal only
        // runs against an injected fixture path under cfg(test).
        #[cfg(test)]
        if self.ssh_known_hosts_path.is_none() {
            return;
        }

        let store_path = self.ssh_known_hosts_path.clone();
        let host = host.to_string();
        let filter_revision = self.host_key_filter_revision;
        let arrival_target = format!("{host}:{port}");

        let this = cx.entity().clone();
        let task = cx.background_executor().spawn({
            let host = host.clone();
            async move {
                match &store_path {
                    Some(path) => dbflux_ssh::remove_recorded_host_key_in(path, &host, port),
                    None => dbflux_ssh::remove_recorded_host_key(&host, port),
                }
            }
        });

        cx.spawn(async move |_this, cx| {
            let result = task.await;

            cx.update(|cx| {
                this.update(cx, |this, cx| {
                    match result {
                        Ok(_removed) => {
                            this.clear_changed_banner_naming(&host, port);
                            // The arrival's filter was for exactly this key: with
                            // it gone, the full list returns.
                            if this.host_key_filter_revision == filter_revision
                                && this.host_key_arrival_visible()
                                && this.host_key_query == arrival_target
                            {
                                this.set_host_key_query(String::new(), false);
                            }
                            this.refresh_host_keys(cx);
                        }
                        Err(error) => {
                            report_error(
                                UserFacingError::new(
                                    ErrorKind::Storage,
                                    dbflux_i18n::t!(
                                        "settings.ssh_tunnels.host_keys.remove_failed",
                                        error = error.to_string()
                                    ),
                                ),
                                cx,
                            );
                            this.ssh_host_keys_error = Some(dbflux_i18n::t!(
                                "settings.ssh_tunnels.host_keys.remove_failed",
                                error = error.to_string()
                            ));
                        }
                    }
                    cx.notify();
                });
            });
        })
        .detach();
    }

    /// Removes the recorded host key the removal cursor points at. The
    /// cursor's target is bound to the key's `(host, port)` identity, so a
    /// list refresh between two presses cannot redirect the second removal
    /// to the key that shifted into the row.
    pub(in crate::settings) fn remove_cursor_host_key(&mut self, cx: &mut Context<Self>) {
        if self.ssh_host_key_target.is_none() {
            self.sync_host_key_cursor_target();
        }
        if let Some((host, port)) = self.ssh_host_key_target.clone() {
            self.remove_ssh_host_key(&host, port, cx);
        }
    }

    /// Re-resolves the removal cursor's target from the current list, after
    /// the cursor lands on (or leaves) a Remove row.
    pub(in crate::settings) fn sync_host_key_cursor_target(&mut self) {
        self.ssh_host_key_target = match self.ssh_form_field {
            SshFormField::HostKeyRemove(index) => self
                .visible_host_key(index)
                .map(|key| (key.host.clone(), key.port)),
            _ => None,
        };
    }

    /// After a refresh re-orders the recorded keys: keeps the removal cursor
    /// on the key it pointed at, and moves it to Test — a control that
    /// deletes nothing — when that key is gone.
    pub(super) fn reconcile_host_key_cursor(&mut self) {
        if !matches!(self.ssh_form_field, SshFormField::HostKeyRemove(_)) {
            return;
        }

        let Some((host, port)) = self.ssh_host_key_target.clone() else {
            self.ssh_form_field = SshFormField::TestButton;
            return;
        };

        match (0..self.visible_host_key_count()).find(|index| {
            self.visible_host_key(*index)
                .is_some_and(|key| key.host == host && key.port == port)
        }) {
            Some(index) => self.ssh_form_field = SshFormField::HostKeyRemove(index),
            None => {
                self.ssh_form_field = SshFormField::TestButton;
                self.ssh_host_key_target = None;
            }
        }
    }

    /// Reloads the recorded host keys off the foreground thread. Production
    /// reads the user's known-hosts store; under cfg(test) only an injected
    /// fixture path loads, so no test reads the user's data directory (S7,
    /// like `SshHostPicker::load_default`).
    ///
    /// Each refresh carries an increasing request number, and a completion
    /// applies only when it is still the newest request: a refresh that
    /// started before a removal must not overwrite the list a later refresh
    /// already updated.
    pub(in crate::settings) fn refresh_host_keys(&mut self, cx: &mut Context<Self>) {
        let store_path = self.ssh_known_hosts_path.clone();
        #[cfg(test)]
        let store_path = match store_path {
            Some(path) => Some(path),
            None => return,
        };

        self.ssh_host_keys_request += 1;
        let request = self.ssh_host_keys_request;

        let task = cx.background_executor().spawn(async move {
            match &store_path {
                Some(path) => dbflux_ssh::list_recorded_host_keys_in(path),
                None => dbflux_ssh::list_recorded_host_keys(),
            }
        });

        cx.spawn(async move |this, cx| {
            let result = task.await;

            this.update(cx, |section, cx| {
                section.apply_host_keys_result(request, result);
                cx.notify();
            })
            .log_err();
        })
        .detach();
    }

    /// Applies a recorded-host-keys refresh result — unless a newer refresh
    /// has already been requested, in which case this completion is stale.
    pub(super) fn apply_host_keys_result(
        &mut self,
        request: u64,
        result: Result<Vec<RecordedHostKey>, dbflux_core::DbError>,
    ) {
        if request != self.ssh_host_keys_request {
            return;
        }

        match result {
            Ok(keys) => {
                self.ssh_host_keys = keys;
                self.refilter_host_keys();
                self.ssh_host_keys_error = None;
            }
            Err(error) => {
                self.ssh_host_keys_error = Some(dbflux_i18n::t!(
                    "settings.ssh_tunnels.host_keys.load_failed",
                    error = error.to_string()
                ));
            }
        }
        self.ssh_host_keys_loaded = true;
        self.reconcile_host_key_cursor();
        if self.reveal_host_keys_after_load {
            self.reveal_host_keys_after_load = false;
            self.pending_reveal_host_keys = crate::settings::ssh_tunnels_section::REVEAL_FRAMES;
        }
    }

    /// Points the recorded-host-keys group at `known_hosts` instead of the
    /// user's data directory, and loads it. Test seam for fixtures (S7);
    /// production always reads the real store.
    #[cfg(test)]
    pub(in crate::settings) fn use_host_key_store(
        &mut self,
        known_hosts: PathBuf,
        cx: &mut Context<Self>,
    ) {
        self.ssh_known_hosts_path = Some(known_hosts);
        self.refresh_host_keys(cx);
    }
}
