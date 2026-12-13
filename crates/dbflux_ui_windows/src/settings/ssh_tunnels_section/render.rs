use super::*;
use crate::ssh_host_key_banner::{changed_host_key_banner, unknown_host_key_banner};

impl SshTunnelsSection {
    /// Eye button inside a secret field that shows or hides its value.
    pub(super) fn render_password_toggle(
        show: bool,
        toggle_id: &'static str,
        on_toggle: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> impl IntoElement {
        let (icon, label) = if show {
            (
                AppIcon::EyeOff,
                dbflux_i18n::t!("settings.field.hide_secret"),
            )
        } else {
            (AppIcon::Eye, dbflux_i18n::t!("settings.field.show_secret"))
        };

        Button::new(toggle_id, label)
            .ghost()
            .inline()
            .icon(icon)
            .icon_only()
            .tab_stop(false)
            .on_click(on_toggle)
    }

    pub(super) fn is_cursor_on(&self, field: SshFormField) -> bool {
        self.content_focused
            && self.ssh_focus == SshFocus::Form
            && self.ssh_form_field == field
            && !self.ssh_editing_field
    }

    /// Whether the form currently references an SSH config host: the manual
    /// host/port/user inputs are then cleared and disabled (A7).
    pub(super) fn ssh_alias_active(&self, cx: &App) -> bool {
        self.ssh_host_picker.read(cx).selected_alias().is_some()
    }

    /// The shared SSH config host dropdown with its status lines (resolved
    /// target, load error, resolver diagnostics).
    pub(super) fn render_ssh_config_host_picker(&self, cx: &Context<Self>) -> Div {
        let (dropdown, statuses) = {
            let picker = self.ssh_host_picker.read(cx);
            (picker.dropdown().clone(), picker.statuses())
        };

        let mut column =
            div()
                .flex()
                .flex_col()
                .gap(FormMetrics::HELP_GAP)
                .child(layout::cursor_ring(
                    self.is_cursor_on(SshFormField::SshConfigHost),
                    dropdown,
                    cx,
                ));

        for status in statuses {
            let text = match &status {
                SshPickerStatus::Resolved(text) => Text::caption(text.clone()),
                SshPickerStatus::Warning(text) => Text::caption(text.clone()).warning(),
                SshPickerStatus::Error(text) => Text::caption(text.clone()).danger(),
            };
            column = column.child(text);
        }

        column
    }

    pub(super) fn select_field(
        &mut self,
        field: SshFormField,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.switching_input = true;
        self.ssh_focus = SshFocus::Form;
        self.ssh_form_field = field;
        self.focus_current_field(window, cx);
        cx.notify();
    }

    /// Text field of the detail form, framed for the keyboard cursor.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn render_ssh_input(
        &self,
        input: &Entity<InputState>,
        field: SshFormField,
        label: String,
        width: Option<Rems>,
        mono: bool,
        suffix: Option<AnyElement>,
        disabled: bool,
        cx: &mut Context<Self>,
    ) -> Div {
        let is_secret = matches!(field, SshFormField::Passphrase | SshFormField::Password);
        let element_id = format!("ssh-tunnel-{}", ssh_field_id(field));

        let mut control = Input::new(input)
            .id(SharedString::from(element_id))
            .aria_label(label)
            .secret(is_secret)
            .disabled(disabled);

        if let Some(suffix) = suffix {
            control = control.suffix(suffix);
        }

        layout::field_frame(self.is_cursor_on(field), width, mono, control, cx).on_mouse_down(
            MouseButton::Left,
            cx.listener(move |this, _, window, cx| {
                this.select_field(field, window, cx);
            }),
        )
    }

    pub(super) fn render_ssh_auth_selector(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let entity = cx.entity();
        let active = match self.ssh_auth_method {
            SshAuthSelection::PrivateKey => "private-key",
            SshAuthSelection::Password => "password",
        };

        let control = SegmentedControl::new(
            vec![
                SegmentedItem::new("private-key", dbflux_i18n::t!("ssh.private_key_short"))
                    .icon(AppIcon::KeyRound),
                SegmentedItem::new(
                    "password",
                    dbflux_i18n::t!("settings.ssh_tunnels.field.password"),
                )
                .icon(AppIcon::Lock),
            ],
            active,
            move |selected: &SharedString, _window, cx| {
                let (method, field) = if selected.as_ref() == "password" {
                    (SshAuthSelection::Password, SshFormField::AuthPassword)
                } else {
                    (SshAuthSelection::PrivateKey, SshFormField::AuthPrivateKey)
                };

                entity.update(cx, |this, cx| {
                    this.ssh_focus = SshFocus::Form;
                    this.ssh_form_field = field;
                    this.set_ssh_auth_method(method);
                    this.validate_ssh_form_field();
                    cx.notify();
                });
            },
        );

        let cursor_item = if self.is_cursor_on(SshFormField::AuthPrivateKey) {
            Some("private-key")
        } else if self.is_cursor_on(SshFormField::AuthPassword) {
            Some("password")
        } else {
            None
        };

        let control = control
            .focused(cursor_item.is_some())
            .when_some(cursor_item, |control, id| control.focused_item(id));

        layout::form_row(
            dbflux_i18n::t!("settings.ssh_tunnels.field.method"),
            div().flex().child(control),
            None,
        )
    }

    pub(super) fn render_save_secret_checkbox(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let checkbox = Checkbox::new("ssh-save-secret")
            .checked(self.form_save_secret)
            .label(dbflux_i18n::t!(
                "settings.ssh_tunnels.field.keep_in_keyring"
            ))
            .on_click(cx.listener(|this, checked: &bool, _, cx| {
                this.ssh_focus = SshFocus::Form;
                this.ssh_form_field = SshFormField::SaveSecret;
                this.form_save_secret = *checked;
                cx.notify();
            }));

        layout::cursor_ring(self.is_cursor_on(SshFormField::SaveSecret), checkbox, cx)
    }

    pub(super) fn render_private_key_fields(
        &self,
        keyring_available: bool,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let passphrase_toggle = Self::render_password_toggle(
            self.show_ssh_passphrase,
            "toggle-ssh-passphrase",
            cx.listener(|this, _, _, cx| {
                this.show_ssh_passphrase = !this.show_ssh_passphrase;
                cx.notify();
            }),
        )
        .into_any_element();

        let key_file = layout::inline_controls()
            .child(self.render_ssh_input(
                &self.input_ssh_key_path,
                SshFormField::KeyPath,
                dbflux_i18n::t!("settings.ssh_tunnels.field.key_file"),
                None,
                true,
                None,
                false,
                cx,
            ))
            .child(
                Button::new("browse-ssh-key", dbflux_i18n::t!("ssh.browse"))
                    .secondary()
                    .icon(AppIcon::Folder)
                    .focused(self.is_cursor_on(SshFormField::KeyBrowse))
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.ssh_focus = SshFocus::Form;
                        this.ssh_form_field = SshFormField::KeyBrowse;
                        this.browse_ssh_key(window, cx);
                    })),
            );

        let passphrase = layout::inline_controls()
            .gap(FormMetrics::ROW_GAP)
            .child(self.render_ssh_input(
                &self.input_ssh_key_passphrase,
                SshFormField::Passphrase,
                dbflux_i18n::t!("settings.ssh_tunnels.field.passphrase"),
                Some(SettingsMetrics::SELECT_WIDTH),
                false,
                Some(passphrase_toggle),
                false,
                cx,
            ))
            .when(keyring_available, |row| {
                row.child(self.render_save_secret_checkbox(cx))
            });

        div()
            .flex()
            .flex_col()
            .child(layout::form_row(
                dbflux_i18n::t!("settings.ssh_tunnels.field.key_file"),
                key_file,
                Some(dbflux_i18n::t!("ssh.private_key_hint").into()),
            ))
            .child(layout::form_row(
                dbflux_i18n::t!("settings.ssh_tunnels.field.passphrase"),
                passphrase,
                Some(dbflux_i18n::t!("ssh.passphrase_hint").into()),
            ))
    }

    pub(super) fn render_password_fields(
        &self,
        keyring_available: bool,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let password_toggle = Self::render_password_toggle(
            self.show_ssh_password,
            "toggle-ssh-password",
            cx.listener(|this, _, _, cx| {
                this.show_ssh_password = !this.show_ssh_password;
                cx.notify();
            }),
        )
        .into_any_element();

        let password = layout::inline_controls()
            .gap(FormMetrics::ROW_GAP)
            .child(self.render_ssh_input(
                &self.input_ssh_password,
                SshFormField::Password,
                dbflux_i18n::t!("settings.ssh_tunnels.field.password"),
                Some(SettingsMetrics::SELECT_WIDTH),
                false,
                Some(password_toggle),
                false,
                cx,
            ))
            .when(keyring_available, |row| {
                row.child(self.render_save_secret_checkbox(cx))
            });

        layout::form_row(
            dbflux_i18n::t!("settings.ssh_tunnels.field.password"),
            password,
            None,
        )
    }

    pub(super) fn render_ssh_list(
        &self,
        tunnels: &[SshTunnelProfile],
        editing_id: Option<Uuid>,
        cx: &mut Context<Self>,
    ) -> impl IntoElement + use<> {
        let is_list_focused = self.content_focused && self.ssh_focus == SshFocus::ProfileList;
        let is_new_button_focused = is_list_focused && self.ssh_selected_idx.is_none();

        let toolbar = layout::master_list_toolbar(vec![
            Button::new(
                "new-ssh-tunnel",
                dbflux_i18n::t!("settings.ssh_tunnels.new"),
            )
            .primary()
            .icon(AppIcon::Plus)
            .focused(is_new_button_focused)
            .on_click(cx.listener(|this, _, window, cx| {
                this.clear_form(window, cx);
            }))
            .into_any_element(),
            Button::new(
                "import-ssh-tunnel",
                dbflux_i18n::t!("settings.ssh_tunnels.action.import"),
            )
            .secondary()
            .icon(AppIcon::Download)
            .on_click(cx.listener(|this, _, _, cx| {
                this.request_import(cx);
            }))
            .into_any_element(),
        ]);

        let rows: Vec<AnyElement> = tunnels
            .iter()
            .enumerate()
            .map(|(idx, tunnel)| {
                let tunnel_id = tunnel.id;
                let is_selected = editing_id == Some(tunnel_id);
                let is_focused = is_list_focused && self.ssh_selected_idx == Some(idx);
                let auth_label = match tunnel.config.auth_method {
                    dbflux_core::SshAuthMethod::PrivateKey { .. } => {
                        dbflux_i18n::t!("settings.ssh_tunnels.list.key")
                    }
                    dbflux_core::SshAuthMethod::Password => {
                        dbflux_i18n::t!("settings.ssh_tunnels.list.password")
                    }
                };
                let detail = format!(
                    "{}@{}:{} · {}",
                    tunnel.config.user, tunnel.config.host, tunnel.config.port, auth_label
                );

                layout::master_list_row(
                    SharedString::from(format!("ssh-tunnel-item-{}", tunnel_id)),
                    layout::MasterRow {
                        icon: Some(AppIcon::Lock),
                        title: tunnel.name.clone().into(),
                        detail: Some(detail.into()),
                        trailing: None,
                    },
                    is_selected,
                    is_focused,
                    cx,
                )
                .on_click(cx.listener(move |this, _, window, cx| {
                    this.ssh_selected_idx = Some(idx);
                    this.edit_tunnel_at_selected_index(window, cx);
                    this.ssh_focus = SshFocus::Form;
                    this.ssh_form_field = SshFormField::Name;
                }))
                .into_any_element()
            })
            .collect();

        let body = if rows.is_empty() {
            layout::master_list_empty(dbflux_i18n::t!("settings.ssh_tunnels.empty"))
                .into_any_element()
        } else {
            div().flex().flex_col().children(rows).into_any_element()
        };

        layout::master_list_panel("ssh-tunnel-list", toolbar, body, cx)
    }

    pub(super) fn render_test_status(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let banner = match self.ssh_test_status {
            SshTestStatus::None => return None,
            SshTestStatus::Testing => {
                BannerBlock::new(BannerVariant::Info, dbflux_i18n::t!("access.testing_ssh"))
            }
            SshTestStatus::Success => BannerBlock::new(
                BannerVariant::Success,
                dbflux_i18n::t!("access.ssh_success"),
            ),
            SshTestStatus::Failed => {
                BannerBlock::new(BannerVariant::Danger, dbflux_i18n::t!("access.ssh_failed"))
                    .with_body(self.ssh_test_error.clone().unwrap_or_default())
            }
            SshTestStatus::TrustFailed => BannerBlock::new(
                BannerVariant::Danger,
                dbflux_i18n::t!("settings.ssh_tunnels.host_key.trust_failed_title"),
            )
            .with_body(self.ssh_test_error.clone().unwrap_or_default()),
            SshTestStatus::UnknownHostKey => {
                let refusal = self.ssh_host_key_refusal.as_ref()?;
                let trust = self.render_trust_host_button(cx);
                return Some(unknown_host_key_banner(refusal, trust, cx).into_any_element());
            }
            SshTestStatus::ChangedHostKey => {
                let refusal = self.ssh_host_key_refusal.as_ref()?;
                return Some(changed_host_key_banner(refusal, None, cx).into_any_element());
            }
        };

        Some(
            div()
                .mt(FormMetrics::ROW_GAP)
                .child(banner)
                .into_any_element(),
        )
    }

    /// The Trust this host action of the unknown-host banner.
    pub(super) fn render_trust_host_button(&self, cx: &mut Context<Self>) -> Button {
        Button::new(
            "trust-ssh-host-key",
            dbflux_i18n::t!("settings.ssh_tunnels.host_key.trust"),
        )
        .primary()
        .icon(AppIcon::Check)
        .focused(self.is_cursor_on(SshFormField::TrustButton))
        .disabled(self.ssh_test_status == SshTestStatus::Testing)
        .on_click(cx.listener(|this, _, _, cx| {
            this.trust_ssh_host_key(cx);
        }))
    }

    /// The recorded-host-keys group. Removing a key is the recovery path
    /// after a rebuilt host: the next connection refuses the host until a
    /// new key is trusted again.
    pub(super) fn render_host_keys_group(&self, cx: &mut Context<Self>) -> Stateful<Div> {
        let bounds = self.ssh_host_keys_group_bounds.clone();
        let mut group = div()
            .id("ssh-host-keys-group")
            .relative()
            .flex()
            .flex_col()
            .mt(FormMetrics::ROW_GAP)
            .child(
                canvas(move |measured, _, _| bounds.set(measured), |_, _, _, _| {})
                    .absolute()
                    .top_0()
                    .left_0()
                    .size_full(),
            )
            .child(div().id("ssh-host-keys-header").child(
                dbflux_components::composites::section_header(
                    dbflux_i18n::t!("settings.ssh_tunnels.host_keys.title"),
                    Some(AppIcon::FingerprintPattern.into()),
                    cx,
                ),
            ))
            .child(
                div().pt(Spacing::XS).pb(Spacing::XS).child(
                    Text::caption(dbflux_i18n::t!("settings.ssh_tunnels.host_keys.hint"))
                        .muted_foreground(),
                ),
            );

        if let Some(error) = self.ssh_host_keys_error.clone() {
            group = group.child(
                Text::caption(dbflux_i18n::t!(
                    "settings.ssh_tunnels.host_keys.load_failed",
                    error = error
                ))
                .danger(),
            );
        }

        if self.ssh_host_keys.is_empty() {
            group.child(layout::master_list_empty(dbflux_i18n::t!(
                "settings.ssh_tunnels.host_keys.empty"
            )))
        } else {
            let rows = self
                .ssh_host_keys
                .iter()
                .enumerate()
                .map(|(index, key)| self.render_host_key_row(index, key, cx))
                .collect::<Vec<_>>();
            group.child(div().flex().flex_col().children(rows))
        }
    }

    /// One recorded host key: the host:port, its fingerprint, and Remove.
    pub(super) fn render_host_key_row(
        &self,
        index: usize,
        key: &RecordedHostKey,
        cx: &mut Context<Self>,
    ) -> Div {
        let host_port = format!("{}:{}", key.host, key.port);
        let row_id = host_key_remove_id(&key.host, key.port);
        let host = key.host.clone();
        let port = key.port;

        layout::cursor_ring(
            self.is_cursor_on(SshFormField::HostKeyRemove(index)),
            div()
                .flex()
                .items_center()
                .gap(Spacing::SM)
                .min_w_0()
                .py(Spacing::SM)
                .border_b_1()
                .border_color(cx.theme().border)
                .child(
                    Icon::new(AppIcon::Lock)
                        .size(ui(14.0))
                        .color(cx.theme().muted_foreground),
                )
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap(Spacing::XXS)
                        .min_w_0()
                        .flex_1()
                        .child(Text::code(host_port.clone()))
                        .child(
                            div()
                                .truncate()
                                .child(Text::code(&key.fingerprint).muted_foreground()),
                        ),
                )
                .child(
                    Button::new(
                        row_id,
                        dbflux_i18n::t!("settings.ssh_tunnels.host_keys.remove"),
                    )
                    .danger()
                    .inline()
                    .icon(AppIcon::Delete)
                    .aria_label(dbflux_i18n::t!(
                        "settings.ssh_tunnels.host_keys.remove_aria",
                        host = host_port
                    ))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.ssh_form_field = SshFormField::HostKeyRemove(index);
                        this.ssh_host_key_target = Some((host.clone(), port));
                        this.remove_ssh_host_key(&host, port, cx);
                    })),
                ),
            cx,
        )
    }

    pub(super) fn render_ssh_form(
        &self,
        keyring_available: bool,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let alias_active = self.ssh_alias_active(cx);

        let host_port = layout::inline_controls()
            .child(self.render_ssh_input(
                &self.input_ssh_host,
                SshFormField::Host,
                dbflux_i18n::t!("ssh.host"),
                None,
                true,
                None,
                alias_active,
                cx,
            ))
            .child(self.render_ssh_input(
                &self.input_ssh_port,
                SshFormField::Port,
                dbflux_i18n::t!("ssh.port"),
                Some(SettingsMetrics::PORT_FIELD_WIDTH),
                true,
                None,
                alias_active,
                cx,
            ));

        layout::scrolled_sticky_form_shell(
            dbflux_components::composites::section_header(
                dbflux_i18n::t!("settings.ssh_tunnels.group.tunnel"),
                Some(AppIcon::Lock.into()),
                cx,
            ),
            div()
                .flex()
                .flex_col()
                .child(layout::form_row(
                    dbflux_i18n::t!("settings.ssh_tunnels.field.name"),
                    self.render_ssh_input(
                        &self.input_tunnel_name,
                        SshFormField::Name,
                        dbflux_i18n::t!("settings.ssh_tunnels.field.name"),
                        Some(SettingsMetrics::TEXT_FIELD_WIDTH),
                        false,
                        None,
                        false,
                        cx,
                    ),
                    None,
                ))
                .child(layout::form_row(
                    dbflux_i18n::t!("ssh.config_host.label"),
                    self.render_ssh_config_host_picker(cx),
                    None,
                ))
                .child(layout::form_row(
                    dbflux_i18n::t!("settings.ssh_tunnels.field.host_port"),
                    host_port,
                    None,
                ))
                .child(layout::form_row(
                    dbflux_i18n::t!("settings.ssh_tunnels.field.user"),
                    self.render_ssh_input(
                        &self.input_ssh_user,
                        SshFormField::User,
                        dbflux_i18n::t!("ssh.username"),
                        Some(SettingsMetrics::TEXT_FIELD_WIDTH),
                        true,
                        None,
                        alias_active,
                        cx,
                    ),
                    None,
                ))
                .child(dbflux_components::composites::section_header(
                    dbflux_i18n::t!("settings.ssh_tunnels.group.authentication"),
                    Some(AppIcon::KeyRound.into()),
                    cx,
                ))
                .child(self.render_ssh_auth_selector(cx))
                .child(match self.ssh_auth_method {
                    SshAuthSelection::PrivateKey => self
                        .render_private_key_fields(keyring_available, cx)
                        .into_any_element(),
                    SshAuthSelection::Password => self
                        .render_password_fields(keyring_available, cx)
                        .into_any_element(),
                })
                .children(self.render_test_status(cx))
                .child(self.render_host_keys_group(cx)),
            None,
            &self.ssh_form_scroll,
        )
    }

    /// Export and Delete, on the left of the footer, for a saved tunnel.
    pub(super) fn render_section_footer_leading_actions(
        &self,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        let tunnel_id = self.editing_tunnel_id?;

        Some(
            layout::inline_controls()
                .child(
                    Button::new(
                        "export-ssh-tunnel",
                        dbflux_i18n::t!("settings.ssh_tunnels.action.export"),
                    )
                    .secondary()
                    .icon(AppIcon::ExternalLink)
                    .focused(self.is_cursor_on(SshFormField::ExportButton))
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.request_export(cx);
                    })),
                )
                .child(
                    Button::new(
                        "delete-ssh-tunnel",
                        dbflux_i18n::t!("settings.ssh_tunnels.action.delete"),
                    )
                    .danger()
                    .icon(AppIcon::Delete)
                    .focused(self.is_cursor_on(SshFormField::DeleteButton))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.request_delete_tunnel(tunnel_id, cx);
                    })),
                )
                .into_any_element(),
        )
    }

    /// Test and Save, on the right of the footer.
    pub(super) fn render_section_footer_actions(
        &self,
        editing_id: Option<Uuid>,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        layout::inline_controls()
            .child(
                Button::new(
                    "test-ssh-tunnel",
                    dbflux_i18n::t!("settings.ssh_tunnels.action.test"),
                )
                .secondary()
                .icon(AppIcon::Plug)
                .focused(self.is_cursor_on(SshFormField::TestButton))
                .disabled(self.ssh_test_status == SshTestStatus::Testing)
                .on_click(cx.listener(|this, _, _, cx| {
                    this.test_ssh_tunnel(cx);
                })),
            )
            .child(
                Button::new(
                    "save-ssh-tunnel",
                    if editing_id.is_some() {
                        dbflux_i18n::t!("ssh.update")
                    } else {
                        dbflux_i18n::t!("ssh.create")
                    },
                )
                .primary()
                .icon(AppIcon::Check)
                .when_some(crate::settings::save_shortcut(), Button::kbd)
                .focused(self.is_cursor_on(SshFormField::SaveButton))
                .on_click(cx.listener(|this, _, window, cx| {
                    this.save_tunnel(window, cx);
                })),
            )
            .into_any_element()
    }
}

/// Element-id suffix of a detail form field.
fn ssh_field_id(field: SshFormField) -> &'static str {
    match field {
        SshFormField::Name => "name",
        SshFormField::SshConfigHost => "config-host",
        SshFormField::Host => "host",
        SshFormField::Port => "port",
        SshFormField::User => "user",
        SshFormField::KeyPath => "key-path",
        SshFormField::Passphrase => "passphrase",
        SshFormField::Password => "password",
        _ => "control",
    }
}

/// The stable element id of a recorded host key's Remove button. The host
/// is escaped to `[a-z0-9-]` — alphanumerics and hyphens pass through, every
/// other byte becomes `__` plus two hex digits — so distinct `(host, port)`
/// pairs can never collide: `a.b:22` and `a-b:22` produce different ids
/// where a plain dash replacement would give both `a-b-22` (a duplicate
/// node id is silently dropped from the accessibility tree).
fn host_key_remove_id(host: &str, port: u16) -> SharedString {
    let mut id = String::with_capacity(host.len() + 32);
    id.push_str("ssh-host-key-remove-");
    for byte in host.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'-' {
            id.push(byte as char);
        } else {
            id.push_str(&format!("__{:02x}", byte));
        }
    }
    id.push('-');
    id.push_str(&port.to_string());
    SharedString::from(id)
}
