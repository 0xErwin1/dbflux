use super::SettingsSection;
use super::SettingsSectionId;
use super::form_section::{FormSection, create_blur_subscription};
use super::layout;
use super::section_trait::{SectionFocusEvent, SectionPortabilityEvent};
use super::ssh_tunnels::SshFormNav;
use crate::connection_manager::ExportTarget;
use crate::labels::ssh_tunnels_delete_body;
use crate::ssh_host_key_banner::HostKeyRefusal;
use crate::ssh_host_picker::{SshHostPicker, SshHostsLoaded, SshPickerStatus};
use crate::ssh_shared::SshAuthSelection;
use crate::tokens::{FormMetrics, SettingsMetrics};
use dbflux_components::controls::{
    Button, Checkbox, DropdownSelectionChanged, Input, InputEvent, InputState,
};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{
    BannerBlock, BannerVariant, Icon, SegmentedControl, SegmentedItem, Text,
};
use dbflux_components::tokens::{Spacing, ui};
use dbflux_core::SshTunnelProfile;
use dbflux_ssh::RecordedHostKey;
use dbflux_ui_base::{AppStateChanged, AppStateEntity};
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;
use gpui_component::dialog::{Dialog, DialogButtonProps};
use std::path::PathBuf;
use uuid::Uuid;

/// Frames a reveal keeps scrolling: the first one has no layout to measure.
pub(in crate::settings) const REVEAL_FRAMES: u8 = 3;

#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) enum SshFocus {
    ProfileList,
    Form,
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) enum SshFormField {
    Name,
    SshConfigHost,
    Host,
    Port,
    User,
    AuthPrivateKey,
    AuthPassword,
    KeyPath,
    KeyBrowse,
    Passphrase,
    Password,
    SaveSecret,
    ExportButton,
    DeleteButton,
    TestButton,
    SaveButton,
    /// The Trust this host action of the unknown-host-key banner: a ring
    /// stop only while that banner shows.
    TrustButton,
    /// The search field above the recorded host keys.
    HostKeySearch,
    /// The Remove button of the recorded-host-keys row `index` of the
    /// filtered list, not of the full store.
    HostKeyRemove(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SshTestStatus {
    None,
    Testing,
    Success,
    Failed,
    /// The Trust this host action itself failed; `ssh_test_error` says why.
    TrustFailed,
    /// The tested host is not recorded; the banner shows the presented
    /// fingerprint and the trust action.
    UnknownHostKey,
    /// The tested host presented a different key than the recorded one; the
    /// banner shows both fingerprints and offers no trust action.
    ChangedHostKey,
}

/// Manual host/port/user the user had typed before picking an SSH config
/// host, restored when the alias is cleared.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SshManualValues {
    pub(super) host: String,
    pub(super) port: String,
    pub(super) user: String,
}

pub(super) struct SshTunnelsSection {
    pub(super) app_state: Entity<AppStateEntity>,
    pub(super) editing_tunnel_id: Option<Uuid>,
    pub(super) input_tunnel_name: Entity<InputState>,
    pub(super) input_ssh_host: Entity<InputState>,
    pub(super) input_ssh_port: Entity<InputState>,
    pub(super) input_ssh_user: Entity<InputState>,
    pub(super) input_ssh_key_path: Entity<InputState>,
    pub(super) input_ssh_key_passphrase: Entity<InputState>,
    pub(super) input_ssh_password: Entity<InputState>,
    pub(super) ssh_auth_method: SshAuthSelection,
    pub(super) form_save_secret: bool,
    pub(super) show_ssh_passphrase: bool,
    pub(super) show_ssh_password: bool,
    pub(super) ssh_focus: SshFocus,
    pub(super) ssh_selected_idx: Option<usize>,
    pub(super) ssh_form_field: SshFormField,
    pub(super) ssh_editing_field: bool,
    pub(super) ssh_test_status: SshTestStatus,
    pub(super) ssh_test_error: Option<String>,
    /// The host-key refusal the banner shows, set for the unknown-host and
    /// changed-key states.
    pub(super) ssh_host_key_refusal: Option<HostKeyRefusal>,
    /// The target the refusal was produced for. The banner and its Trust
    /// action only apply while the form still names it.
    pub(super) ssh_tested_target: Option<dbflux_core::SshTunnelConfig>,
    /// Bounds of the recorded-host-keys group, measured every frame so a
    /// reveal can scroll its header to the top of the view.
    pub(super) ssh_host_keys_group_bounds: std::rc::Rc<std::cell::Cell<Bounds<Pixels>>>,
    /// The recorded host keys the group below the form lists.
    pub(super) ssh_host_keys: Vec<RecordedHostKey>,
    /// The host key the removal cursor points at, as `(host, port)`. Bound
    /// to the key's identity, not its row, so a refresh that re-orders the
    /// rows cannot redirect a pending removal to another key.
    pub(super) ssh_host_key_target: Option<(String, u16)>,
    /// Search field of the recorded-host-keys group.
    pub(super) input_host_key_search: Entity<InputState>,
    /// What the search field holds, kept here so the filter never waits for
    /// the input entity: the input follows it on the next render.
    pub(super) host_key_query: String,
    /// Indices into `ssh_host_keys` of the keys the query keeps, in store
    /// order. Only meaningful while the query is not empty.
    pub(super) host_key_matches: Vec<usize>,
    /// The query was pre-set by the Connection Manager's Open Settings; the
    /// arrival note shows until the user edits or clears it.
    pub(super) host_key_arrival: bool,
    /// Bumped whenever the query changes, so a removal that finishes later
    /// can tell whether the filter it saw at the start still holds.
    pub(super) host_key_filter_revision: u64,
    /// The input must be set to `host_key_query` in the next render, which
    /// has the `Window` that `set_value` needs.
    pub(super) host_key_input_stale: bool,
    /// The search input held the keyboard focus when the page last rendered,
    /// so its ring shows however the focus got there (a click included).
    pub(super) host_key_search_focused: bool,
    /// Scroll state of the virtualized recorded-host-keys list.
    pub(super) host_key_list_scroll: UniformListScrollHandle,
    /// Rows one PgUp or PgDn jumps: the rows the list showed last frame.
    pub(super) host_key_page_rows: std::rc::Rc<std::cell::Cell<usize>>,
    /// Load or removal failure of the recorded-host-keys group.
    pub(super) ssh_host_keys_error: Option<String>,
    /// Request number of the newest recorded-host-keys refresh; a
    /// completion carrying an older number is stale and discarded.
    pub(super) ssh_host_keys_request: u64,
    /// Version of the form's contents. Bumped on every profile switch and
    /// input edit; async completions compare it to drop results that no
    /// longer belong to the form the user is looking at.
    pub(super) ssh_form_revision: u64,
    /// Scroll state of the detail pane, so the recorded host keys can be
    /// scrolled into view.
    pub(super) ssh_form_scroll: ScrollHandle,
    /// Frames left in which the detail pane still scrolls to its recorded
    /// host keys: the first frames after a reveal have no layout yet, so the
    /// scroll is applied again until the extent is known.
    pub(super) pending_reveal_host_keys: u8,
    /// A reveal was asked for before the recorded keys finished loading:
    /// the group changes height when they arrive, so the scroll runs again
    /// then.
    pub(super) reveal_host_keys_after_load: bool,
    /// Whether a recorded-host-keys load has completed, so a reveal can
    /// scroll at once instead of waiting for one.
    pub(super) ssh_host_keys_loaded: bool,
    /// Test seam (S7): read the recorded host keys from this file instead of
    /// the user's data directory. Production always reads the real store.
    pub(super) ssh_known_hosts_path: Option<PathBuf>,
    pub(super) content_focused: bool,
    pub(super) switching_input: bool,
    pub(super) pending_ssh_key_path: Option<String>,
    pub(super) pending_delete_tunnel_id: Option<Uuid>,
    pub(super) pending_sync_from_app_state: bool,
    pub(super) ssh_host_picker: Entity<SshHostPicker>,
    pub(super) ssh_manual_backup: Option<SshManualValues>,
    /// Dropdown selection drained in `render`, where a `Window` is
    /// available (the selection subscription has none).
    pub(super) pending_ssh_config_host_index: Option<usize>,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<SectionFocusEvent> for SshTunnelsSection {}
impl EventEmitter<SectionPortabilityEvent> for SshTunnelsSection {}

impl SshTunnelsSection {
    /// Ask the coordinator to export the SSH tunnel currently loaded in the form.
    pub(super) fn request_export(&mut self, cx: &mut Context<Self>) {
        if let Some(id) = self.editing_tunnel_id {
            cx.emit(SectionPortabilityEvent::OpenExport(
                ExportTarget::SshTunnel(id),
            ));
        }
    }

    /// Ask the coordinator to open the import wizard.
    pub(super) fn request_import(&mut self, cx: &mut Context<Self>) {
        cx.emit(SectionPortabilityEvent::OpenImport);
    }
}

impl FormSection for SshTunnelsSection {
    type Focus = SshFocus;
    type FormField = SshFormField;

    fn focus_area(&self) -> Self::Focus {
        self.ssh_focus
    }

    fn set_focus_area(&mut self, focus: Self::Focus) {
        self.ssh_focus = focus;
    }

    fn form_field(&self) -> Self::FormField {
        self.ssh_form_field
    }

    fn set_form_field(&mut self, field: Self::FormField) {
        self.ssh_form_field = field;
    }

    fn editing_field(&self) -> bool {
        self.ssh_editing_field
    }

    fn set_editing_field(&mut self, editing: bool) {
        self.ssh_editing_field = editing;
    }

    fn switching_input(&self) -> bool {
        self.switching_input
    }

    fn set_switching_input(&mut self, switching: bool) {
        self.switching_input = switching;
    }

    fn content_focused(&self) -> bool {
        self.content_focused
    }

    fn list_focus() -> Self::Focus {
        SshFocus::ProfileList
    }

    fn form_focus() -> Self::Focus {
        SshFocus::Form
    }

    fn first_form_field() -> Self::FormField {
        SshFormField::Name
    }

    fn form_rows(&self) -> Vec<Vec<Self::FormField>> {
        self.form_nav().form_rows()
    }

    fn is_input_field(field: Self::FormField) -> bool {
        SshFormNav::is_input_field(field)
    }

    fn validate_form_field(&mut self) {
        self.validate_ssh_form_field();
    }

    fn focus_current_field(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.ssh_editing_field = true;

        match self.ssh_form_field {
            SshFormField::Name => {
                self.input_tunnel_name
                    .update(cx, |s, cx| s.focus(window, cx));
            }
            SshFormField::SshConfigHost => {
                self.ssh_editing_field = false;
                let dropdown = self.ssh_host_picker.read(cx).dropdown().clone();
                dropdown.update(cx, |dropdown, cx| dropdown.focus(window, cx));
            }
            SshFormField::Host => {
                self.input_ssh_host.update(cx, |s, cx| s.focus(window, cx));
            }
            SshFormField::Port => {
                self.input_ssh_port.update(cx, |s, cx| s.focus(window, cx));
            }
            SshFormField::User => {
                self.input_ssh_user.update(cx, |s, cx| s.focus(window, cx));
            }
            SshFormField::KeyPath => {
                self.input_ssh_key_path
                    .update(cx, |s, cx| s.focus(window, cx));
            }
            SshFormField::Passphrase => {
                self.input_ssh_key_passphrase
                    .update(cx, |s, cx| s.focus(window, cx));
            }
            SshFormField::Password => {
                self.input_ssh_password
                    .update(cx, |s, cx| s.focus(window, cx));
            }
            SshFormField::HostKeySearch => {
                self.input_host_key_search
                    .update(cx, |s, cx| s.focus(window, cx));
            }
            _ => {
                self.ssh_editing_field = false;
            }
        }
    }

    fn activate_current_field(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        match self.ssh_form_field {
            SshFormField::SshConfigHost => {
                let dropdown = self.ssh_host_picker.read(cx).dropdown().clone();
                dropdown.update(cx, |dropdown, cx| dropdown.toggle_open(cx));
            }
            SshFormField::AuthPrivateKey => {
                self.set_ssh_auth_method(SshAuthSelection::PrivateKey);
                self.validate_form_field();
            }
            SshFormField::AuthPassword => {
                self.set_ssh_auth_method(SshAuthSelection::Password);
                self.validate_form_field();
            }
            SshFormField::KeyBrowse => {
                self.browse_ssh_key(window, cx);
            }
            SshFormField::SaveSecret => {
                self.form_save_secret = !self.form_save_secret;
            }
            SshFormField::SaveButton => {
                self.save_tunnel(window, cx);
            }
            SshFormField::TestButton => {
                self.test_ssh_tunnel(cx);
            }
            SshFormField::DeleteButton => {
                if let Some(id) = self.editing_tunnel_id {
                    self.request_delete_tunnel(id, cx);
                }
            }
            SshFormField::ExportButton => {
                self.request_export(cx);
            }
            SshFormField::TrustButton => {
                self.trust_ssh_host_key(cx);
            }
            SshFormField::HostKeyRemove(_) => {
                self.remove_cursor_host_key(cx);
            }
            field if Self::is_input_field(field) => {
                self.focus_current_field(window, cx);
            }
            _ => {}
        }

        cx.notify();
    }
}

mod host_keys_render;
mod render;
#[cfg(test)]
mod tests;

/// The seven text inputs of the tunnel form.
struct SshFormInputs {
    tunnel_name: Entity<InputState>,
    host: Entity<InputState>,
    port: Entity<InputState>,
    user: Entity<InputState>,
    key_path: Entity<InputState>,
    key_passphrase: Entity<InputState>,
    password: Entity<InputState>,
}

impl SshFormInputs {
    fn new(window: &mut Window, cx: &mut Context<SshTunnelsSection>) -> Self {
        Self {
            tunnel_name: cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder(dbflux_i18n::t!("settings.ssh_tunnels.placeholder_name"))
            }),
            host: cx.new(|cx| InputState::new(window, cx).placeholder("bastion.example.com")),
            port: cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder("22")
                    .default_value("22")
            }),
            user: cx.new(|cx| InputState::new(window, cx).placeholder("ec2-user")),
            key_path: cx.new(|cx| InputState::new(window, cx).placeholder("~/.ssh/id_rsa")),
            key_passphrase: cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder(dbflux_i18n::t!(
                        "settings.ssh_tunnels.placeholder_passphrase"
                    ))
                    .masked(true)
            }),
            password: cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder(dbflux_i18n::t!("settings.ssh_tunnels.placeholder_password"))
                    .masked(true)
            }),
        }
    }

    fn all(&self) -> [&Entity<InputState>; 7] {
        [
            &self.tunnel_name,
            &self.host,
            &self.port,
            &self.user,
            &self.key_path,
            &self.key_passphrase,
            &self.password,
        ]
    }

    /// The blur subscriptions of every input, then the revision ones: every
    /// edit invalidates results of tasks the previous form started, so a
    /// late test or trust completion must not land on edited fields.
    fn subscriptions(&self, cx: &mut Context<SshTunnelsSection>) -> Vec<Subscription> {
        let mut subscriptions: Vec<Subscription> = self
            .all()
            .into_iter()
            .map(|input| create_blur_subscription(cx, input))
            .collect();

        subscriptions.extend(self.all().into_iter().map(|input| {
            cx.subscribe(input, |this, _, event: &InputEvent, _cx| {
                if matches!(event, InputEvent::Change) {
                    this.invalidate_ssh_test();
                }
            })
        }));

        subscriptions
    }
}

impl SshTunnelsSection {
    /// Scrolls the detail pane to the recorded host keys group, the last
    /// block of the form.
    ///
    /// `filter` is the `host:port` the Connection Manager's changed-key
    /// warning names: the search field is pre-set to it and the arrival note
    /// shows.
    pub(in crate::settings) fn reveal_host_keys(
        &mut self,
        filter: Option<String>,
        cx: &mut Context<Self>,
    ) {
        if let Some(filter) = filter {
            self.set_host_key_query(filter, true);
        }
        self.pending_reveal_host_keys = REVEAL_FRAMES;
        self.reveal_host_keys_after_load = true;
        // The page may predate a key the Connection Manager has recorded
        // since, and so may a first load still in flight; a newer request
        // supersedes it and ends in the same scroll.
        self.refresh_host_keys(cx);
        cx.notify();
    }

    pub(super) fn new(
        app_state: Entity<AppStateEntity>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let inputs = SshFormInputs::new(window, cx);
        let mut subscriptions = inputs.subscriptions(cx);

        let input_host_key_search = cx.new(|cx| {
            InputState::new(window, cx).placeholder(dbflux_i18n::t!(
                "settings.ssh_tunnels.host_keys.search_placeholder"
            ))
        });
        subscriptions.push(create_blur_subscription(cx, &input_host_key_search));
        subscriptions.push(cx.subscribe(
            &input_host_key_search,
            |this, input, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change) {
                    let typed = input.read(cx).value().to_string();
                    this.host_key_query_typed(typed, cx);
                }
            },
        ));

        subscriptions.push(
            cx.subscribe(&app_state, |this, _, _: &AppStateChanged, cx| {
                this.pending_sync_from_app_state = true;
                cx.notify();
            }),
        );

        let ssh_host_picker = SshHostPicker::load_default(cx);
        subscriptions.push(
            cx.subscribe(&ssh_host_picker, |_this, _, _: &SshHostsLoaded, cx| {
                cx.notify();
            }),
        );
        let picker_dropdown = ssh_host_picker.read(cx).dropdown().clone();
        subscriptions.push(cx.subscribe(
            &picker_dropdown,
            |this, _, event: &DropdownSelectionChanged, cx| {
                this.pending_ssh_config_host_index = Some(event.index);
                cx.notify();
            },
        ));

        let mut section = Self::with_parts(
            app_state,
            inputs,
            input_host_key_search,
            ssh_host_picker,
            subscriptions,
        );

        // The recorded host keys load off the foreground thread; the loader
        // itself stays empty under cfg(test) until a fixture is injected
        // (S7, like SshHostPicker::load_default).
        section.refresh_host_keys(cx);

        section
    }

    fn with_parts(
        app_state: Entity<AppStateEntity>,
        inputs: SshFormInputs,
        input_host_key_search: Entity<InputState>,
        ssh_host_picker: Entity<SshHostPicker>,
        subscriptions: Vec<Subscription>,
    ) -> Self {
        Self {
            app_state,
            editing_tunnel_id: None,
            input_tunnel_name: inputs.tunnel_name,
            input_ssh_host: inputs.host,
            input_ssh_port: inputs.port,
            input_ssh_user: inputs.user,
            input_ssh_key_path: inputs.key_path,
            input_ssh_key_passphrase: inputs.key_passphrase,
            input_ssh_password: inputs.password,
            ssh_auth_method: SshAuthSelection::PrivateKey,
            form_save_secret: true,
            show_ssh_passphrase: false,
            show_ssh_password: false,
            ssh_focus: SshFocus::ProfileList,
            ssh_selected_idx: None,
            ssh_form_field: SshFormField::Name,
            ssh_editing_field: false,
            ssh_test_status: SshTestStatus::None,
            ssh_test_error: None,
            ssh_host_key_refusal: None,
            ssh_tested_target: None,
            ssh_host_keys_group_bounds: Default::default(),
            ssh_host_keys: Vec::new(),
            ssh_host_key_target: None,
            input_host_key_search,
            host_key_query: String::new(),
            host_key_matches: Vec::new(),
            host_key_arrival: false,
            host_key_filter_revision: 0,
            host_key_input_stale: false,
            host_key_search_focused: false,
            host_key_list_scroll: UniformListScrollHandle::new(),
            host_key_page_rows: Default::default(),
            ssh_host_keys_error: None,
            ssh_host_keys_request: 0,
            ssh_form_revision: 0,
            ssh_form_scroll: ScrollHandle::new(),
            pending_reveal_host_keys: 0,
            reveal_host_keys_after_load: false,
            ssh_host_keys_loaded: false,
            ssh_known_hosts_path: None,
            content_focused: false,
            switching_input: false,
            pending_ssh_key_path: None,
            pending_delete_tunnel_id: None,
            pending_sync_from_app_state: false,
            ssh_host_picker,
            ssh_manual_backup: None,
            pending_ssh_config_host_index: None,
            _subscriptions: subscriptions,
        }
    }
}

impl SettingsSection for SshTunnelsSection {
    fn section_id(&self) -> SettingsSectionId {
        SettingsSectionId::SshTunnels
    }

    fn handle_key_event(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        SshTunnelsSection::handle_key_event(self, event, window, cx);
    }

    fn focus_in(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        self.content_focused = true;
        cx.notify();
    }

    fn focus_out(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        self.content_focused = false;
        self.set_editing_field(false);
        cx.notify();
    }

    fn is_dirty(&self, cx: &App) -> bool {
        self.has_unsaved_ssh_changes(cx)
    }

    fn render_footer_actions(
        &self,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        Some(self.render_section_footer_actions(self.editing_tunnel_id, cx))
    }

    fn render_footer_leading_actions(
        &self,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        self.render_section_footer_leading_actions(cx)
    }

    fn save_from_shortcut(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.save_tunnel(window, cx);
    }
}

impl Render for SshTunnelsSection {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if self.pending_sync_from_app_state {
            self.pending_sync_from_app_state = false;
            self.sync_from_app_state(window, cx);
        }

        if let Some(index) = self.pending_ssh_config_host_index.take() {
            self.apply_ssh_config_host_index(index, window, cx);
        }

        if let Some(key_path) = self.pending_ssh_key_path.take() {
            self.input_ssh_key_path.update(cx, |state, cx| {
                state.set_value(key_path, window, cx);
            });
            self.ssh_focus = SshFocus::Form;
            self.ssh_form_field = SshFormField::KeyPath;
        }

        self.drop_stale_host_key_refusal(cx);

        self.host_key_search_focused = self
            .input_host_key_search
            .read(cx)
            .focus_handle(cx)
            .contains_focused(window, cx);

        if std::mem::take(&mut self.host_key_input_stale) {
            let query = self.host_key_query.clone();
            self.input_host_key_search
                .update(cx, |state, cx| state.set_value(query, window, cx));
        }

        if self.pending_reveal_host_keys > 0 {
            self.pending_reveal_host_keys -= 1;
            self.scroll_host_keys_header_to_top();
            cx.notify();
        }

        let show_ssh_passphrase = self.show_ssh_passphrase;
        self.input_ssh_key_passphrase.update(cx, |state, cx| {
            state.set_masked(!show_ssh_passphrase, window, cx);
        });

        let show_ssh_password = self.show_ssh_password;
        self.input_ssh_password.update(cx, |state, cx| {
            state.set_masked(!show_ssh_password, window, cx);
        });

        let (tunnels, keyring_available) = {
            let state = self.app_state.read(cx);
            (state.ssh_tunnels().to_vec(), state.secret_store_available())
        };

        let editing_id = self.editing_tunnel_id;
        let show_delete_confirm = self.pending_delete_tunnel_id.is_some();

        let tunnel_delete_name = self
            .pending_delete_tunnel_id
            .and_then(|tunnel_id| {
                self.app_state
                    .read(cx)
                    .ssh_tunnels()
                    .iter()
                    .find(|tunnel| tunnel.id == tunnel_id)
                    .map(|tunnel| tunnel.name.clone())
            })
            .unwrap_or_default();

        layout::split_section_shell(
            cx.theme().border,
            dbflux_components::composites::page_header(
                dbflux_i18n::t!("settings.ssh_tunnels.section_title"),
                dbflux_i18n::t!("settings.ssh_tunnels.section_description"),
                cx,
            ),
            self.render_ssh_list(&tunnels, editing_id, cx),
            self.render_ssh_form(keyring_available, cx),
        )
        .when(show_delete_confirm, |element| {
            let entity = cx.entity().clone();
            let entity_cancel = entity.clone();

            element.child(
                Dialog::new(cx)
                    .title(dbflux_i18n::t!("settings.ssh_tunnels.delete_dialog_title"))
                    .button_props(DialogButtonProps::default().show_cancel(true))
                    .overlay_closable(false)
                    .close_button(false)
                    .on_ok(move |_, _, cx| {
                        entity.update(cx, |section, cx| {
                            section.confirm_delete_tunnel(cx);
                        });
                        true
                    })
                    .on_cancel(move |_, _, cx| {
                        entity_cancel.update(cx, |section, cx| {
                            section.cancel_delete_tunnel(cx);
                        });
                        true
                    })
                    .child(
                        div()
                            .text_sm()
                            .child(ssh_tunnels_delete_body(&tunnel_delete_name)),
                    ),
            )
        })
    }
}
