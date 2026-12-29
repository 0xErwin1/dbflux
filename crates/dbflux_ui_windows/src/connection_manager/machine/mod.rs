//! The connection window on a connection a linked machine keeps.
//!
//! The form is the local one. The settings are read from the machine, saved
//! and tested there, and what a machine does not support is left out. Nothing
//! is written to this computer's profiles, keyring or MCP assignments.

mod load;
mod save;
mod settings;
mod test_connection;

pub use load::{MachineSettings, read_machine_connection};

use std::collections::HashSet;
use std::sync::Arc;

use dbflux_app::machine_links::MachinesHost;
use dbflux_components::components::value_source_selector::ValueSourceSelector;
use dbflux_components::controls::DropdownItem;
use dbflux_core::{CarriedFileKind, ConnectionProfile, FormValues, ProxyProfile};
use dbflux_ipc::daemon_socket::{OperatorCapability, ServedDriver};
use dbflux_ui_base::AppStateEntity;
use gpui::{App, Context, Entity, Window};

use super::{ActiveTab, ConnectionManagerWindow, FormFocus, SslCertSlot};

/// Stands in, while the form builds its settings, for the stored setting
/// `name` the machine does not send, so the driver accepts the empty field.
fn stand_in(name: &str, uri_scheme: &str) -> String {
    let value = format!("dbflux-kept-on-machine.{name}");
    if matches!(name, "uri" | "url" | "endpoint") {
        format!("{uri_scheme}://{value}")
    } else {
        value
    }
}

impl SslCertSlot {
    /// The file the slot names, as a machine stores it.
    pub(super) fn file_kind(self) -> CarriedFileKind {
        match self {
            Self::CaCert => CarriedFileKind::TlsRootCa,
            Self::ClientCert => CarriedFileKind::TlsClientCert,
            Self::ClientKey => CarriedFileKind::TlsClientKey,
        }
    }
}

/// The machine a connection window works on.
#[derive(Clone)]
pub struct MachineTarget {
    pub host: Arc<MachinesHost>,
    pub machine_id: String,
    pub machine_name: String,
}

/// The connection of a machine the window edits.
pub struct MachineConnection {
    pub remote_id: String,
    pub settings: MachineSettings,
}

pub(super) struct Machine {
    target: MachineTarget,
    /// The connection's id there; `None` for a new one.
    remote_id: Option<String>,
    /// What the machine answered to the read of the connection.
    loaded: Option<Loaded>,
    /// Set when a create got no answer: what the machine listed before it.
    unanswered: Option<HashSet<String>>,
    /// Whether the server tests settings before they are saved.
    can_test: bool,
    test: Option<test_connection::RunningTest>,
}

struct Loaded {
    profile: ConnectionProfile,
    /// The saved proxy the connection goes through, as the machine has it.
    proxy: Option<ProxyProfile>,
    /// The credentials, files and settings that are stored and not sent.
    stored: HashSet<String>,
    /// The stored files the form was told to remove.
    cleared_files: HashSet<String>,
    auth_profile_name: Option<String>,
}

/// The drivers `served` by a machine that the form can set up: the ones this
/// computer has, without those whose database is a local file and without
/// external ones.
pub fn machine_drivers(app_state: &AppStateEntity, served: &[ServedDriver]) -> Vec<String> {
    served
        .iter()
        .filter(|served| !served.id.starts_with("rpc:"))
        .filter(|served| {
            app_state
                .drivers()
                .get(&served.id)
                .is_some_and(|driver| !driver.form_definition().uses_file_form())
        })
        .map(|served| served.id.clone())
        .collect()
}

impl ConnectionManagerWindow {
    /// The window of a new connection on a machine, with the drivers it
    /// serves (see [`machine_drivers`]).
    pub fn new_on_machine(
        app_state: Entity<AppStateEntity>,
        target: MachineTarget,
        drivers: &[String],
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let mut instance = Self::new(app_state, window, cx);
        instance
            .available_drivers
            .retain(|driver| drivers.contains(&driver.id));
        instance.machine = Some(Box::new(Machine::new(target, None)));
        instance
    }

    /// The window of a connection a machine keeps, with the settings read
    /// from it (see [`read_machine_connection`]).
    pub fn new_for_edit_on_machine(
        app_state: Entity<AppStateEntity>,
        target: MachineTarget,
        connection: MachineConnection,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let mut instance = Self::new(app_state, window, cx);
        let machine = Machine::new(target, Some(connection.remote_id));
        instance.show_machine_settings(machine, connection.settings, window, cx);
        instance
    }

    pub(super) fn on_machine(&self) -> bool {
        self.machine.is_some()
    }

    pub(super) fn machine_name(&self) -> Option<&str> {
        self.machine
            .as_ref()
            .map(|machine| machine.target.machine_name.as_str())
    }

    /// The form's title, naming the machine as the window's title does: not
    /// every window manager shows that one.
    pub(super) fn titled(&self, title: String) -> String {
        match self.machine_name() {
            Some(machine) => format!("{title} — {machine}"),
            None => title,
        }
    }

    pub(super) fn offers_test(&self) -> bool {
        self.machine.as_ref().is_none_or(|machine| machine.can_test)
    }

    /// A machine takes literal values only, so the source selector shows
    /// there only for a source the connection already has.
    pub(super) fn shows_value_source(
        &self,
        selector: &Entity<ValueSourceSelector>,
        cx: &App,
    ) -> bool {
        !self.on_machine() || !selector.read(cx).is_literal(cx)
    }

    /// The input the cursor goes to when the source selector beside it is
    /// left out.
    pub(super) fn redirect_left_out(&self, focus: FormFocus, cx: &App) -> FormFocus {
        use FormFocus::*;

        let (selector, input) = match focus {
            HostValueSource => (&self.form.host_value_source_selector, Host),
            DatabaseValueSource => (&self.form.database_value_source_selector, Database),
            UserValueSource => (&self.form.user_value_source_selector, User),
            PasswordValueSource => (&self.form.password_value_source_selector, Password),
            SsmInstanceIdValueSource => (
                &self.access.ssm_instance_id_value_source_selector,
                SsmInstanceId,
            ),
            SsmRegionValueSource => (&self.access.ssm_region_value_source_selector, SsmRegion),
            SsmRemotePortValueSource => (
                &self.access.ssm_remote_port_value_source_selector,
                SsmRemotePort,
            ),
            _ => return focus,
        };
        if self.shows_value_source(selector, cx) {
            focus
        } else {
            input
        }
    }

    /// Whether the keyboard cursor has no control to land on.
    pub(super) fn is_left_out(&self, focus: FormFocus) -> bool {
        use FormFocus::*;

        if !self.on_machine() {
            return false;
        }
        match focus {
            TestConnection => !self.offers_test(),
            Diagnose
            | SshConfigHost
            | TestSsh
            | SaveAsTunnel
            | SshTrustHost
            | SshOpenHostKeys
            | SsmAuthLogin
            | SsmAuthRefresh
            | SettingsPreConnectHook
            | SettingsPostConnectHook
            | SettingsPreDisconnectHook
            | SettingsPostDisconnectHook
            | SettingsPreConnectHookExtra
            | SettingsPostConnectHookExtra
            | SettingsPreDisconnectHookExtra
            | SettingsPostDisconnectHookExtra => true,
            _ => false,
        }
    }

    pub(super) fn tab_is_left_out(&self, tab: ActiveTab) -> bool {
        self.on_machine() && matches!(tab, ActiveTab::Mcp | ActiveTab::Diagnostics)
    }

    fn loaded(&self) -> Option<&Loaded> {
        self.machine.as_ref()?.loaded.as_ref()
    }

    /// Whether the machine keeps a value under `name` that it did not send.
    pub(super) fn is_stored(&self, name: &str) -> bool {
        self.loaded()
            .is_some_and(|loaded| loaded.stored.contains(name))
    }

    /// The picker's clear action on a file the machine keeps.
    pub(super) fn forget_stored_file(&mut self, name: &str) {
        if let Some(loaded) = self
            .machine
            .as_mut()
            .and_then(|machine| machine.loaded.as_mut())
            && loaded.stored.remove(name)
        {
            loaded.cleared_files.insert(name.to_string());
        }
    }

    /// The placeholder of an input whose stored value is kept when left empty.
    pub(super) fn stored_placeholder(&self, name: &str) -> Option<String> {
        self.is_stored(name)
            .then(|| dbflux_i18n::t!("settings.auth_profiles.leave_blank_hint"))
    }

    /// The custom environment the connection has on the machine.
    pub(super) fn machine_environment(&self) -> Option<uuid::Uuid> {
        self.loaded()?.profile.custom_environment_id
    }

    /// The auth profile the connection already uses on the machine.
    pub(super) fn machine_auth_profile(&self) -> Option<uuid::Uuid> {
        self.loaded()?.profile.selected_auth_profile_id()
    }

    /// How the machine names the auth profile `id`, when it is the
    /// connection's.
    pub(super) fn machine_auth_profile_name(&self, id: uuid::Uuid) -> Option<String> {
        (self.machine_auth_profile() == Some(id))
            .then(|| self.loaded()?.auth_profile_name.clone())
            .flatten()
    }

    /// A label of an auth profile, with the state of its session on this
    /// computer where that is what connects.
    pub(super) fn with_session_status(&self, label: String, status: &str) -> String {
        if self.on_machine() {
            label
        } else {
            format!("{label} [{status}]")
        }
    }

    /// Adds the auth profile the connection uses on the machine when this
    /// computer does not have it, so picking another one can be undone.
    pub(super) fn list_machine_auth_profile(
        &mut self,
        auth_items: &mut Vec<DropdownItem>,
        ssm_items: &mut Vec<DropdownItem>,
    ) {
        let Some(id) = self.machine_auth_profile() else {
            return;
        };
        if self.auth_profile.auth_profile_uuids.contains(&id) {
            return;
        }
        let name = self.dangling_auth_label(id);
        auth_items.push(DropdownItem::with_value(name.clone(), id.to_string()));
        ssm_items.push(DropdownItem::with_value(name, id.to_string()));
        self.auth_profile.auth_profile_uuids.push(id);
        self.access.ssm_auth_profile_uuids.push(id);
    }

    /// The saved proxies the form lists: this computer's, and the one the
    /// connection already has on the machine.
    pub(super) fn proxy_choices(&self, cx: &App) -> Vec<ProxyProfile> {
        let mut proxies = self.app_state.read(cx).proxies().to_vec();
        if let Some(remote) = self.loaded().and_then(|loaded| loaded.proxy.as_ref()) {
            match proxies.iter_mut().find(|proxy| proxy.id == remote.id) {
                Some(local) => *local = remote.clone(),
                None => proxies.push(remote.clone()),
            }
        }
        proxies
    }

    /// Whether the machine keeps the connection URI and nothing replaces it.
    pub(super) fn keeps_stored_uri(&self, cx: &App) -> bool {
        self.is_stored("uri")
            && self
                .form
                .driver_inputs
                .get("uri")
                .is_some_and(|input| input.read(cx).value().is_empty())
    }

    /// The scheme a stand-in of a stored address takes.
    fn uri_scheme(&self) -> String {
        self.form
            .selected_driver
            .as_ref()
            .map(|driver| driver.metadata().uri_scheme.clone())
            .unwrap_or_default()
    }

    /// Fills the empty fields whose stored value the machine keeps, so the
    /// driver builds settings from them.
    pub(super) fn fill_kept_settings(&self, values: &mut FormValues) {
        let Some(loaded) = self.loaded() else {
            return;
        };
        let scheme = self.uri_scheme();
        for name in &loaded.stored {
            if let Some(value) = values.get_mut(name)
                && value.is_empty()
                && name != "password"
            {
                *value = stand_in(name, &scheme);
            }
        }
    }

    /// The stand-ins the settings were built with: those of the inputs left
    /// empty.
    pub(super) fn filled_stand_ins(&self, cx: &App) -> Vec<String> {
        let Some(loaded) = self.loaded() else {
            return Vec::new();
        };
        let scheme = self.uri_scheme();
        loaded
            .stored
            .iter()
            .filter(|name| {
                self.form
                    .driver_inputs
                    .get(*name)
                    .is_some_and(|input| input.read(cx).value().is_empty())
            })
            .map(|name| stand_in(name, &scheme))
            .collect()
    }
}

impl Machine {
    fn new(target: MachineTarget, remote_id: Option<String>) -> Self {
        let can_test = target
            .host
            .advertises(&target.machine_id, OperatorCapability::ConnectionForm);
        Self {
            target,
            remote_id,
            loaded: None,
            unanswered: None,
            can_test,
            test: None,
        }
    }
}

#[cfg(test)]
mod tests;
