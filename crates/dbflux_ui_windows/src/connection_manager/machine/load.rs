//! Reading the connection from its machine and showing it in the form.

use std::future::Future;

use dbflux_components::controls::InputState;
use dbflux_core::{ConnectionProfile, ProxyProfile};
use dbflux_ipc::daemon_socket::ProfileSettings;
use dbflux_machine_link::{AdminRefusal, read_profile_op, read_profile_settings};
use dbflux_ui_base::machine_text::refusal_lines;
use gpui::{Context, Entity, Window};

use super::{Loaded, Machine, MachineTarget};
use crate::connection_manager::ConnectionManagerWindow;

/// A connection as its machine answered it.
pub struct MachineSettings(Loaded);

fn parse(settings: ProfileSettings) -> Result<Loaded, serde_json::Error> {
    Ok(Loaded {
        profile: serde_json::from_value::<ConnectionProfile>(settings.profile)?,
        proxy: settings
            .proxy_profile
            .map(serde_json::from_value::<ProxyProfile>)
            .transpose()?,
        // A locked store cannot say, and leaving the field empty keeps what
        // there is either way.
        stored: settings
            .stored
            .into_iter()
            .filter(|credential| credential.stored != Some(false))
            .map(|credential| credential.name)
            .collect(),
        cleared_files: Default::default(),
        auth_profile_name: settings.auth_profile_name,
    })
}

/// Asks the machine for the settings of a connection, before there is a
/// window to edit them in. The error holds what the machine said, as lines.
pub fn read_machine_connection(
    target: &MachineTarget,
    remote_id: &str,
) -> impl Future<Output = Result<MachineSettings, Vec<String>>> + Send + 'static {
    let request = target
        .host
        .request(&target.machine_id, read_profile_op(remote_id));
    let machine = target.machine_name.clone();

    async move {
        let answer = match request.await {
            Ok(Ok(reply)) => read_profile_settings(&reply),
            Ok(Err(error)) => Err(AdminRefusal::unreachable(error.to_string())),
            Err(error) => Err(AdminRefusal::unreachable(error.to_string())),
        };
        let settings = answer.map_err(|refusal| refusal_lines(&refusal, &machine))?;
        parse(settings)
            .map(MachineSettings)
            .map_err(|error| vec![error.to_string()])
    }
}

impl ConnectionManagerWindow {
    /// Fills the form with what the machine answered.
    pub(super) fn show_machine_settings(
        &mut self,
        mut machine: Machine,
        settings: MachineSettings,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let MachineSettings(loaded) = settings;
        let mut profile = loaded.profile.clone();
        if let Some(proxy) = &loaded.proxy {
            profile.proxy_profile_id = Some(proxy.id);
        }
        machine.loaded = Some(loaded);
        self.machine = Some(Box::new(machine));
        self.editing_profile_id = Some(profile.id);
        self.show_profile(&profile, window, cx);
        // What a machine keeps is stored, whatever this flag says there:
        // unchecking Save is what removes it.
        self.form.form_save_password = true;
        self.show_stored_placeholders(window, cx);
    }

    /// Says on each input whose stored value was not sent that leaving it
    /// empty keeps it. The password says it through `password_placeholder`.
    fn show_stored_placeholders(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let mut inputs: Vec<(Entity<InputState>, &str)> = vec![
            (self.access.input_ssh_key_path.clone(), "ssh_private_key"),
            (self.access.input_ssh_key_passphrase.clone(), "ssh_secret"),
            (self.access.input_ssh_password.clone(), "ssh_secret"),
        ];
        inputs.extend(
            self.form
                .driver_inputs
                .iter()
                .map(|(field, input)| (input.clone(), field.as_str())),
        );
        let placeholders: Vec<_> = inputs
            .into_iter()
            .filter_map(|(input, name)| Some((input, self.stored_placeholder(name)?)))
            .collect();
        for (input, placeholder) in placeholders {
            input.update(cx, |input, cx| {
                input.set_placeholder(placeholder, window, cx)
            });
        }
    }
}
