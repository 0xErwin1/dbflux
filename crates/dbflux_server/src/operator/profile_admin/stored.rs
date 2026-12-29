//! A connection as its rows hold it. The daemon's registry does not keep every
//! field: its loader leaves out the settings overrides and the navigator
//! settings, and replaces hook bindings with the hooks they resolved to. Saving
//! from the registry would erase what was left out.

use dbflux_core::{ConnectionProfile, HookPhase};
use dbflux_ipc::daemon_socket::error_code;
use dbflux_storage::StorageRuntime;
use uuid::Uuid;

use crate::operator::{ChannelError, OperatorServer};

pub(super) struct StoredProfile {
    pub profile: ConnectionProfile,
    /// False when a hook row could not be read into `profile`, so saving it
    /// would drop that hook.
    pub hooks_complete: bool,
    /// False for a row the storage cannot turn back into its settings, which
    /// `profile` then holds defaults for.
    settings_loadable: bool,
}

impl OperatorServer {
    pub(super) async fn stored_profile(&self, id: Uuid) -> Result<StoredProfile, ChannelError> {
        let unreadable = |reason: String| {
            ChannelError::new(
                error_code::INTERNAL,
                format!("the stored settings of connection {id} could not be read: {reason}"),
            )
        };
        let Some(path) = self.state.profile_store_path.clone() else {
            return Err(unreadable(
                "no profile store path on this daemon state".to_string(),
            ));
        };
        let stored = tokio::task::spawn_blocking(move || load(path, id))
            .await
            .map_err(|error| unreadable(error.to_string()))?
            .map_err(unreadable)?;
        if !stored.settings_loadable {
            return Err(ChannelError::new(
                error_code::INVALID_PROFILE,
                "this server cannot load the settings of an external driver's connection back \
                 from its database, so it neither reads nor changes them",
            ));
        }
        Ok(stored)
    }
}

fn load(path: std::path::PathBuf, id: Uuid) -> Result<StoredProfile, String> {
    let runtime = StorageRuntime::for_path(path).map_err(|error| error.to_string())?;
    let profile = dbflux_app::config_loader::load_config(&runtime)
        .map_err(|error| error.to_string())?
        .profiles
        .into_iter()
        .find(|profile| profile.id == id)
        .ok_or_else(|| "there is no row that can be loaded".to_string())?;

    let repository = runtime.connection_profiles();
    let id = id.to_string();
    let hook_rows = repository
        .hooks()
        .get_for_profile(&id)
        .map_err(|error| error.to_string())?
        .len();
    let binding_rows = repository
        .hook_bindings()
        .get_for_profile(&id)
        .map_err(|error| error.to_string())?
        .len();

    let phases = [
        HookPhase::PreConnect,
        HookPhase::PostConnect,
        HookPhase::PreDisconnect,
        HookPhase::PostDisconnect,
    ];
    let hooks: usize = profile.hooks.as_ref().map_or(0, |hooks| {
        hooks.pre_connect.len()
            + hooks.post_connect.len()
            + hooks.pre_disconnect.len()
            + hooks.post_disconnect.len()
    });
    let bindings: usize = profile.hook_bindings.as_ref().map_or(0, |bindings| {
        phases
            .iter()
            .map(|phase| bindings.phase_bindings(*phase).len())
            .sum()
    });
    let external = repository
        .driver_configs()
        .get_for_profile(&id)
        .map_err(|error| error.to_string())?
        .is_some_and(|config| config.external_kind.is_some());
    Ok(StoredProfile {
        settings_loadable: !external,
        hooks_complete: hooks == hook_rows && bindings == binding_rows,
        profile,
    })
}
