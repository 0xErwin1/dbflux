//! What the success toast says about the copy, worded from what travelled.

use dbflux_ipc::daemon_socket::CarriedAuthProfile;
use dbflux_machine_link::{CopiedAuthProfile, CopyPreview};

/// The credentials that went into the machine's store with the copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Travelled {
    pub(crate) password: bool,
    pub(crate) tunnel: bool,
    pub(crate) proxy: bool,
    pub(crate) files: bool,
    /// The name the auth profile has here, when it travels.
    pub(crate) auth_profile: Option<String>,
}

impl Travelled {
    pub(super) fn of(preview: &CopyPreview, auth: Option<&CarriedAuthProfile>) -> Self {
        Self {
            password: preview.password,
            tunnel: preview
                .tunnel
                .as_ref()
                .is_some_and(|tunnel| tunnel.has_secret),
            proxy: preview
                .proxy
                .as_ref()
                .is_some_and(|proxy| proxy.has_credentials),
            files: preview.files.iter().any(|file| file.server_path.is_none()),
            auth_profile: auth.map(|auth| auth.name.clone()),
        }
    }

    /// The toast body: what is now in the machine's store, and the auth
    /// profile's name there when the machine used another one. `None` when
    /// there is neither.
    pub(super) fn body(&self, machine: &str, copied: Option<&CopiedAuthProfile>) -> Option<String> {
        let lines: Vec<String> = self
            .stored(machine)
            .into_iter()
            .chain(self.renamed(copied))
            .collect();
        (!lines.is_empty()).then(|| lines.join(" "))
    }

    /// The toast body for a copy the machine may lose in a crash.
    pub(super) fn durability_body(
        &self,
        machine: &str,
        copied: Option<&CopiedAuthProfile>,
    ) -> String {
        let warning = dbflux_i18n::t!("machines.copy.result.durability_body", machine = machine);
        match self.renamed(copied) {
            Some(renamed) => format!("{warning} {renamed}"),
            None => warning,
        }
    }

    fn renamed(&self, copied: Option<&CopiedAuthProfile>) -> Option<String> {
        copied
            .filter(|copied| self.auth_profile.as_ref() != Some(&copied.name))
            .map(|copied| {
                dbflux_i18n::t!(
                    "machines.copy.result.auth_profile_renamed",
                    name = copied.name.clone()
                )
            })
    }

    fn stored(&self, machine: &str) -> Option<String> {
        let items: Vec<String> = [
            (self.password, "machines.copy.result.item_password"),
            (self.tunnel, "machines.copy.result.item_tunnel"),
            (self.proxy, "machines.copy.result.item_proxy"),
            (self.files, "machines.copy.result.item_files"),
        ]
        .into_iter()
        .filter(|(travelled, _)| *travelled)
        .map(|(_, key)| dbflux_i18n::t!(key))
        .collect();
        if items.is_empty() {
            return None;
        }
        Some(dbflux_i18n::t!(
            "machines.copy.result.copied_with_secrets",
            machine = machine,
            items = items.join(", ")
        ))
    }
}
