//! What the success toast says about the copy, worded from what travelled.

use dbflux_machine_link::CopyPreview;

/// The credentials that went into the machine's store with the copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Travelled {
    pub(crate) password: bool,
    pub(crate) tunnel: bool,
    pub(crate) proxy: bool,
    pub(crate) files: bool,
}

impl Travelled {
    pub(super) fn of(preview: &CopyPreview) -> Self {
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
        }
    }

    /// The toast body: what is now in the machine's store, when anything
    /// travelled, and that hooks and Lua stayed.
    pub(super) fn body(&self, machine: &str) -> String {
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
            return dbflux_i18n::t!("machines.copy.result.copied_plain");
        }
        dbflux_i18n::t!(
            "machines.copy.result.copied_with_secrets",
            machine = machine,
            items = items.join(", ")
        )
    }
}
