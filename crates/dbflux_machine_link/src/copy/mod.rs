//! Copying a local connection to a linked machine (03): what the preview
//! says travels, what stays, and what blocks the copy, then the request that
//! sends it and the reading of the machine's answer.
//!
//! The preview is built from the profile and what it references, never from
//! a secret value: the values are resolved only when the copy is sent
//! ([`build_copy_op`]). The machine checks the copy again when it arrives and
//! refuses it with a reason if something changed, so the preview names what
//! the desktop can know and the answer ([`CopyOutcome`]) carries what only
//! the machine can: its driver set, its store, its audit.
//!
//! The rules mirror the daemon's own (`dbflux_server`'s copy normalization),
//! stated over generic profile data. Nothing here knows a driver by name.

use dbflux_core::{
    AccessKind, AuthProfile, CarriedFileKind, ConnectionProfile, HookKind, ProxyAuth, ProxyProfile,
    SSM_PROVIDER, SshTunnelProfile, ValueRef, ssl_mode_id_verifies_server_identity,
};
use dbflux_ipc::daemon_socket::{
    CarriedAuthProfile, OperatorCapability, OperatorOp, OperatorReply, OperatorSecret,
    ProfileUpdate, SecretValue, error_code,
};

use crate::client::ClientError;
use crate::supervisor::LinkError;

mod files;
mod form;

pub use form::{FormBuildError, KeptOnMachine, build_form_settings};

pub use files::{
    CarriedFileRef, FileProblem, FileProblemEntry, read_carried_file, read_carried_files,
};

/// The store entry names the daemon reads a copy's secrets under.
const PASSWORD_FIELD: &str = "password";
const SSH_SECRET_FIELD: &str = "ssh_secret";
const PROXY_SECRET_FIELD: &str = "proxy_secret";

/// How many hooks and Lua scripts a profile has. They never cross the link.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HookCounts {
    /// Every hook of the profile, Lua ones included.
    pub hooks: usize,
    pub lua: usize,
}

/// Counts the hooks a profile defines inline and the global ones it binds;
/// `is_lua_binding` says whether a bound hook is a Lua script.
pub fn count_hooks(
    profile: &ConnectionProfile,
    is_lua_binding: impl Fn(&str) -> bool,
) -> HookCounts {
    let mut counts = HookCounts::default();
    if let Some(hooks) = &profile.hooks {
        for hook in hooks
            .pre_connect
            .iter()
            .chain(&hooks.post_connect)
            .chain(&hooks.pre_disconnect)
            .chain(&hooks.post_disconnect)
        {
            counts.hooks += 1;
            if matches!(hook.kind, HookKind::Lua { .. }) {
                counts.lua += 1;
            }
        }
    }
    if let Some(bindings) = &profile.hook_bindings {
        for binding in bindings
            .pre_connect
            .iter()
            .chain(&bindings.post_connect)
            .chain(&bindings.pre_disconnect)
            .chain(&bindings.post_disconnect)
        {
            counts.hooks += 1;
            if is_lua_binding(binding) {
                counts.lua += 1;
            }
        }
    }
    counts
}

/// Everything the desktop knows about the connection to copy.
#[derive(Debug, Clone)]
pub struct CopySource {
    pub profile: ConnectionProfile,
    /// The driver's name, as the preview shows it.
    pub driver_label: String,
    /// The name of the auth profile the connection references, when it does.
    pub auth_profile_name: Option<String>,
    /// The saved SSH tunnel profile the connection references.
    pub ssh_tunnel: Option<SshTunnelProfile>,
    /// The saved proxy profile the connection references.
    pub proxy: Option<ProxyProfile>,
    pub hooks: HookCounts,
    /// Whether a password is stored for the connection.
    pub has_password: bool,
    /// Whether a password or passphrase is stored for the saved tunnel.
    pub has_tunnel_secret: bool,
    /// Whether a password is stored for the saved proxy.
    pub has_proxy_secret: bool,
    /// The fingerprint this computer has recorded for the tunnel's bastion.
    pub recorded_bastion_key: Option<String>,
    /// Files the connection names that could not be read; each blocks the
    /// copy, because a path of this computer means nothing on the machine.
    pub file_problems: Vec<FileProblemEntry>,
    /// Files the machine has its own copy of, each with its absolute path
    /// there: that path is sent in place of this computer's, and nothing is
    /// read here. The machine accepts it only when it can trust the file.
    pub server_local_files: Vec<CarriedFileRef>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileLine {
    pub name: String,
    pub driver_label: String,
}

/// The TLS mode the connection sets, and whether it verifies the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsLine {
    pub mode: String,
    pub verified: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TunnelLine {
    pub name: String,
    /// `host:port`.
    pub endpoint: String,
    /// Whether a password or passphrase goes into the machine's store.
    pub has_secret: bool,
}

/// One file whose content goes into the machine's store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileLine {
    pub kind: CarriedFileKind,
    /// Where it is on this computer.
    pub path: String,
    /// Where the machine has its own copy, when the file is not sent.
    pub server_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyLine {
    pub name: String,
    /// Whether credentials go into the machine's store.
    pub has_credentials: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BastionLine {
    /// The fingerprint this computer verified; the machine pins it.
    Pinned { fingerprint: String },
    /// This computer has no recorded key for the bastion, so nothing is
    /// pinned and the machine connects only if it already trusts the host.
    NotRecorded,
}

/// What a reference reads from, which decides why the machine cannot have it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReferenceKind {
    EnvironmentVariable,
    DotenvFile,
    File,
    SecretProvider,
    ParameterProvider,
    AuthProfile,
    ManagedAccess,
    SshConfigAlias,
    /// The saved proxy has a login and its scheme is `http` or `socks5`: the
    /// password would cross the hop to the proxy in clear.
    ClearProxyLogin,
    /// A file the connection names cannot be read here.
    UnreadableFile,
    /// A file the connection names is larger than the machine keeps.
    FileTooLarge,
    /// A file the connection names is not PEM text.
    FileNotPem,
}

/// One value that cannot cross the link, with where it reads from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub kind: ReferenceKind,
    /// The field it belongs to, as the preview names it.
    pub field: String,
    /// The main thing it reads from: a variable name, a path, a provider, a
    /// host, an alias, a profile name.
    pub subject: String,
    /// The second thing, when there is one: a key, a locator, a name.
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyPreview {
    pub profile: ProfileLine,
    /// The files whose content goes into the machine's store, in the order
    /// the preview lists them.
    pub files: Vec<FileLine>,
    pub tls: Option<TlsLine>,
    pub password: bool,
    /// Whether the connection reaches its database through an SSM tunnel.
    pub ssm: bool,
    pub tunnel: Option<TunnelLine>,
    pub proxy: Option<ProxyLine>,
    pub bastion: Option<BastionLine>,
    pub hooks: usize,
    pub lua: usize,
    pub refusals: Vec<Refusal>,
    /// The loopback address the connection names without a tunnel: once
    /// copied it means the machine itself.
    pub loopback_host: Option<String>,
}

impl CopyPreview {
    pub fn can_copy(&self) -> bool {
        self.refusals.is_empty()
            && self
                .files
                .iter()
                .all(|file| file.server_path.as_deref().is_none_or(is_machine_path))
    }
}

/// The part of an auth profile a copy can carry: an AWS SSO profile's
/// settings, never a credential. `None` for any other provider, which the
/// preview refuses.
pub fn carried_auth_profile(profile: &AuthProfile) -> Option<CarriedAuthProfile> {
    /// What names the profile on this computer only.
    const LOCAL_FIELDS: [&str; 3] = ["profile_name", "sso_session_ref", "sso_session_ref_name"];

    if profile.provider_id != "aws-sso" {
        return None;
    }
    let name = profile.fields.get("profile_name").unwrap_or(&profile.name);
    Some(CarriedAuthProfile {
        id: profile.id,
        name: name.clone(),
        provider_id: profile.provider_id.clone(),
        // Anything else goes as it is, for the machine to refuse by name
        // instead of writing a profile that means something else.
        fields: profile
            .fields
            .iter()
            .filter(|(field, value)| {
                !LOCAL_FIELDS.contains(&field.as_str()) && !value.trim().is_empty()
            })
            .map(|(field, value)| (field.clone(), value.clone()))
            .collect(),
    })
}

fn is_loopback(host: &str) -> bool {
    host == "127.0.0.1" || host == "::1" || host.eq_ignore_ascii_case("localhost")
}

impl CopySource {
    /// [`Self::preview`] when the connection's auth profile travels with it.
    pub fn preview_with_auth_profile(&self, auth: &CarriedAuthProfile) -> CopyPreview {
        let mut preview = self.preview();
        if self.profile.selected_auth_profile_id() == Some(auth.id) {
            // The refusal of the profile reference itself; a value ref into
            // an auth profile names its own field and stays.
            preview.refusals.retain(|refusal| {
                refusal.kind != ReferenceKind::AuthProfile || refusal.field != "auth"
            });
        }
        preview
    }

    pub fn preview(&self) -> CopyPreview {
        let profile = &self.profile;
        let tunnel = self.ssh_tunnel.as_ref().map(|saved| TunnelLine {
            name: saved.name.clone(),
            endpoint: format!("{}:{}", saved.config.host, saved.config.port),
            has_secret: self.has_tunnel_secret,
        });
        let inline_tunnel = profile.config.ssh_tunnel();
        let bastion = self
            .ssh_tunnel
            .as_ref()
            .map(|saved| &saved.config)
            .or(inline_tunnel)
            .map(|_| match &self.recorded_bastion_key {
                Some(fingerprint) => BastionLine::Pinned {
                    fingerprint: fingerprint.clone(),
                },
                None => BastionLine::NotRecorded,
            });

        CopyPreview {
            files: self
                .named_files()
                .map(|file| FileLine {
                    server_path: self.machine_path(file.kind).map(str::to_string),
                    kind: file.kind,
                    path: file.path,
                })
                .collect(),
            profile: ProfileLine {
                name: profile.name.clone(),
                driver_label: self.driver_label.clone(),
            },
            tls: profile.config.ssl_mode_id().map(|mode| TlsLine {
                mode: mode.to_string(),
                verified: ssl_mode_id_verifies_server_identity(mode),
            }),
            password: self.has_password,
            ssm: self.travels_through_ssm(),
            tunnel,
            proxy: self.proxy.as_ref().map(|saved| ProxyLine {
                name: saved.name.clone(),
                has_credentials: matches!(saved.auth, ProxyAuth::Basic { .. })
                    && self.has_proxy_secret,
            }),
            bastion,
            hooks: self.hooks.hooks,
            lua: self.hooks.lua,
            refusals: self.refusals(),
            loopback_host: self.loopback_host(),
        }
    }

    fn refusals(&self) -> Vec<Refusal> {
        let profile = &self.profile;
        let mut found = Vec::new();

        let mut references: Vec<_> = profile.value_refs.iter().collect();
        references.sort_by(|left, right| left.0.cmp(right.0));
        for (field, reference) in references {
            if let Some(refusal) = refusal_of_reference(field, reference) {
                found.push(refusal);
            }
        }

        if let Some(auth) = profile.selected_auth_profile_id() {
            found.push(Refusal {
                kind: ReferenceKind::AuthProfile,
                field: "auth".to_string(),
                subject: self
                    .auth_profile_name
                    .clone()
                    .unwrap_or_else(|| auth.to_string()),
                detail: None,
            });
        }
        if matches!(profile.access_kind, Some(AccessKind::Managed { .. }))
            && !self.travels_through_ssm()
        {
            found.push(Refusal {
                kind: ReferenceKind::ManagedAccess,
                field: "connection".to_string(),
                subject: String::new(),
                detail: None,
            });
        }

        if let Some(saved) = &self.proxy
            && saved.clear_login_refusal().is_some()
        {
            found.push(Refusal {
                kind: ReferenceKind::ClearProxyLogin,
                field: "proxy".to_string(),
                subject: saved.name.clone(),
                detail: Some(saved.kind.label().to_string()),
            });
        }

        let alias = self
            .ssh_tunnel
            .as_ref()
            .map(|saved| &saved.config)
            .or(profile.config.ssh_tunnel())
            .and_then(|tunnel| tunnel.ssh_config_host.clone());
        if let Some(alias) = alias {
            found.push(Refusal {
                kind: ReferenceKind::SshConfigAlias,
                field: "ssh tunnel".to_string(),
                subject: alias,
                detail: None,
            });
        }

        for entry in self
            .file_problems
            .iter()
            .filter(|entry| self.machine_path(entry.kind).is_none())
        {
            let (kind, detail) = match &entry.problem {
                FileProblem::Unreadable { reason } => {
                    (ReferenceKind::UnreadableFile, Some(reason.clone()))
                }
                FileProblem::TooLarge { bytes } => {
                    (ReferenceKind::FileTooLarge, Some(bytes.to_string()))
                }
                FileProblem::NotPem => (ReferenceKind::FileNotPem, None),
            };
            found.push(Refusal {
                kind,
                field: field_of(entry.kind).to_string(),
                subject: entry.path.clone(),
                detail,
            });
        }
        found
    }

    /// Whether the connection has SSM access the machine can open: it needs
    /// the auth profile the tunnel signs in with.
    fn travels_through_ssm(&self) -> bool {
        matches!(
            &self.profile.access_kind,
            Some(AccessKind::Managed { provider, .. }) if provider == SSM_PROVIDER
        ) && self.profile.selected_auth_profile_id().is_some()
    }

    /// The loopback host the connection dials directly. Behind a tunnel it is
    /// the bastion's own, which is what the profile already means.
    fn loopback_host(&self) -> Option<String> {
        if self.ssh_tunnel.is_some() || self.profile.config.ssh_tunnel().is_some() {
            return None;
        }
        self.profile
            .config
            .single_dial_host()
            .filter(|host| is_loopback(host))
            .map(str::to_string)
    }
}

/// The profile field a file kind is named in, as a refusal shows it.
pub fn field_of(kind: CarriedFileKind) -> &'static str {
    match kind {
        CarriedFileKind::SshPrivateKey => "key_path",
        CarriedFileKind::TlsClientKey => "ssl_client_key_path",
        CarriedFileKind::TlsClientCert => "ssl_client_cert_path",
        CarriedFileKind::TlsRootCa => "ssl_root_cert_path",
        CarriedFileKind::ProxyCa => "ca_certificate_path",
    }
}

fn refusal_of_reference(field: &str, reference: &ValueRef) -> Option<Refusal> {
    let (kind, subject, detail) = match reference {
        ValueRef::Env { key } => (ReferenceKind::EnvironmentVariable, key.clone(), None),
        ValueRef::Dotenv { path, key } => {
            (ReferenceKind::DotenvFile, path.clone(), Some(key.clone()))
        }
        ValueRef::File { path, .. } => (ReferenceKind::File, path.clone(), None),
        ValueRef::Secret {
            provider, locator, ..
        } => (
            ReferenceKind::SecretProvider,
            provider.clone(),
            Some(locator.clone()),
        ),
        ValueRef::Parameter { provider, name, .. } => (
            ReferenceKind::ParameterProvider,
            provider.clone(),
            Some(name.clone()),
        ),
        ValueRef::Auth { field: auth_field } => {
            (ReferenceKind::AuthProfile, auth_field.clone(), None)
        }
        ValueRef::Literal { .. } => return None,
    };
    Some(Refusal {
        kind,
        field: field.to_string(),
        subject,
        detail,
    })
}

/// The values the copy sends into the machine's store, resolved from this
/// computer's keyring when the copy is sent.
#[derive(Debug, Clone, Default)]
pub struct CopySecrets {
    pub password: Option<SecretValue>,
    pub ssh_secret: Option<SecretValue>,
    pub proxy_secret: Option<SecretValue>,
    /// The content of each file the connection names, read when the copy is
    /// prepared.
    pub files: Vec<(CarriedFileKind, SecretValue)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyBuildError {
    /// The preview has refusals; nothing is sent.
    Blocked,
    EmptyName,
    /// A file the connection names has no content to send: the copy was
    /// prepared without reading it.
    FileNotRead(String),
    /// The profile could not be written as JSON.
    Unserializable(String),
}

impl std::fmt::Display for CopyBuildError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Blocked => write!(formatter, "the connection has values that cannot be copied"),
            Self::EmptyName => write!(formatter, "the name on the machine is empty"),
            Self::FileNotRead(field) => write!(
                formatter,
                "the file named by {field} was not read, so its content cannot be sent"
            ),
            Self::Unserializable(reason) => write!(formatter, "{reason}"),
        }
    }
}

impl std::error::Error for CopyBuildError {}

/// The `copy_profile` request for `source` under `name`. The local profile is
/// untouched: the name is applied to the copy that travels, and hooks never
/// travel.
pub fn build_copy_op(
    source: &CopySource,
    name: &str,
    secrets: CopySecrets,
) -> Result<OperatorOp, CopyBuildError> {
    build_op(source, name, secrets, None)
}

/// [`build_copy_op`] for a connection whose auth profile travels with it. A
/// machine without `copy_auth_profile` is never sent it.
pub fn build_copy_op_with_auth_profile(
    source: &CopySource,
    name: &str,
    secrets: CopySecrets,
    auth: CarriedAuthProfile,
) -> Result<OperatorOp, CopyBuildError> {
    build_op(source, name, secrets, Some(auth))
}

fn build_op(
    source: &CopySource,
    name: &str,
    secrets: CopySecrets,
    auth_profile: Option<CarriedAuthProfile>,
) -> Result<OperatorOp, CopyBuildError> {
    let name = name.trim();
    if name.is_empty() {
        return Err(CopyBuildError::EmptyName);
    }
    let preview = match &auth_profile {
        Some(auth) => source.preview_with_auth_profile(auth),
        None => source.preview(),
    };
    if !preview.can_copy() {
        return Err(CopyBuildError::Blocked);
    }

    let settings = compose(source, name, secrets, auth_profile)?;
    Ok(OperatorOp::CopyProfile {
        profile: settings.profile,
        secrets: settings.secrets,
        bastion_host_key: settings.bastion_host_key,
        ssh_tunnel_profile: settings.ssh_tunnel_profile,
        proxy_profile: settings.proxy_profile,
        auth_profile: settings.auth_profile,
    })
}

/// The settings as they travel, for a source whose refusals the caller has
/// judged.
fn compose(
    source: &CopySource,
    name: &str,
    secrets: CopySecrets,
    auth_profile: Option<CarriedAuthProfile>,
) -> Result<ProfileUpdate, CopyBuildError> {
    let mut profile = source.profile.clone();
    profile.name = name.to_string();
    profile.hooks = None;
    profile.hook_bindings = None;
    // The tunnel and the connection sign in with the one profile that travels.
    if let Some(auth) = &auth_profile
        && let Some(AccessKind::Managed { params, .. }) = &mut profile.access_kind
    {
        params.insert("auth_profile_id".to_string(), auth.id.to_string());
        profile.auth_profile_id = Some(auth.id);
    }
    let mut saved_tunnel = source.ssh_tunnel.clone();
    // A file's content travels instead of its path: the path means nothing on
    // the machine, and it is a path of this computer that does not leave it.
    for file in source.carried_files() {
        if !secrets.files.iter().any(|(kind, _)| *kind == file.kind) {
            return Err(CopyBuildError::FileNotRead(field_of(file.kind).to_string()));
        }
        match (&mut saved_tunnel, file.kind) {
            (Some(saved), CarriedFileKind::SshPrivateKey) => {
                saved.config.clear_private_key_path();
            }
            _ => {
                profile.config.set_carried_file_path(file.kind, None);
            }
        }
    }
    for file in source.named_files() {
        let Some(machine_path) = source.machine_path(file.kind) else {
            continue;
        };
        let machine_path = machine_path.trim().to_string();
        match (&mut saved_tunnel, file.kind) {
            (Some(saved), CarriedFileKind::SshPrivateKey) => {
                saved.config.set_private_key_path(Some(machine_path.into()));
            }
            _ => {
                profile
                    .config
                    .set_carried_file_path(file.kind, Some(machine_path));
            }
        }
    }
    let profile = serde_json::to_value(&profile)
        .map_err(|error| CopyBuildError::Unserializable(error.to_string()))?;
    let ssh_tunnel_profile = saved_tunnel
        .as_ref()
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| CopyBuildError::Unserializable(error.to_string()))?;
    let proxy_profile = carried_proxy(source)
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| CopyBuildError::Unserializable(error.to_string()))?;

    let entries = secret_entries(source, secrets);

    let has_tunnel = source.ssh_tunnel.is_some() || source.profile.config.ssh_tunnel().is_some();
    Ok(ProfileUpdate {
        profile,
        secrets: entries,
        cleared: Vec::new(),
        bastion_host_key: has_tunnel
            .then(|| source.recorded_bastion_key.clone())
            .flatten(),
        ssh_tunnel_profile,
        proxy_profile,
        auth_profile: auth_profile.map(Box::new),
    })
}

/// The values that go into the machine's store: the connection's secrets and
/// the content of the files it names.
fn secret_entries(source: &CopySource, secrets: CopySecrets) -> Vec<OperatorSecret> {
    let mut entries = Vec::new();
    let mut push = |wanted: bool, field: &str, value: Option<SecretValue>| {
        if let (true, Some(value)) = (wanted, value) {
            entries.push(OperatorSecret {
                field: field.to_string(),
                value,
            });
        }
    };
    push(source.has_password, PASSWORD_FIELD, secrets.password);
    push(
        source.ssh_tunnel.is_some() && source.has_tunnel_secret,
        SSH_SECRET_FIELD,
        secrets.ssh_secret,
    );
    push(
        source.proxy.is_some() && source.has_proxy_secret,
        PROXY_SECRET_FIELD,
        secrets.proxy_secret,
    );

    // Content read before the file was switched to the machine's own stays
    // here.
    let sent_files = secrets
        .files
        .into_iter()
        .filter(|(kind, _)| source.machine_path(*kind).is_none());
    for (kind, content) in sent_files {
        entries.push(OperatorSecret {
            field: kind.secret_name().to_string(),
            value: content,
        });
    }

    entries
}

/// The saved proxy as it travels. The desktop's CA path never leaves it: only
/// the machine's own file is named, and only where the desktop names one.
fn carried_proxy(source: &CopySource) -> Option<ProxyProfile> {
    let mut carried = source.proxy.clone()?;
    carried.ca_certificate_path = carried
        .ca_certificate_file()
        .and_then(|_| source.machine_path(CarriedFileKind::ProxyCa))
        .map(|path| path.trim().to_string());
    Some(carried)
}

/// Whether `path` can name a file on a machine. Machines run Linux, so this
/// does not depend on what this computer calls an absolute path.
pub fn is_machine_path(path: &str) -> bool {
    path.trim().starts_with('/')
}

/// The code of a [`CopyOutcome::Refused`] for a copy that never left this
/// computer; any other code is the machine's.
pub const LINK_FAILURE: &str = "link";

/// What the machine said to a copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyOutcome {
    /// The copy is in place. `warning` is set when it may not survive a
    /// crash.
    Copied {
        profile_id: String,
        warning: Option<String>,
        /// What happened to the auth profile, when one was carried.
        auth_profile: Option<CopiedAuthProfile>,
    },
    /// The store is locked; nothing was sent.
    SecretsLocked,
    /// The machine has no store.
    StoreNotInitialized,
    /// The machine runs a server that does not take a proxy CA; nothing was
    /// sent.
    ProxyCaUnsupported,
    /// The machine cannot serve this connection's driver.
    DriverUnavailable { message: String },
    /// The machine could not write the audit row, so it undid the copy.
    AuditUnavailable { message: String },
    /// The copy was sent and no reply came back: the machine may have it.
    Unanswered { message: String },
    /// Any other refusal, with the machine's own code and words.
    Refused {
        code: String,
        message: String,
        /// The file the machine refused, when it named one.
        file_kind: Option<CarriedFileKind>,
    },
}

/// The auth profile the copied connection is bound to on the machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopiedAuthProfile {
    pub name: String,
    /// `false` when the machine already had an identical one.
    pub added: bool,
}

/// What a copy that got no reply says.
pub fn interpret_copy_failure(error: &LinkError) -> CopyOutcome {
    match error {
        LinkError::Client(ClientError::CapabilityUnavailable {
            capability: OperatorCapability::ProxyCa,
        }) => CopyOutcome::ProxyCaUnsupported,
        // A failed write may still have delivered the whole request.
        LinkError::Client(
            ClientError::Closed(_) | ClientError::RequestTimeout { .. } | ClientError::Io(_),
        ) => CopyOutcome::Unanswered {
            message: error.to_string(),
        },
        _ => CopyOutcome::Refused {
            code: LINK_FAILURE.to_string(),
            message: error.to_string(),
            file_kind: None,
        },
    }
}

pub fn interpret_copy_reply(reply: &OperatorReply) -> CopyOutcome {
    match reply {
        OperatorReply::ProfileCopied {
            profile_id,
            warning,
        } => CopyOutcome::Copied {
            profile_id: profile_id.clone(),
            warning: warning.clone(),
            auth_profile: None,
        },
        OperatorReply::ProfileCopiedWithAuth {
            profile_id,
            warning,
            auth_profile_name,
            auth_profile_added,
        } => CopyOutcome::Copied {
            profile_id: profile_id.clone(),
            warning: warning.clone(),
            auth_profile: Some(CopiedAuthProfile {
                name: auth_profile_name.clone(),
                added: *auth_profile_added,
            }),
        },
        OperatorReply::Error {
            code,
            message,
            file_kind,
            ..
        } => match code.as_str() {
            error_code::SECRETS_LOCKED => CopyOutcome::SecretsLocked,
            error_code::STORE_NOT_INITIALIZED => CopyOutcome::StoreNotInitialized,
            error_code::DRIVER_UNAVAILABLE => CopyOutcome::DriverUnavailable {
                message: message.clone(),
            },
            error_code::AUDIT_UNAVAILABLE => CopyOutcome::AuditUnavailable {
                message: message.clone(),
            },
            other => CopyOutcome::Refused {
                code: other.to_string(),
                message: message.clone(),
                file_kind: *file_kind,
            },
        },
        _ => CopyOutcome::Refused {
            code: error_code::INTERNAL.to_string(),
            message: "the machine answered with something that is not a copy result".to_string(),
            file_kind: None,
        },
    }
}

#[cfg(test)]
mod tests;
