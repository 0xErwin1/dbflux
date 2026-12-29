//! The auth profile a copy carries: only AWS SSO, written without credentials
//! into the AWS config of the daemon's user ([`dbflux_aws::place_sso_profile`]),
//! and bound to the copied connection under the daemon's own id and name.

use dbflux_ipc::daemon_socket::{CarriedAuthProfile, error_code};
use dbflux_mcp_server::state::ServerState;
use uuid::Uuid;

use super::copy::NormalizedCopy;

/// The copy frame's auth profile, and whether the connection may send one.
#[derive(Debug, Default)]
pub(super) struct AuthFrame {
    pub(super) profile: Option<Box<CarriedAuthProfile>>,
    #[cfg_attr(
        not(feature = "aws"),
        expect(dead_code, reason = "a build without AWS refuses every auth profile")
    )]
    pub(super) declared: bool,
}

/// Held while the AWS config changes and until the profile naming the change
/// is saved or the change is taken back.
///
/// Lock order: whoever also needs the profile registry takes this gate first.
pub(super) async fn config_gate() -> ConfigGate {
    static CONFIG_GATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    CONFIG_GATE.lock().await
}

pub(super) type ConfigGate = tokio::sync::MutexGuard<'static, ()>;

/// What happened to the carried auth profile.
#[derive(Debug)]
pub(super) struct PlacedAuth {
    pub(super) name: String,
    pub(super) added: bool,
    #[cfg(feature = "aws")]
    undo: Option<dbflux_aws::ConfigUndo>,
    /// Held until the copy is committed or taken back, so no other copy reuses
    /// a section that may still be removed.
    #[cfg(feature = "aws")]
    _gate: tokio::sync::MutexGuard<'static, ()>,
}

impl PlacedAuth {
    pub(super) fn audited(&self) -> (&str, bool) {
        (&self.name, self.added)
    }
}

#[cfg(feature = "aws")]
mod placing {
    use super::*;
    use dbflux_core::{AccessKind, ConnectionProfile, FormFieldKind, ValueRef};

    /// A carried auth profile that was read and can be written.
    pub(in super::super) struct AuthPlacement {
        desktop_id: Uuid,
        desktop_name: String,
        /// The fields as the desktop sent them.
        sent: std::collections::BTreeMap<String, String>,
        spec: dbflux_aws::SsoProfileSpec,
    }

    impl AuthFrame {
        pub(in super::super) fn read(
            self,
        ) -> Result<Option<AuthPlacement>, (&'static str, String)> {
            let Some(carried) = self.profile else {
                return Ok(None);
            };
            if !self.declared {
                return Err((
                    error_code::NOT_SUPPORTED,
                    "this connection did not declare the copy_auth_profile capability in its \
                     hello, so the daemon does not take auth profiles on it"
                        .to_string(),
                ));
            }
            if carried.provider_id != "aws-sso" {
                return Err((
                    error_code::FORBIDDEN_REFERENCE,
                    "the profile uses an auth profile that is not AWS SSO, which is a reference \
                     to another profile the daemon does not have; configure authentication on \
                     the daemon"
                        .to_string(),
                ));
            }
            let spec = dbflux_aws::SsoProfileSpec::from_fields(&carried.name, &carried.fields)
                .map_err(|reason| (error_code::INVALID_PROFILE, reason))?;
            Ok(Some(AuthPlacement {
                desktop_id: carried.id,
                desktop_name: carried.name,
                sent: carried.fields,
                spec,
            }))
        }
    }

    impl AuthPlacement {
        pub(in super::super) fn desktop_id(&self) -> Uuid {
            self.desktop_id
        }

        pub(in super::super) fn desktop_name(&self) -> &str {
            &self.desktop_name
        }

        /// Refuses, before anything is written, a connection one of whose
        /// settings names another AWS profile than the one it carries.
        pub(in super::super) fn check_settings(
            &self,
            state: &ServerState,
            copy: &NormalizedCopy,
        ) -> Result<(), String> {
            self.carried(copy)
                .bind(state, &mut copy.profile.clone(), self.spec.name())
        }

        fn carried(&self, copy: &NormalizedCopy) -> Carried {
            Carried {
                name: self.desktop_name.clone(),
                id: self.desktop_id.to_string(),
                blank_entries: copy
                    .store_entries
                    .iter()
                    .filter(|entry| entry.value.expose().trim().is_empty())
                    .map(|entry| entry.name.clone())
                    .collect(),
            }
        }

        /// [`Self::place`] for a test, which writes nothing: points the
        /// connection at an auth profile the machine already lists with these
        /// values, and refuses when there is none.
        pub(in super::super) async fn use_listed(
            &self,
            state: &ServerState,
            copy: &mut NormalizedCopy,
        ) -> Result<(), String> {
            state.refresh_reflected_auth_profiles().await;
            let listed = {
                let manager = state.auth_profile_manager.read().await;
                let mut same: Vec<_> = manager
                    .items
                    .iter()
                    .filter(|auth| {
                        auth.enabled
                            && auth.provider_id == "aws-sso"
                            && self.sent.iter().all(|(field, value)| {
                                value.trim().is_empty()
                                    || auth.fields.get(field).map(|held| held.trim())
                                        == Some(value.trim())
                            })
                    })
                    .collect();
                same.sort_by_key(|auth| auth.name != self.desktop_name);
                same.first().map(|auth| (auth.id, auth.name.clone()))
            };
            let Some((id, name)) = listed else {
                return Err(format!(
                    "this server does not have the auth profile '{}' yet, and a test writes \
                     nothing to its AWS config; save the connection, which adds it, then test it",
                    self.desktop_name
                ));
            };
            let carried = self.carried(copy);
            point_at(&mut copy.profile, id);
            carried.bind(state, &mut copy.profile, &name)
        }

        /// Puts the profile in the AWS config and points the connection at it.
        pub(in super::super) async fn place(
            self,
            gate: ConfigGate,
            state: &ServerState,
            copy: &mut NormalizedCopy,
        ) -> Result<PlacedAuth, String> {
            let carried = self.carried(copy);
            let connection = &mut copy.profile;
            let spec = self.spec;
            let placed = tokio::task::spawn_blocking(move || dbflux_aws::place_sso_profile(&spec))
                .await
                .map_err(|error| error.to_string())??;
            let placed_auth = PlacedAuth {
                name: placed.name,
                added: placed.undo.is_some(),
                undo: placed.undo,
                _gate: gate,
            };
            point_at(connection, placed.profile_id);
            if let Err(reason) = carried.bind(state, connection, &placed_auth.name) {
                let cleanup = placed_auth.undo().await;
                return Err(super::super::profile_copy::copy_failure_message(
                    &reason,
                    &cleanup,
                    &connection.id.to_string(),
                ));
            }
            Ok(placed_auth)
        }
    }

    fn point_at(connection: &mut ConnectionProfile, auth_profile: Uuid) {
        connection.auth_profile_id = Some(auth_profile);
        if let Some(AccessKind::Managed { params, .. }) = &mut connection.access_kind {
            params.insert("auth_profile_id".to_string(), auth_profile.to_string());
        }
    }

    /// The URI option a driver reads an AWS profile name from.
    const URI_PROFILE_OPTION: &str = "awsProfile";

    /// How the desktop names the profile it carries.
    struct Carried {
        name: String,
        id: String,
        /// The copied store entries that hold nothing but spaces, which a
        /// driver reads as absent.
        blank_entries: Vec<String>,
    }

    impl Carried {
        /// What a value reference gives its field: its value when it is a
        /// literal or blank, and otherwise a stand-in for a value.
        fn referenced(&self, field: &str, value_ref: &ValueRef) -> String {
            match value_ref {
                ValueRef::Literal { value } => value.clone(),
                _ if self.blank_entries.iter().any(|entry| entry == field) => String::new(),
                _ => field.to_string(),
            }
        }

        /// Exact case: the AWS SDK tells `dev` and `DEV` apart.
        fn is_named_by(&self, value: &str) -> bool {
            let value = value.trim();
            value.is_empty() || value == self.name || value == self.id
        }

        /// Makes every driver setting that names an AWS profile hold `name`:
        /// the fields the driver's form declares for picking one, and the URI
        /// option of a driver that reads one there.
        fn bind(
            &self,
            state: &ServerState,
            connection: &mut ConnectionProfile,
            name: &str,
        ) -> Result<(), String> {
            let Some(driver) = state.driver_registry.get(&connection.driver_id()) else {
                return Ok(());
            };
            let another = |setting: &str| {
                format!(
                    "{setting} names another AWS profile than the connection's auth profile; \
                     make them agree on the desktop and copy the connection again"
                )
            };
            let unwritable = |error: serde_json::Error| {
                format!("the copied connection could not be rebound to the auth profile: {error}")
            };
            // What the driver reads at connect: its config, and the settings
            // it declares. Any other stored setting signs nothing in.
            let mut values = driver.extract_profile_values(connection);
            // What the connect path will patch over the config.
            values.extend(
                connection
                    .value_refs
                    .iter()
                    .map(|(field, value_ref)| (field.clone(), self.referenced(field, value_ref))),
            );
            let has_secret = connection
                .value_refs
                .get("password")
                .is_some_and(|value_ref| !self.referenced("password", value_ref).trim().is_empty());

            let mut config = serde_json::to_value(&connection.config).map_err(unwritable)?;
            let Some((variant, body)) = config
                .as_object_mut()
                .and_then(|object| object.iter_mut().next())
            else {
                return Ok(());
            };
            let body = match variant.as_str() {
                "External" => body.get_mut("values"),
                _ => Some(body),
            };
            let Some(settings) = body.and_then(serde_json::Value::as_object_mut) else {
                return Ok(());
            };

            let pickers = driver
                .form_definition()
                .tabs
                .iter()
                .flat_map(|tab| &tab.sections)
                .flat_map(|section| &section.fields)
                .filter(|field| matches!(field.kind, FormFieldKind::AuthProfileRef { .. }));
            for field in pickers {
                if connection.value_refs.contains_key(&field.id) {
                    return Err(format!(
                        "a value reference or secret named '{}' would replace the connection's \
                         auth profile when it connects; remove it on the desktop and copy the \
                         connection again",
                        field.id
                    ));
                }
                let found = settings.get(&field.id).and_then(serde_json::Value::as_str);
                if found.is_some_and(|found| !self.is_named_by(found)) {
                    return Err(another(&format!("the driver setting '{}'", field.id)));
                }
                // A driver that refuses a profile beside what the connection
                // already signs with (its own access key) keeps that.
                if found.is_none_or(|found| found.trim().is_empty()) {
                    let mut filled = values.clone();
                    filled.insert(field.id.clone(), name.to_string());
                    if driver.build_config(&values).is_ok() && driver.build_config(&filled).is_err()
                    {
                        // Without its secret the driver would sign in with
                        // the daemon's default credentials.
                        if !has_secret {
                            return Err(
                                "the connection has its own access key and no secret for it, so \
                                 it would not sign in with its auth profile; save the secret on \
                                 the desktop or remove the access key, and copy the connection \
                                 again"
                                    .to_string(),
                            );
                        }
                        continue;
                    }
                }
                settings.insert(field.id.clone(), name.into());
            }

            let reads_uri_option = values.get("use_uri").is_some_and(|value| value == "true")
                && driver
                    .uri_only_options(&values)
                    .contains(&URI_PROFILE_OPTION);
            if reads_uri_option
                && let Some(uri) = settings.get("uri").and_then(serde_json::Value::as_str)
            {
                let bound = self
                    .bind_uri_option(uri, name)
                    .ok_or_else(|| another(&format!("the URI option '{URI_PROFILE_OPTION}'")))?;
                settings.insert("uri".to_string(), bound.into());
            }

            connection.config = serde_json::from_value(config).map_err(unwritable)?;
            Ok(())
        }

        /// `None` when an occurrence of the option names another profile.
        /// Every other option keeps its spelling.
        fn bind_uri_option(&self, uri: &str, name: &str) -> Option<String> {
            let Some((base, query)) = uri.split_once('?') else {
                return Some(uri.to_string());
            };
            let (query, fragment) = query.split_at(query.find('#').unwrap_or(query.len()));
            let options = query
                .split('&')
                .map(|option| {
                    let (key, value) = option.split_once('=').unwrap_or((option, ""));
                    if !percent_decoded(key).eq_ignore_ascii_case(URI_PROFILE_OPTION) {
                        return Some(option.to_string());
                    }
                    self.is_named_by(&percent_decoded(value))
                        .then(|| format!("{key}={}", percent_encoded(name)))
                })
                .collect::<Option<Vec<_>>>()?;
            Some(format!("{base}?{}{fragment}", options.join("&")))
        }
    }

    /// Decodes a URI query component the way form encoding reads it.
    fn percent_decoded(component: &str) -> String {
        let mut bytes = component.bytes();
        let mut decoded = Vec::with_capacity(component.len());
        while let Some(byte) = bytes.next() {
            match byte {
                b'+' => decoded.push(b' '),
                b'%' => {
                    let mut rest = bytes.clone();
                    let digit = |byte: Option<u8>| (byte? as char).to_digit(16);
                    match (digit(rest.next()), digit(rest.next())) {
                        (Some(high), Some(low)) => {
                            decoded.push((high * 16 + low) as u8);
                            bytes = rest;
                        }
                        _ => decoded.push(byte),
                    }
                }
                _ => decoded.push(byte),
            }
        }
        String::from_utf8_lossy(&decoded).into_owned()
    }

    fn percent_encoded(value: &str) -> String {
        value
            .bytes()
            .map(|byte| {
                if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
                    char::from(byte).to_string()
                } else {
                    format!("%{byte:02X}")
                }
            })
            .collect()
    }

    impl PlacedAuth {
        /// Takes the write back; returns what could not be.
        pub(in super::super) async fn undo(self) -> Vec<String> {
            let Some(undo) = self.undo else {
                return Vec::new();
            };
            let failure = match tokio::task::spawn_blocking(move || undo.undo()).await {
                Ok(Ok(())) => return Vec::new(),
                Ok(Err(error)) => error.to_string(),
                Err(error) => error.to_string(),
            };
            vec![format!("the AWS config section: {failure}")]
        }
    }
}

#[cfg(feature = "aws")]
pub(super) use placing::AuthPlacement;

#[cfg(not(feature = "aws"))]
pub(super) use unsupported::AuthPlacement;

/// A daemon built without AWS refuses every carried auth profile.
#[cfg(not(feature = "aws"))]
mod unsupported {
    use super::*;

    pub(in super::super) enum AuthPlacement {}

    impl AuthFrame {
        pub(in super::super) fn read(
            self,
        ) -> Result<Option<AuthPlacement>, (&'static str, String)> {
            match self.profile {
                None => Ok(None),
                Some(_) => Err((
                    error_code::NOT_SUPPORTED,
                    "this daemon was built without AWS support, so it takes no auth profile"
                        .to_string(),
                )),
            }
        }
    }

    impl AuthPlacement {
        pub(in super::super) fn desktop_id(&self) -> Uuid {
            match *self {}
        }

        pub(in super::super) fn desktop_name(&self) -> &str {
            match *self {}
        }

        pub(in super::super) fn check_settings(
            &self,
            _state: &ServerState,
            _copy: &NormalizedCopy,
        ) -> Result<(), String> {
            match *self {}
        }

        pub(in super::super) async fn use_listed(
            &self,
            _state: &ServerState,
            _copy: &mut NormalizedCopy,
        ) -> Result<(), String> {
            match *self {}
        }

        pub(in super::super) async fn place(
            self,
            _gate: ConfigGate,
            _state: &ServerState,
            _copy: &mut NormalizedCopy,
        ) -> Result<PlacedAuth, String> {
            match self {}
        }
    }

    impl PlacedAuth {
        pub(in super::super) async fn undo(self) -> Vec<String> {
            Vec::new()
        }
    }
}
