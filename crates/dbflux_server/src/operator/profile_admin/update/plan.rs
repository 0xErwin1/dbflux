//! What an update amounts to, worked out before anything is written: the new
//! profile under the rules a copy meets, what of the old one stays because the
//! new settings still use it, and what leaves the store.

use std::collections::HashSet;

use dbflux_core::{
    CarriedFileKind, ConnectionProfile, ProfileManager, ProxyAuth, ProxyKind, ProxyProfile,
    SshTunnelConfig, ValueRef,
};
use dbflux_ipc::daemon_socket::{OperatorSecret, ProfileUpdate, error_code};
use uuid::Uuid;

use super::super::proxy_of;
use super::super::read::is_own_entry;
use super::super::slots::{DATABASE_PASSWORD_ENTRY, TUNNEL_PRIVATE_KEY_ENTRY};
use super::super::withheld::{Withholding, differences};
use crate::daemon::egress::HOST_KEY_PIN_SETTING;
use crate::operator::copy::{Kept, NormalizedCopy, StoreEntry, normalize_copy_in};
use crate::operator::copy_auth::{AuthFrame, AuthPlacement};
use crate::operator::inline_access::InlineAccess;
use crate::operator::profile_copy::{InlineFrames, oversized_entry_reason, parse_access};
use crate::operator::{
    ChannelError, ClientFeatures, OperatorServer, PROXY_SECRET_ENTRY, SSH_SECRET_ENTRY,
};

/// An update that passed every check.
pub(super) struct UpdatePlan {
    /// The new profile, what goes into the store, and the proxy row to write.
    pub copy: NormalizedCopy,
    pub auth: Option<AuthPlacement>,
    /// Store entries the new settings no longer use, or that were cleared.
    pub removed: Vec<String>,
    /// The row `copy.proxy` overwrites.
    pub previous_proxy: Option<ProxyProfile>,
    /// The proxy row nothing uses any more.
    pub orphan_proxy: Option<Uuid>,
    /// The names of the settings that change.
    pub fields: Vec<String>,
}

fn invalid(reason: impl Into<String>) -> ChannelError {
    ChannelError::new(error_code::INVALID_PROFILE, reason)
}

/// Whether two tunnels sign in the same way, so a stored secret of one means
/// the same to the other.
fn same_method(old: Option<&SshTunnelConfig>, new: Option<&SshTunnelConfig>) -> bool {
    matches!(
        (old, new),
        (Some(old), Some(new))
            if std::mem::discriminant(&old.auth_method)
                == std::mem::discriminant(&new.auth_method)
    )
}

/// The pin belongs to the bastion it was taken from: it stays while the tunnel
/// leads there and nothing else was sent, and goes when the tunnel does not.
fn keep_host_key_pin(
    old: &ConnectionProfile,
    new: &mut ConnectionProfile,
    tunnel: Option<&SshTunnelConfig>,
    pin_sent: bool,
) {
    let Some(pin) = old
        .connection_settings
        .as_ref()
        .and_then(|settings| settings.get(HOST_KEY_PIN_SETTING))
    else {
        return;
    };
    let same_hop = matches!(
        (old.config.ssh_tunnel(), tunnel),
        (Some(old), Some(new)) if old.host == new.host && old.port == new.port
    );
    if same_hop && !pin_sent {
        new.connection_settings
            .get_or_insert_with(Default::default)
            .entry(HOST_KEY_PIN_SETTING.to_string())
            .or_insert_with(|| pin.clone());
    } else if let Some(settings) = &mut new.connection_settings
        && settings.get(HOST_KEY_PIN_SETTING) == Some(pin)
    {
        settings.remove(HOST_KEY_PIN_SETTING);
    }
}

/// The store entries that belong to a hop the update swaps for another one: a
/// saved tunnel or proxy brings its own, and never gets the old one's.
fn swapped_entries(tunnel_swapped: bool, proxy_swapped: bool) -> HashSet<&'static str> {
    let mut entries = HashSet::new();
    if tunnel_swapped {
        entries.extend([SSH_SECRET_ENTRY, TUNNEL_PRIVATE_KEY_ENTRY]);
    }
    if proxy_swapped {
        entries.extend([PROXY_SECRET_ENTRY, CarriedFileKind::ProxyCa.secret_name()]);
    }
    entries
}

/// What the settings after an update still read from the store.
struct Uses<'a> {
    old: &'a ConnectionProfile,
    new: &'a ConnectionProfile,
    proxy: Option<&'a ProxyProfile>,
    password_generated: bool,
    sent: &'a HashSet<String>,
    swapped: &'a HashSet<&'static str>,
}

impl Uses<'_> {
    fn entry(&self, name: &str) -> bool {
        if let Some(value_ref) = self.new.value_refs.get(name) {
            return is_own_entry(self.new, name, value_ref);
        }
        if self.swapped.contains(name) {
            return false;
        }
        let tunnel = self.new.config.ssh_tunnel();
        match name {
            DATABASE_PASSWORD_ENTRY => !self.password_generated,
            // A key sent without a passphrase must not keep the old one.
            SSH_SECRET_ENTRY => {
                let key_of = |tunnel: Option<&SshTunnelConfig>| {
                    tunnel
                        .and_then(SshTunnelConfig::private_key_path)
                        .map(std::path::Path::to_path_buf)
                };
                same_method(self.old.config.ssh_tunnel(), tunnel)
                    && key_of(self.old.config.ssh_tunnel()) == key_of(tunnel)
                    && !self.sent.contains(TUNNEL_PRIVATE_KEY_ENTRY)
            }
            PROXY_SECRET_ENTRY => self
                .proxy
                .is_some_and(|proxy| matches!(proxy.auth, ProxyAuth::Basic { .. })),
            _ => match CarriedFileKind::from_secret_name(name) {
                Some(CarriedFileKind::ProxyCa) => self.proxy.is_some_and(|proxy| {
                    proxy.kind == ProxyKind::Https && proxy.ca_certificate_path.is_none()
                }),
                Some(kind) => {
                    self.new.config.supports_carried_file(kind)
                        && self.new.config.carried_file_path(kind).is_none()
                }
                None => true,
            },
        }
    }
}

/// What decides which of the old entries stay.
struct Stays<'a> {
    proxy: Option<&'a ProxyProfile>,
    cleared: &'a HashSet<String>,
    swapped: &'a HashSet<&'static str>,
}

/// The settings as they arrived, with what the normalization must not see
/// taken aside.
struct Arrived {
    profile: ConnectionProfile,
    entries: Vec<OperatorSecret>,
    /// References handed back exactly as stored: they stay as they are.
    echoed: Vec<(String, ValueRef)>,
}

impl OperatorServer {
    fn arrived(
        &self,
        old: &ConnectionProfile,
        profile: serde_json::Value,
        mut entries: Vec<OperatorSecret>,
    ) -> Result<Arrived, ChannelError> {
        let mut profile: ConnectionProfile = serde_json::from_value(profile)
            .map_err(|error| invalid(format!("the settings are not a connection: {error}")))?;
        if profile.name.trim().is_empty() {
            return Err(invalid("the connection name is empty"));
        }
        // As the desktop does on save: a password typed into the URI is stored
        // with the other credentials, and what was typed in the field wins.
        if let Some(password) = profile.config.strip_uri_password()
            && !entries
                .iter()
                .any(|entry| entry.field == DATABASE_PASSWORD_ENTRY)
        {
            entries.push(OperatorSecret {
                field: DATABASE_PASSWORD_ENTRY.to_string(),
                value: dbflux_ipc::daemon_socket::SecretValue::new(password),
            });
        }
        let echoed: Vec<(String, ValueRef)> = old
            .value_refs
            .iter()
            .filter(|(field, value_ref)| profile.value_refs.get(*field) == Some(value_ref))
            .map(|(field, value_ref)| (field.clone(), value_ref.clone()))
            .collect();
        for (field, _) in &echoed {
            profile.value_refs.remove(field);
        }
        Ok(Arrived {
            profile,
            entries,
            echoed,
        })
    }

    /// The store entries the connection has now.
    fn held_entries(&self, old: &ConnectionProfile) -> Vec<String> {
        let own = old
            .value_refs
            .iter()
            .filter(|(field, value_ref)| is_own_entry(old, field, value_ref))
            .map(|(field, _)| field.as_str());
        own.chain([SSH_SECRET_ENTRY, PROXY_SECRET_ENTRY])
            .filter(|name| {
                self.store
                    .has_entry(&old.id.to_string(), name)
                    .unwrap_or(false)
            })
            .map(str::to_string)
            .collect()
    }

    pub(super) async fn plan_update(
        &self,
        features: ClientFeatures,
        old: &ConnectionProfile,
        update: ProfileUpdate,
        manager: &ProfileManager,
    ) -> Result<UpdatePlan, ChannelError> {
        let old_proxy = self.saved_proxy(old).await?;
        let cleared: HashSet<String> = update.cleared.into_iter().collect();
        let mut arrived = self.arrived(old, update.profile, update.secrets)?;

        let inline = InlineFrames {
            ssh_tunnel_profile: update.ssh_tunnel_profile,
            proxy_profile: update.proxy_profile,
            declared: true,
            managed_access: features.copy_managed_access,
        };
        let mut access = parse_access(inline).map_err(invalid)?;
        let auth = AuthFrame {
            profile: update.auth_profile,
            declared: features.copy_auth_profile,
        }
        .read()
        .map_err(|(code, reason)| ChannelError::new(code, reason))?;
        self.complete_access(&mut access, old, &arrived.profile, old_proxy.as_ref());
        if let Some(auth) = &auth {
            access.auth_profile = Some(auth.desktop_id());
        }
        let edits_old_proxy =
            access.proxy.as_ref().map(|proxy| proxy.id) == old_proxy.as_ref().map(|row| row.id);

        let tunnel = access
            .ssh_tunnel
            .as_ref()
            .map(|saved| saved.config.clone())
            .or_else(|| arrived.profile.config.ssh_tunnel().cloned());
        let swapped = swapped_entries(access.ssh_tunnel.is_some(), !edits_old_proxy);
        let bastion = update.bastion_host_key.as_deref();
        keep_host_key_pin(
            old,
            &mut arrived.profile,
            tunnel.as_ref(),
            bastion.is_some(),
        );

        let held = self.held_entries(old);
        let method_kept = same_method(old.config.ssh_tunnel(), tunnel.as_ref());
        let kept = Kept {
            profile_id: Some(old.id),
            entries: held
                .iter()
                .filter(|name| {
                    !cleared.contains(*name)
                        && !swapped.contains(name.as_str())
                        && (method_kept || *name != SSH_SECRET_ENTRY)
                })
                .cloned()
                .collect(),
        };
        let mut copy = self.normalized(arrived.profile, arrived.entries, bastion, access, &kept)?;
        if let Some(auth) = &auth {
            auth.check_settings(&self.state, &copy).map_err(invalid)?;
        }
        copy.profile.hooks = old.hooks.clone();
        copy.profile.hook_bindings = old.hook_bindings.clone();
        copy.profile.mcp_governance = old.mcp_governance.clone();
        copy.profile.save_password = old.save_password;

        let proxy_after = copy.proxy.clone();
        let (previous_proxy, orphan_proxy) =
            place_proxy(old, old_proxy, edits_old_proxy, &mut copy, manager);
        for (field, value_ref) in arrived.echoed {
            if !cleared.contains(&field) {
                copy.profile.value_refs.entry(field).or_insert(value_ref);
            }
        }
        let stays = Stays {
            proxy: proxy_after.as_ref(),
            cleared: &cleared,
            swapped: &swapped,
        };
        let removed = self.keep_what_stays(old, &mut copy, held, stays)?;

        let fields = changed_fields(old, &copy)?;
        Ok(UpdatePlan {
            copy,
            auth,
            removed,
            previous_proxy,
            orphan_proxy,
            fields,
        })
    }

    /// The new settings under the rules a copy meets on this machine.
    fn normalized(
        &self,
        profile: ConnectionProfile,
        entries: Vec<OperatorSecret>,
        bastion_host_key: Option<&str>,
        access: InlineAccess,
        kept: &Kept,
    ) -> Result<NormalizedCopy, ChannelError> {
        let mut copy = normalize_copy_in(
            self.egress_mode,
            profile,
            entries,
            bastion_host_key,
            access,
            &self.directories,
            kept,
        )
        .map_err(|refusal| {
            ChannelError::new(refusal.code, refusal.reason).with_file_kind(refusal.file_kind)
        })?;
        crate::daemon::egress::admit_profile(
            &self.state.driver_registry,
            &mut copy.profile,
            self.egress_mode,
        )
        .map_err(|reason| ChannelError::new(error_code::DRIVER_UNAVAILABLE, reason))?;
        match oversized_entry_reason(&copy) {
            Some(reason) => Err(invalid(reason)),
            None => Ok(copy),
        }
    }

    /// Gives the new profile back what it still reads of the old one and
    /// returns the store entries it no longer uses.
    fn keep_what_stays(
        &self,
        old: &ConnectionProfile,
        copy: &mut NormalizedCopy,
        held: Vec<String>,
        stays: Stays<'_>,
    ) -> Result<Vec<String>, ChannelError> {
        let Stays {
            proxy,
            cleared,
            swapped,
        } = stays;
        let sent: HashSet<String> = copy
            .store_entries
            .iter()
            .map(|entry| entry.name.clone())
            .collect();
        let password_generated = self
            .state
            .driver_registry
            .get(&copy.profile.driver_id())
            .is_some_and(|driver| driver.generated_password(&copy.profile).is_some());

        let kept_refs: Vec<(String, ValueRef)> = {
            let uses = Uses {
                old,
                new: &copy.profile,
                proxy,
                password_generated,
                sent: &sent,
                swapped,
            };
            old.value_refs
                .iter()
                .filter(|(field, value_ref)| {
                    is_own_entry(old, field, value_ref)
                        && !cleared.contains(*field)
                        && !copy.profile.value_refs.contains_key(*field)
                        && uses.entry(field)
                })
                .map(|(field, value_ref)| (field.clone(), value_ref.clone()))
                .collect()
        };
        copy.profile.value_refs.extend(kept_refs);

        restore_withheld(copy, &self.withhold(old)?, &sent, cleared)?;

        let uses = Uses {
            old,
            new: &copy.profile,
            proxy,
            password_generated,
            sent: &sent,
            swapped,
        };
        Ok(held
            .into_iter()
            .filter(|name| !sent.contains(name) && (cleared.contains(name) || !uses.entry(name)))
            .collect())
    }

    /// Stands in for what the desktop leaves out because it does not change:
    /// the saved proxy and the auth profile the connection already has.
    fn complete_access(
        &self,
        access: &mut InlineAccess,
        old: &ConnectionProfile,
        new: &ConnectionProfile,
        old_proxy: Option<&ProxyProfile>,
    ) {
        if access.proxy.is_none()
            && let Some(row) = old_proxy
            && proxy_of(new) == Some(row.id)
        {
            access.proxy = Some(row.clone());
        }
        if new.selected_auth_profile_id() == old.selected_auth_profile_id() {
            access.auth_profile = new.selected_auth_profile_id();
        }
    }
}

/// Decides which proxy row the new profile uses: the old one untouched, the
/// old one rewritten, or a new one. Returns the row being overwritten and the
/// row left without a user.
fn place_proxy(
    old: &ConnectionProfile,
    old_row: Option<ProxyProfile>,
    edits_old_row: bool,
    copy: &mut NormalizedCopy,
    manager: &ProfileManager,
) -> (Option<ProxyProfile>, Option<Uuid>) {
    let shared = old_row.as_ref().is_some_and(|row| {
        manager
            .profiles
            .iter()
            .any(|other| other.id != old.id && proxy_of(other) == Some(row.id))
    });
    let mut previous = None;
    if edits_old_row
        && let Some(row) = &old_row
        && let Some(proxy) = &mut copy.proxy
    {
        let unchanged = ProxyProfile {
            id: row.id,
            save_secret: row.save_secret,
            ..proxy.clone()
        } == *row;
        if unchanged {
            copy.proxy = None;
            copy.profile.proxy_profile_id = old.proxy_profile_id;
            copy.profile.access_kind = old.access_kind.clone();
        } else if !shared {
            proxy.id = row.id;
            previous = Some(row.clone());
            copy.profile.proxy_profile_id = Some(row.id);
            copy.profile.access_kind = Some(dbflux_core::AccessKind::Proxy {
                proxy_profile_id: row.id,
            });
        }
    }
    let orphan = old_row
        .map(|row| row.id)
        .filter(|id| !shared && proxy_of(&copy.profile) != Some(*id));
    (previous, orphan)
}

/// Puts the withheld credentials back, and moves the URI's password into the
/// store when the URI no longer carries it.
fn restore_withheld(
    copy: &mut NormalizedCopy,
    withheld: &Withholding,
    sent: &HashSet<String>,
    cleared: &HashSet<String>,
) -> Result<(), ChannelError> {
    let superseded: HashSet<String> = sent.union(cleared).cloned().collect();
    let unwritable = |error: serde_json::Error| {
        ChannelError::new(
            error_code::INTERNAL,
            format!("the updated connection could not be rebuilt: {error}"),
        )
    };
    let mut json = serde_json::to_value(&copy.profile).map_err(unwritable)?;
    let moved = withheld.restore(&mut json, &superseded).map_err(|field| {
        invalid(format!(
            "the field '{field}' holds a stored credential that cannot be put into its new \
                 value; type the credential again, or clear '{field}'"
        ))
    })?;
    copy.profile = serde_json::from_value(json).map_err(unwritable)?;

    if let Some(password) = moved {
        copy.profile.value_refs.insert(
            DATABASE_PASSWORD_ENTRY.to_string(),
            ValueRef::Secret {
                provider: crate::store::STORE_PROVIDER_ID.to_string(),
                locator: format!("{}/{DATABASE_PASSWORD_ENTRY}", copy.profile.id),
                json_key: None,
            },
        );
        copy.store_entries.push(StoreEntry {
            name: DATABASE_PASSWORD_ENTRY.to_string(),
            value: dbflux_ipc::daemon_socket::SecretValue::new(password),
        });
    }
    Ok(())
}

/// The names of the settings the update changes.
fn changed_fields(
    old: &ConnectionProfile,
    copy: &NormalizedCopy,
) -> Result<Vec<String>, ChannelError> {
    let unwritable = |error: serde_json::Error| {
        ChannelError::new(
            error_code::INTERNAL,
            format!("the connection could not be written as JSON: {error}"),
        )
    };
    let before = serde_json::to_value(old).map_err(unwritable)?;
    let after = serde_json::to_value(&copy.profile).map_err(unwritable)?;
    let mut fields: Vec<String> = differences(&before, &after)
        .into_iter()
        .map(|difference| difference.path.join("."))
        .collect();
    if copy.proxy.is_some() {
        fields.push("proxy".to_string());
    }
    Ok(fields)
}
