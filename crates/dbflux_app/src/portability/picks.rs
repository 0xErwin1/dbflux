//! Binds the auth profiles the user picked for an imported connection.

use dbflux_core::{AccessKind, AuthProfile, ConnectionProfile, DbConfig, DbDriver, FormFieldKind};
use dbflux_portability::AuthProfileRow;
use dbflux_portability::import::{AUTH_PROFILE as AUTH_PROFILE_BINDING, MANAGED_AUTH_PROFILE};
use dbflux_portability::imported_config::accepts_with_stand_ins;

use super::ImportPersistence;

/// The name a driver's `AuthProfileRef` field holds for `auth_profile`.
pub fn auth_profile_field_value(auth_profile: &AuthProfile) -> String {
    auth_profile
        .fields
        .get("profile_name")
        .cloned()
        .unwrap_or_else(|| auth_profile.name.clone())
}

/// What the user answered in one auth-profile row.
pub(super) enum Pick {
    Unpicked,
    /// Deleted, or one a connection cannot use.
    Unusable,
    Usable(AuthProfile),
}

pub(super) fn lookup_picks(
    rows: Option<Vec<AuthProfileRow>>,
    deps: &dyn ImportPersistence,
) -> Vec<(String, Pick)> {
    rows.unwrap_or_default()
        .into_iter()
        .map(|row| {
            let pick = match row.picked {
                None => Pick::Unpicked,
                Some(id) => deps.auth_profile(id).map_or(Pick::Unusable, Pick::Usable),
            };
            (row.field, pick)
        })
        .collect()
}

#[derive(Default)]
pub(super) struct BoundPicks {
    /// Fields that now hold a picked profile.
    pub(super) filled: Vec<String>,
    /// Fields that stay empty although the user was asked about them.
    reported: Vec<String>,
}

impl BoundPicks {
    pub(super) fn update_left_out(&self, left_out: &mut Vec<String>) {
        left_out.retain(|field| !self.filled.contains(field));
        left_out.extend(self.reported.iter().cloned());
        left_out.sort_unstable();
        left_out.dedup();
    }
}

/// Binds each picked profile where it was made: the `auth_profile_id` row to
/// managed access, every other one to the connection itself.
pub(super) fn bind_picked_auth_profiles(
    profile: &mut ConnectionProfile,
    driver: Option<&dyn DbDriver>,
    picks: &[(String, Pick)],
) -> BoundPicks {
    let mut bound = BoundPicks::default();
    let managed_access = matches!(profile.access_kind, Some(AccessKind::Managed { .. }));
    let (managed, connection): (Vec<_>, Vec<_>) = picks
        .iter()
        .partition(|(field, _)| managed_access && field == MANAGED_AUTH_PROFILE);

    let own = bind_connection_picks(profile, driver, &connection, &mut bound);

    let Some(AccessKind::Managed { params, .. }) = &mut profile.access_kind else {
        return bound;
    };
    let managed_pick = managed.iter().find_map(|(_, pick)| match pick {
        Pick::Usable(auth) => Some(Some(auth)),
        Pick::Unusable => Some(None),
        Pick::Unpicked => None,
    });
    match managed_pick {
        Some(Some(auth)) => {
            params.insert(MANAGED_AUTH_PROFILE.to_string(), auth.id.to_string());
            bound.filled.push(MANAGED_AUTH_PROFILE.to_string());
            // With no row of its own, the connection signs in with it too.
            if connection.is_empty() {
                profile.auth_profile_id = Some(auth.id);
                bound.filled.push(AUTH_PROFILE_BINDING.to_string());
            }
        }
        Some(None) => {
            params.remove(MANAGED_AUTH_PROFILE);
            bound.reported.push(MANAGED_AUTH_PROFILE.to_string());
        }
        None => {
            // Without the parameter, connecting signs in to managed access
            // with the connection's own profile.
            if let Some(id) = own
                && !params.contains_key(MANAGED_AUTH_PROFILE)
            {
                if managed.is_empty() {
                    params.insert(MANAGED_AUTH_PROFILE.to_string(), id.to_string());
                    bound.filled.push(MANAGED_AUTH_PROFILE.to_string());
                } else {
                    bound.reported.push(MANAGED_AUTH_PROFILE.to_string());
                }
            }
        }
    }

    bound
}

/// Binds one of the picks made for the connection itself, preferring the row of
/// the driver's `AuthProfileRef` field, and returns its profile. A pick that is
/// unusable, refused or for another profile than the bound one is reported.
fn bind_connection_picks(
    profile: &mut ConnectionProfile,
    driver: Option<&dyn DbDriver>,
    picks: &[&(String, Pick)],
    bound: &mut BoundPicks,
) -> Option<uuid::Uuid> {
    let ref_field = driver.and_then(|driver| {
        driver
            .form_definition()
            .tabs
            .iter()
            .flat_map(|tab| &tab.sections)
            .flat_map(|section| &section.fields)
            .find(|field| matches!(field.kind, FormFieldKind::AuthProfileRef { .. }))
            .map(|field| (driver, field.id.clone()))
    });

    let mut picked: Vec<(&String, Option<&AuthProfile>)> = picks
        .iter()
        .filter_map(|(field, pick)| match pick {
            Pick::Unpicked => None,
            Pick::Unusable => Some((field, None)),
            Pick::Usable(auth) => Some((field, Some(auth))),
        })
        .collect();
    picked.sort_by_key(|(field, _)| ref_field.as_ref().is_none_or(|(_, id)| id != *field));

    let Some(winner) = picked.iter().find_map(|(_, auth)| *auth) else {
        if !picked.is_empty() {
            // The pick replaced what the bundle had, so that is left out too.
            profile.auth_profile_id = None;
            if let Some((_, field)) = ref_field {
                let had_value = match &mut profile.config {
                    DbConfig::External { values, .. } => {
                        values.remove(&field).is_some_and(|value| !value.is_empty())
                    }
                    _ => false,
                };
                if profile.value_refs.remove(&field).is_some() || had_value {
                    bound.reported.push(field);
                }
            }
            bound
                .reported
                .extend(picked.iter().map(|(field, _)| (*field).clone()));
        }
        return None;
    };

    if let (Some((driver, field)), DbConfig::External { values, .. }) =
        (ref_field, &mut profile.config)
    {
        let mut named = values.clone();
        named.insert(field.clone(), auth_profile_field_value(winner));
        // A connection the driver accepts must not become one it refuses.
        if !accepts_with_stand_ins(driver, &named, &[])
            && accepts_with_stand_ins(driver, values, std::slice::from_ref(&field))
        {
            profile.auth_profile_id = None;
            bound
                .reported
                .extend(picked.iter().map(|(field, _)| (*field).clone()));
            return None;
        }
        *values = named;
        profile.value_refs.remove(&field);
        bound.filled.push(field);
    }

    profile.auth_profile_id = Some(winner.id);
    bound.filled.push(AUTH_PROFILE_BINDING.to_string());
    bound.reported.extend(
        picked
            .iter()
            .filter(|(_, auth)| auth.is_none_or(|auth| auth.id != winner.id))
            .map(|(field, _)| (*field).clone()),
    );

    Some(winner.id)
}
