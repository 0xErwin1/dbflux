//! A connection profile names its SSH tunnel, its proxy, its auth profile and
//! its environments by id, and a profile that arrives with sync may name one
//! that has not arrived on this desktop. A reference is stored and read as
//! an id that may not resolve: never a foreign key that aborts a write of
//! the profile, never a cascade that deletes or rewrites the items that name
//! it. An item whose reference is missing is kept, and when the missing piece
//! arrives the item resolves without a new edit.

use uuid::Uuid;

use crate::bootstrap::StorageRuntime;
use crate::repositories::auth_profiles::AuthProfileDto;
use crate::repositories::connection_profiles::ConnectionProfileDto;
use crate::repositories::environments::{EnvironmentDeleteOutcome, EnvironmentDto, KeptReason};
use crate::repositories::proxy_profiles::ProxyProfileDto;
use crate::repositories::ssh_tunnel_profiles::SshTunnelProfileDto;
use crate::test_support::execute_batch;

/// A profile that names a tunnel, a proxy, an auth profile and a custom
/// environment, none of which are stored here.
fn profile_from_elsewhere() -> ConnectionProfileDto {
    let mut profile = ConnectionProfileDto::new(Uuid::new_v4(), "from another desktop".into());
    profile.ssh_tunnel_profile_id = Some("tunnel-that-never-arrived".into());
    profile.proxy_profile_id = Some("proxy-that-never-arrived".into());
    profile.auth_profile_id = Some("auth-that-never-arrived".into());
    profile.custom_environment_id = Some("environment-that-never-arrived".into());
    profile.environment = Some("staging".into());
    profile
}

/// Every id the profile names, stored and read as it is.
fn named_ids(profile: &ConnectionProfileDto) -> [Option<String>; 5] {
    [
        profile.ssh_tunnel_profile_id.clone(),
        profile.proxy_profile_id.clone(),
        profile.auth_profile_id.clone(),
        profile.custom_environment_id.clone(),
        profile.environment.clone(),
    ]
}

#[test]
fn a_profile_is_kept_with_references_that_are_not_here() {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    let profile = profile_from_elsewhere();

    // The write is not aborted by a reference that does not resolve, and the
    // profile is kept with every id it names as it is.
    runtime
        .connection_profiles()
        .insert(&profile)
        .expect("a reference that may be missing is not a foreign key");
    let stored = runtime
        .connection_profiles()
        .get(&profile.id)
        .expect("read the profile")
        .expect("the profile is kept");
    assert_eq!(named_ids(&stored), named_ids(&profile));

    // A save of the profile is not aborted by them either: the ids stay.
    let mut edited = stored;
    edited.name = "renamed here".into();
    runtime
        .connection_profiles()
        .update(&edited)
        .expect("a save with a missing reference is not refused");
    let stored = runtime
        .connection_profiles()
        .get(&profile.id)
        .expect("read the profile")
        .expect("the profile is kept");
    assert_eq!(named_ids(&stored), named_ids(&profile));
    assert_eq!(stored.name, "renamed here");
}

#[test]
fn deleting_a_referenced_piece_deletes_nothing_else() {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    let profiles = runtime.connection_profiles();

    let tunnel = SshTunnelProfileDto::new(
        Uuid::new_v4(),
        "tunnel".into(),
        "ssh.example".into(),
        22,
        "user".into(),
    );
    runtime
        .ssh_tunnels()
        .insert(&tunnel, None)
        .expect("insert the tunnel");
    let proxy = ProxyProfileDto {
        id: Uuid::new_v4().to_string(),
        name: "proxy".into(),
        kind: "Socks5".into(),
        host: "proxy.example".into(),
        port: 1080,
        auth_kind: "none".into(),
        no_proxy: None,
        enabled: true,
        save_secret: false,
        ca_certificate_path: None,
        created_at: String::new(),
        updated_at: String::new(),
    };
    runtime
        .proxy_profiles()
        .insert(&proxy, None)
        .expect("insert the proxy");
    let auth = AuthProfileDto::new(Uuid::new_v4(), "auth".into(), "provider".into());
    runtime.auth_profiles().insert(&auth).expect("insert auth");
    runtime
        .environments()
        .upsert(&EnvironmentDto {
            id: Uuid::new_v4().to_string(),
            name: Some("customer".into()),
            tone: "info".into(),
            rule: "none".into(),
            built_in: false,
        })
        .expect("insert the environment");

    let mut profile = ConnectionProfileDto::new(Uuid::new_v4(), "names the pieces".into());
    profile.ssh_tunnel_profile_id = Some(tunnel.id.clone());
    profile.proxy_profile_id = Some(proxy.id.clone());
    profile.auth_profile_id = Some(auth.id.clone());
    profile.custom_environment_id = Some(
        runtime
            .environments()
            .list()
            .expect("list the environments")
            .into_iter()
            .find(|environment| environment.name.as_deref() == Some("customer"))
            .expect("the custom environment")
            .id
            .clone(),
    );
    profiles.insert(&profile).expect("insert the profile");

    // Deleting a referenced piece deletes nothing else: no cascade deletes the
    // profile, and none rewrites the id it names.
    runtime
        .ssh_tunnels()
        .delete(&tunnel.id)
        .expect("delete the tunnel");
    runtime
        .proxy_profiles()
        .delete(&proxy.id)
        .expect("delete the proxy");
    runtime
        .auth_profiles()
        .delete(&auth.id)
        .expect("delete the auth profile");
    // A custom environment still assigned to a profile is kept, so the rule it
    // carries is not silently dropped.
    let kept = runtime
        .environments()
        .delete_custom(profile.custom_environment_id.as_deref().expect("the id"))
        .expect("delete the environment");
    assert_eq!(
        kept,
        EnvironmentDeleteOutcome::Kept(KeptReason::AssignedToProfiles(1))
    );

    let stored = profiles
        .get(&profile.id)
        .expect("read the profile")
        .expect("the profile that names them is kept");
    assert_eq!(stored.ssh_tunnel_profile_id, Some(tunnel.id.clone()));
    assert_eq!(stored.proxy_profile_id, Some(proxy.id.clone()));
    assert_eq!(stored.auth_profile_id, Some(auth.id.clone()));
    assert_eq!(
        stored.custom_environment_id,
        profile.custom_environment_id.clone()
    );
}

#[test]
fn a_reference_resolves_when_the_piece_arrives_without_a_new_edit() {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    let profiles = runtime.connection_profiles();

    // The profile arrives naming a tunnel that is not here.
    let mut profile = ConnectionProfileDto::new(Uuid::new_v4(), "waits for its tunnel".into());
    let tunnel = SshTunnelProfileDto::new(
        Uuid::new_v4(),
        "arrives later".into(),
        "ssh.example".into(),
        22,
        "user".into(),
    );
    profile.ssh_tunnel_profile_id = Some(tunnel.id.clone());
    profiles.insert(&profile).expect("the profile is kept");
    let before = profiles
        .get(&profile.id)
        .expect("read the profile")
        .expect("the profile is kept");

    // The tunnel arrives, as a round of sync writes it.
    runtime
        .ssh_tunnels()
        .insert(&tunnel, None)
        .expect("insert the tunnel");

    // The item resolves with no new edit of it: its row is unchanged, and the
    // id it names is here now.
    let after = profiles
        .get(&profile.id)
        .expect("read the profile")
        .expect("the profile is kept");
    assert_eq!(named_ids(&after), named_ids(&before));
    assert_eq!(after.updated_at, before.updated_at);
    assert_eq!(after.created_at, before.created_at);
    assert!(
        runtime
            .ssh_tunnels()
            .get(&tunnel.id)
            .expect("the tunnel")
            .is_some()
    );
}

/// The delete the person asks for here clears the id from the connections in
/// the same step, so no later write has to succeed for the reference to go.
#[test]
fn a_delete_asked_for_here_clears_the_references_with_it() {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    let tunnel = SshTunnelProfileDto::new(
        Uuid::new_v4(),
        "tunnel".into(),
        "ssh.example".into(),
        22,
        "user".into(),
    );
    runtime
        .ssh_tunnels()
        .insert(&tunnel, None)
        .expect("insert the tunnel");
    let mut uses_it = ConnectionProfileDto::new(Uuid::new_v4(), "uses it".into());
    uses_it.ssh_tunnel_profile_id = Some(tunnel.id.clone());
    uses_it.proxy_profile_id = Some("gone".into());
    let other = profile_from_elsewhere();
    let profiles = runtime.connection_profiles();
    profiles.insert(&uses_it).expect("insert the profile");
    profiles.insert(&other).expect("insert the other profile");

    runtime
        .ssh_tunnels()
        .delete_and_clear_references(&tunnel.id)
        .expect("delete the tunnel");

    let read = |id: &str| {
        profiles
            .get(id)
            .expect("read")
            .expect("the profile is kept")
    };
    assert!(
        runtime
            .ssh_tunnels()
            .get(&tunnel.id)
            .expect("read")
            .is_none()
    );
    assert_eq!(read(&uses_it.id).ssh_tunnel_profile_id, None);
    assert_eq!(read(&uses_it.id).proxy_profile_id, Some("gone".into()));
    assert_eq!(named_ids(&read(&other.id)), named_ids(&other));

    runtime
        .proxy_profiles()
        .delete_and_clear_references("gone")
        .expect("clear the proxy");
    assert_eq!(read(&uses_it.id).proxy_profile_id, None);
    assert_eq!(named_ids(&read(&other.id)), named_ids(&other));
}

/// A delete that fails leaves everything as it was: the piece is still here
/// and the connection still names it.
#[test]
fn a_delete_that_fails_keeps_the_references() {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    let tunnel = SshTunnelProfileDto::new(
        Uuid::new_v4(),
        "tunnel".into(),
        "ssh.example".into(),
        22,
        "user".into(),
    );
    runtime
        .ssh_tunnels()
        .insert(&tunnel, None)
        .expect("insert the tunnel");
    let proxy = ProxyProfileDto {
        id: Uuid::new_v4().to_string(),
        name: "proxy".into(),
        kind: "Socks5".into(),
        host: "proxy.example".into(),
        port: 1080,
        auth_kind: "none".into(),
        no_proxy: None,
        enabled: true,
        save_secret: false,
        ca_certificate_path: None,
        created_at: String::new(),
        updated_at: String::new(),
    };
    runtime
        .proxy_profiles()
        .insert(&proxy, None)
        .expect("insert the proxy");

    let mut profile = ConnectionProfileDto::new(Uuid::new_v4(), "uses both".into());
    profile.ssh_tunnel_profile_id = Some(tunnel.id.clone());
    profile.proxy_profile_id = Some(proxy.id.clone());
    runtime
        .connection_profiles()
        .insert(&profile)
        .expect("insert the profile");

    execute_batch(
        &runtime,
        "CREATE TRIGGER refuse_tunnel_delete BEFORE DELETE ON cfg_ssh_tunnel_profiles
         BEGIN SELECT RAISE(ABORT, 'refused'); END;
         CREATE TRIGGER refuse_proxy_delete BEFORE DELETE ON cfg_proxy_profiles
         BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .expect("create the triggers");

    runtime
        .ssh_tunnels()
        .delete_and_clear_references(&tunnel.id)
        .expect_err("the tunnel is not deleted");
    runtime
        .proxy_profiles()
        .delete_and_clear_references(&proxy.id)
        .expect_err("the proxy is not deleted");

    let stored = runtime
        .connection_profiles()
        .get(&profile.id)
        .expect("read the profile")
        .expect("the profile is kept");
    assert_eq!(named_ids(&stored), named_ids(&profile));
    assert!(
        runtime
            .ssh_tunnels()
            .get(&tunnel.id)
            .expect("read the tunnel")
            .is_some()
    );
    assert!(
        runtime
            .proxy_profiles()
            .get(&proxy.id)
            .expect("read the proxy")
            .is_some()
    );
}
