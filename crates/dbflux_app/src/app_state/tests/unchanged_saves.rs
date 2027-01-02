//! Saving writes only the rows that differ from the stored ones. Writes are
//! counted by triggers, which also see cascades and other connections.

use std::collections::HashMap;

use dbflux_core::access::AccessKind;
use dbflux_core::{
    AuthProfile, ConnectionEnvironment, ConnectionHook, ConnectionHookBindings, ConnectionHooks,
    ConnectionMcpGovernance, ConnectionMcpPolicyBinding, ConnectionProfile, ConnectionTree,
    ConnectionTreeNode, DbConfig, FormValues, GlobalOverrides, HookExecutionMode, HookFailureMode,
    HookKind, NavigatorView, ProxyAuth, ProxyKind, ProxyProfile, RefreshPolicySetting,
    SshAuthMethod, SshTunnelConfig, SshTunnelProfile, TreeStore, ValueRef,
};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::sqlite_tree_store::SqliteTreeStore;
use dbflux_storage::test_support::{SqlValue, execute_batch, query_column};
use uuid::Uuid;

use crate::config_loader::{
    HookDefinitionSave, load_config, save_auth_profiles, save_hook_definitions, save_profiles,
    save_proxy_profiles, save_ssh_tunnels,
};

/// Each watched table and the column that names the owner of a row.
const TABLES: &[(&str, &str)] = &[
    ("cfg_connection_profiles", "id"),
    ("cfg_connection_driver_configs", "profile_id"),
    ("cfg_connection_profile_settings", "profile_id"),
    ("cfg_connection_profile_value_refs", "profile_id"),
    ("cfg_connection_profile_hooks", "profile_id"),
    ("cfg_connection_profile_hook_args", "hook_id"),
    ("cfg_connection_profile_hook_envs", "hook_id"),
    ("cfg_hook_bindings", "profile_id"),
    ("cfg_connection_profile_access_params", "profile_id"),
    ("cfg_connection_profile_governance", "profile_id"),
    ("cfg_connection_profile_governance_bindings", "profile_id"),
    ("cfg_connection_profile_gov_binding_roles", "binding_id"),
    ("cfg_connection_profile_gov_binding_policies", "binding_id"),
    ("cfg_connection_folders", "id"),
    ("cfg_connection_folder_items", "id"),
    ("cfg_auth_profiles", "id"),
    ("cfg_auth_profile_fields", "auth_profile_id"),
    ("cfg_proxy_profiles", "id"),
    ("cfg_proxy_auth", "proxy_profile_id"),
    ("cfg_ssh_tunnel_profiles", "id"),
    ("cfg_ssh_tunnel_auth", "ssh_tunnel_profile_id"),
];

fn watch(runtime: &StorageRuntime) {
    let mut sql = "CREATE TABLE IF NOT EXISTS write_log (entry TEXT);".to_string();
    for (table, owner) in TABLES {
        for (operation, row) in [("insert", "NEW"), ("update", "NEW"), ("delete", "OLD")] {
            sql.push_str(&format!(
                "CREATE TRIGGER IF NOT EXISTS log_{table}_{operation} AFTER {operation} ON {table} \
                 BEGIN INSERT INTO write_log VALUES ('{table} {operation} ' || {row}.{owner}); END;"
            ));
        }
    }
    sql.push_str("DELETE FROM write_log;");
    execute_batch(runtime, &sql).expect("watch the tables");
}

fn texts(runtime: &StorageRuntime, sql: &str) -> Vec<String> {
    query_column(runtime, sql, &[])
        .expect("query")
        .into_iter()
        .map(|value| match value {
            SqlValue::Text(text) => text,
            other => format!("{other:?}"),
        })
        .collect()
}

/// What was written since the last call, sorted.
fn writes(runtime: &StorageRuntime) -> Vec<String> {
    let entries = texts(runtime, "SELECT entry FROM write_log ORDER BY entry");
    execute_batch(runtime, "DELETE FROM write_log").expect("clear the log");
    entries
}

/// Every row id of the child rows that have one.
fn child_ids(runtime: &StorageRuntime) -> Vec<String> {
    let union = TABLES
        .iter()
        .filter(|(table, owner)| *owner != "id" && !table.ends_with("_auth"))
        .map(|(table, _)| format!("SELECT '{table} ' || id AS id FROM {table}"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    texts(runtime, &format!("SELECT id FROM ({union}) ORDER BY id"))
}

fn hook(command: &str) -> ConnectionHook {
    ConnectionHook {
        enabled: true,
        kind: HookKind::Command {
            command: command.to_string(),
            args: vec!["--flag".to_string(), "value".to_string()],
        },
        cwd: Some("/opt/hooks".into()),
        env: HashMap::from([("A".to_string(), "1".to_string()), ("B".into(), "2".into())]),
        inherit_env: false,
        env_denylist: vec!["DENIED".to_string()],
        timeout_ms: Some(2_000),
        execution_mode: HookExecutionMode::Detached,
        ready_signal: Some("ready".to_string()),
        on_failure: HookFailureMode::Ignore,
    }
}

struct Everything {
    profiles: Vec<ConnectionProfile>,
    auth: Vec<AuthProfile>,
    proxies: Vec<ProxyProfile>,
    tunnels: Vec<SshTunnelProfile>,
}

fn auth_profiles() -> Vec<AuthProfile> {
    ["first", "second"]
        .into_iter()
        .map(|name| AuthProfile {
            id: Uuid::new_v4(),
            name: name.to_string(),
            provider_id: "aws-sso".to_string(),
            fields: HashMap::from([
                ("region".to_string(), "eu-west-1".to_string()),
                ("account".to_string(), "1".to_string()),
            ]),
            secret_fields: HashMap::new(),
            enabled: true,
            read_only: false,
            dangling_origin: None,
        })
        .collect()
}

fn proxies() -> Vec<ProxyProfile> {
    ["first", "second"]
        .into_iter()
        .map(|name| ProxyProfile {
            id: Uuid::new_v4(),
            name: name.to_string(),
            kind: ProxyKind::Socks5,
            host: "proxy.example".to_string(),
            port: 1080,
            auth: ProxyAuth::Basic {
                username: "svc".to_string(),
            },
            no_proxy: Some("localhost".to_string()),
            enabled: true,
            save_secret: true,
            ca_certificate_path: Some("/opt/ca.pem".to_string()),
        })
        .collect()
}

fn tunnels() -> Vec<SshTunnelProfile> {
    [
        ("first", Some("bastion"), ("", 22, "")),
        ("second", None, ("bastion.example", 2222, "deploy")),
    ]
    .into_iter()
    .map(|(name, alias, (host, port, user))| SshTunnelProfile {
        id: Uuid::new_v4(),
        name: name.to_string(),
        config: SshTunnelConfig {
            host: host.to_string(),
            port,
            user: user.to_string(),
            auth_method: SshAuthMethod::PrivateKey {
                key_path: Some("/opt/keys/deploy".into()),
            },
            ssh_config_host: alias.map(str::to_string),
        },
        save_secret: true,
    })
    .collect()
}

/// A profile with everything set that is not a reference to another row.
fn full_profile() -> ConnectionProfile {
    let mut full = ConnectionProfile::new("full", DbConfig::default_postgres());
    full.save_password = true;
    full.settings_overrides = Some(GlobalOverrides {
        refresh_policy: Some(RefreshPolicySetting::Interval),
        refresh_interval_secs: Some(30),
        confirm_dangerous: Some(false),
        requires_where: Some(true),
        requires_preview: Some(true),
    });
    full.connection_settings = Some(FormValues::from([
        ("statement_timeout".to_string(), "15s".to_string()),
        ("scan".to_string(), "10".to_string()),
    ]));
    full.hooks = Some(ConnectionHooks {
        pre_connect: vec![hook("first"), hook("second")],
        post_connect: vec![hook("third")],
        ..ConnectionHooks::default()
    });
    full.value_refs = HashMap::from([
        ("host".to_string(), ValueRef::env("DB_HOST")),
        ("user".to_string(), ValueRef::literal("analyst")),
        (
            "database".to_string(),
            ValueRef::dotenv("/opt/db.conf", "DB"),
        ),
    ]);
    full.access_kind = Some(AccessKind::Managed {
        provider: "aws-ssm".to_string(),
        params: HashMap::from([
            ("instance".to_string(), "i-1".to_string()),
            ("region".to_string(), "eu-west-1".to_string()),
        ]),
    });
    full.mcp_governance = Some(ConnectionMcpGovernance {
        enabled: true,
        policy_bindings: vec![ConnectionMcpPolicyBinding {
            actor_id: "claude".to_string(),
            role_ids: vec!["analyst".to_string(), "operator".to_string()],
            policy_ids: vec!["read".to_string()],
        }],
    });
    full.read_only_flag = true;
    full.environment = Some(ConnectionEnvironment::Production);
    full.navigator_view = NavigatorView::Compact;
    full.show_all_databases = false;
    full
}

fn everything() -> Everything {
    let (auth, proxies, tunnels) = (auth_profiles(), proxies(), tunnels());
    let mut full = full_profile();
    full.auth_profile_id = Some(auth[0].id);

    let mut tunnelled = ConnectionProfile::new("tunnelled", DbConfig::default_mysql());
    tunnelled.access_kind = Some(AccessKind::Ssh {
        ssh_tunnel_profile_id: tunnels[0].id,
    });
    tunnelled.proxy_profile_id = Some(proxies[0].id);

    Everything {
        profiles: vec![full, tunnelled],
        auth,
        proxies,
        tunnels,
    }
}

impl Everything {
    fn save(&self, runtime: &StorageRuntime) {
        save_auth_profiles(runtime, &self.auth).expect("save auth profiles");
        save_proxy_profiles(runtime, &self.proxies).expect("save proxies");
        save_ssh_tunnels(runtime, &self.tunnels).expect("save tunnels");
        save_profiles(runtime, &self.profiles).expect("save profiles");
    }
}

fn seeded() -> (StorageRuntime, Everything) {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    let definitions: Vec<HookDefinitionSave> = ["definition-a", "definition-b"]
        .into_iter()
        .map(|name| HookDefinitionSave {
            id: None,
            name: name.to_string(),
            hook: hook("bound"),
        })
        .collect();
    let saved = save_hook_definitions(&runtime, &definitions, &[]).expect("save hook definitions");
    let mut everything = everything();
    everything.profiles[0].hook_bindings = Some(ConnectionHookBindings {
        pre_disconnect: ["definition-a", "definition-b"]
            .map(|name| saved[name].id.clone().expect("definition id"))
            .to_vec(),
        ..ConnectionHookBindings::default()
    });
    everything.save(&runtime);
    watch(&runtime);
    (runtime, everything)
}

fn stored_profile(runtime: &StorageRuntime, id: Uuid) -> serde_json::Value {
    let profile = load_config(runtime)
        .expect("load")
        .profiles
        .into_iter()
        .find(|profile| profile.id == id)
        .expect("stored profile");
    serde_json::to_value(profile).expect("serialize")
}

fn expected(entries: &[(&str, &str, Uuid)]) -> Vec<String> {
    let mut entries: Vec<String> = entries
        .iter()
        .map(|(table, operation, owner)| format!("{table} {operation} {owner}"))
        .collect();
    entries.sort();
    entries
}

#[test]
fn saving_unchanged_profiles_and_their_references_writes_no_row() {
    let (runtime, everything) = seeded();
    let ids = child_ids(&runtime);

    everything.save(&runtime);
    assert_eq!(writes(&runtime), Vec::<String>::new());

    let loaded = load_config(&runtime).expect("load");
    save_auth_profiles(&runtime, &loaded.auth_profiles).expect("auth");
    save_proxy_profiles(&runtime, &loaded.proxy_profiles).expect("proxies");
    save_ssh_tunnels(&runtime, &loaded.ssh_tunnels).expect("tunnels");
    save_profiles(&runtime, &loaded.profiles).expect("profiles");
    assert_eq!(writes(&runtime), Vec::<String>::new());
    assert_eq!(child_ids(&runtime), ids);
}

#[test]
fn changing_one_field_touches_only_that_profile() {
    let (runtime, mut everything) = seeded();
    let ids = child_ids(&runtime);
    let id = everything.profiles[0].id;

    if let DbConfig::Postgres { host, .. } = &mut everything.profiles[0].config {
        *host = "other.example".to_string();
    }
    everything.save(&runtime);

    assert_eq!(
        writes(&runtime),
        expected(&[
            ("cfg_connection_driver_configs", "update", id),
            ("cfg_connection_profiles", "update", id),
        ])
    );
    assert_eq!(child_ids(&runtime), ids);
}

#[test]
fn one_changed_child_row_is_the_only_child_row_written() {
    let (runtime, mut everything) = seeded();
    let ids = child_ids(&runtime);
    let id = everything.profiles[0].id;
    let hook_ids = texts(
        &runtime,
        "SELECT id FROM cfg_connection_profile_hooks WHERE phase = 'pre_connect' \
         ORDER BY order_index",
    );

    let profile = &mut everything.profiles[0];
    profile.hooks.as_mut().expect("hooks").pre_connect[1].timeout_ms = Some(9_000);
    everything.save(&runtime);
    assert_eq!(
        writes(&runtime),
        expected(&[
            ("cfg_connection_profile_hooks", "update", id),
            ("cfg_connection_profiles", "update", id),
        ])
    );

    let settings = everything.profiles[0].connection_settings.as_mut();
    settings
        .expect("settings")
        .insert("scan".to_string(), "20".to_string());
    everything.save(&runtime);
    assert_eq!(
        writes(&runtime),
        expected(&[
            ("cfg_connection_profile_settings", "update", id),
            ("cfg_connection_profiles", "update", id),
        ])
    );

    everything.profiles[0]
        .value_refs
        .insert("user".to_string(), ValueRef::literal("admin"));
    everything.save(&runtime);
    assert_eq!(
        writes(&runtime),
        expected(&[
            ("cfg_connection_profile_value_refs", "update", id),
            ("cfg_connection_profiles", "update", id),
        ])
    );
    assert_eq!(child_ids(&runtime), ids);

    let hooks = everything.profiles[0].hooks.as_mut().expect("hooks");
    hooks.pre_connect[0]
        .env
        .insert("A".into(), "changed".into());
    everything.save(&runtime);
    let first_hook = Uuid::parse_str(&hook_ids[0]).expect("hook id");
    assert_eq!(
        writes(&runtime),
        expected(&[
            ("cfg_connection_profile_hook_envs", "update", first_hook),
            ("cfg_connection_profiles", "update", id),
        ])
    );
}

#[test]
fn every_field_survives_a_save_over_a_stored_profile() {
    let (runtime, mut everything) = seeded();
    let id = everything.profiles[0].id;
    let original = everything.profiles[0].clone();
    assert_eq!(
        stored_profile(&runtime, id),
        serde_json::to_value(&original).expect("serialize")
    );

    let mut bare = ConnectionProfile::new("bare", DbConfig::default_postgres());
    bare.id = id;
    let mut changed = original.clone();
    changed.name = "changed".to_string();
    changed.value_refs.remove("host");
    changed
        .value_refs
        .insert("port".to_string(), ValueRef::env("DB_PORT"));
    let hooks = changed.hooks.as_mut().expect("hooks");
    hooks.pre_connect.remove(0);
    hooks.post_disconnect.push(hook("last"));
    let bindings = changed.hook_bindings.as_mut().expect("bindings");
    bindings.pre_disconnect.reverse();
    let governance = changed.mcp_governance.as_mut().expect("governance");
    governance.policy_bindings[0].role_ids.remove(0);
    governance.policy_bindings.push(ConnectionMcpPolicyBinding {
        actor_id: "ci".to_string(),
        role_ids: vec![],
        policy_ids: vec!["deny".to_string()],
    });

    for profile in [bare, original, changed] {
        everything.profiles[0] = profile.clone();
        everything.save(&runtime);
        assert_eq!(
            stored_profile(&runtime, id),
            serde_json::to_value(&profile).expect("serialize"),
            "{}",
            profile.name
        );
    }
}

#[test]
fn one_changed_auth_proxy_or_tunnel_is_the_only_one_written() {
    let (runtime, mut everything) = seeded();
    let auth = everything.auth[1].id;
    let proxy = everything.proxies[1].id;
    let tunnel = everything.tunnels[1].id;

    everything.auth[1]
        .fields
        .insert("account".to_string(), "2".to_string());
    everything.proxies[1].auth = ProxyAuth::Basic {
        username: "other".to_string(),
    };
    everything.tunnels[1].config.port = 22;
    everything.save(&runtime);

    assert_eq!(
        writes(&runtime),
        expected(&[
            ("cfg_auth_profile_fields", "update", auth),
            ("cfg_auth_profiles", "update", auth),
            ("cfg_proxy_auth", "update", proxy),
            ("cfg_proxy_profiles", "update", proxy),
            ("cfg_ssh_tunnel_profiles", "update", tunnel),
        ])
    );
    let loaded = load_config(&runtime).expect("load");
    assert!(loaded.proxy_profiles.contains(&everything.proxies[1]));
    assert!(loaded.ssh_tunnels.contains(&everything.tunnels[1]));
}

#[test]
fn a_new_tunnel_with_its_auth_writes_its_row_once() {
    let (runtime, mut everything) = seeded();
    let mut tunnel = tunnels()[0].clone();
    tunnel.id = Uuid::new_v4();
    everything.tunnels.push(tunnel.clone());

    everything.save(&runtime);

    assert_eq!(
        writes(&runtime),
        expected(&[
            ("cfg_ssh_tunnel_auth", "insert", tunnel.id),
            ("cfg_ssh_tunnel_profiles", "insert", tunnel.id),
        ])
    );
}

#[test]
fn a_failed_profile_save_leaves_what_was_stored() {
    let (runtime, mut everything) = seeded();
    let id = everything.profiles[0].id;
    let before = stored_profile(&runtime, id);
    execute_batch(
        &runtime,
        "CREATE TRIGGER refuse BEFORE UPDATE ON cfg_connection_profile_value_refs \
         BEGIN SELECT RAISE(ABORT, 'refused'); END; \
         CREATE TRIGGER refuse_insert BEFORE INSERT ON cfg_connection_profile_value_refs \
         BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .expect("trigger");

    everything.profiles[0].name = "renamed".to_string();
    everything.profiles[0]
        .value_refs
        .insert("user".to_string(), ValueRef::literal("admin"));

    assert!(save_profiles(&runtime, &everything.profiles).is_err());
    assert_eq!(stored_profile(&runtime, id), before);
    assert_eq!(writes(&runtime), Vec::<String>::new());
}

struct Tree {
    runtime: StorageRuntime,
    store: SqliteTreeStore,
    tree: ConnectionTree,
    outer: Uuid,
    inner: Uuid,
    other: Uuid,
    /// The item inside `inner`.
    deep: Uuid,
    /// The item at the root.
    shallow: Uuid,
}

fn seeded_tree() -> Tree {
    let (runtime, everything) = seeded();
    let store = SqliteTreeStore::new(runtime.dbflux_db_path().to_path_buf());
    let mut tree = ConnectionTree::new();
    let mut add = |node: ConnectionTreeNode| {
        let id = node.id;
        tree.add_node(node);
        id
    };
    let outer = add(ConnectionTreeNode::new_folder("outer", None, 1000));
    let inner = add(ConnectionTreeNode::new_folder("inner", Some(outer), 1000));
    let other = add(ConnectionTreeNode::new_folder("other", None, 2000));
    let deep = add(ConnectionTreeNode::new_connection_ref(
        everything.profiles[0].id,
        Some(inner),
        1000,
    ));
    let shallow = add(ConnectionTreeNode::new_connection_ref(
        everything.profiles[1].id,
        None,
        3000,
    ));
    store.save(&tree).expect("seed the tree");
    watch(&runtime);

    Tree {
        runtime,
        store,
        tree,
        outer,
        inner,
        other,
        deep,
        shallow,
    }
}

impl Tree {
    /// Saves, checks that the stored tree is the one in memory, and returns
    /// what was written.
    fn save(&self) -> Vec<String> {
        self.store.save(&self.tree).expect("save the tree");
        let written = writes(&self.runtime);
        let sorted = |tree: &ConnectionTree| {
            let mut nodes = tree.nodes.clone();
            nodes.sort_by_key(|node| node.id);
            nodes
        };
        let loaded = self.store.load().expect("load the tree").tree;
        assert_eq!(sorted(&loaded), sorted(&self.tree));
        written
    }
}

#[test]
fn saving_an_unchanged_tree_writes_no_row() {
    let fixture = seeded_tree();

    assert_eq!(fixture.save(), Vec::<String>::new());

    let loaded = fixture.store.load().expect("load").tree;
    fixture.store.save(&loaded).expect("save the loaded tree");
    assert_eq!(writes(&fixture.runtime), Vec::<String>::new());
}

#[test]
fn moving_renaming_and_deleting_a_folder_write_only_what_is_in_it() {
    let mut fixture = seeded_tree();

    fixture.tree.rename_folder(fixture.inner, "renamed");
    assert_eq!(
        fixture.save(),
        expected(&[("cfg_connection_folders", "update", fixture.inner)])
    );

    assert!(fixture.tree.move_node(fixture.inner, Some(fixture.other)));
    assert_eq!(
        fixture.save(),
        expected(&[("cfg_connection_folders", "update", fixture.inner)])
    );

    assert!(fixture.tree.move_node(fixture.shallow, Some(fixture.outer)));
    assert_eq!(
        fixture.save(),
        expected(&[("cfg_connection_folder_items", "update", fixture.shallow)])
    );

    // The children only move out: the delete must not cascade over them.
    fixture
        .tree
        .delete_folder_and_reparent_children(fixture.inner);
    assert_eq!(
        fixture.save(),
        expected(&[
            ("cfg_connection_folders", "delete", fixture.inner),
            ("cfg_connection_folder_items", "update", fixture.deep),
        ])
    );
}

#[test]
fn a_failed_tree_save_leaves_what_was_stored() {
    let mut fixture = seeded_tree();
    execute_batch(
        &fixture.runtime,
        "CREATE TRIGGER refuse BEFORE UPDATE ON cfg_connection_folder_items \
         BEGIN SELECT RAISE(ABORT, 'refused'); END; \
         CREATE TRIGGER refuse_insert BEFORE INSERT ON cfg_connection_folder_items \
         BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .expect("trigger");
    let before = fixture.store.load().expect("load").tree;

    fixture.tree.rename_folder(fixture.outer, "renamed");
    assert!(fixture.tree.move_node(fixture.shallow, Some(fixture.outer)));

    assert!(fixture.store.save(&fixture.tree).is_err());
    assert_eq!(fixture.store.load().expect("load").tree, before);
    assert_eq!(writes(&fixture.runtime), Vec::<String>::new());
}

#[test]
fn removing_the_first_of_three_hooks_keeps_the_other_two_and_their_order() {
    let (runtime, mut everything) = seeded();
    let id = everything.profiles[0].id;
    {
        let hooks = everything.profiles[0].hooks.as_mut().expect("hooks");
        hooks.pre_connect = vec![hook("first"), hook("second"), hook("third")];
    }
    everything.save(&runtime);

    let stored = load_config(&runtime).expect("load").profiles;
    let stored = stored
        .iter()
        .find(|stored| stored.id == id)
        .expect("stored profile");
    assert_eq!(stored.hooks, everything.profiles[0].hooks);

    everything.profiles[0]
        .hooks
        .as_mut()
        .expect("hooks")
        .pre_connect
        .remove(0);
    everything.save(&runtime);

    let loaded = load_config(&runtime)
        .expect("load")
        .profiles
        .into_iter()
        .find(|candidate| candidate.id == id)
        .expect("reloaded profile");
    assert_eq!(loaded.hooks, everything.profiles[0].hooks);
    let commands: Vec<String> = loaded
        .hooks
        .expect("hooks")
        .pre_connect
        .iter()
        .map(|hook| match &hook.kind {
            HookKind::Command { command, .. } => command.clone(),
            other => panic!("unexpected hook kind {other:?}"),
        })
        .collect();
    assert_eq!(commands, vec!["second", "third"]);
}

#[test]
fn folders_write_recent_timestamps_in_rfc3339() {
    let mut fixture = seeded_tree();
    fixture.tree.rename_folder(fixture.inner, "renamed");
    fixture.save();

    for id in [fixture.outer, fixture.inner] {
        for column in ["created_at", "updated_at"] {
            let sql = format!("SELECT {column} FROM cfg_connection_folders WHERE id = ?1");
            let values = query_column(&fixture.runtime, &sql, &[SqlValue::from(id.to_string())])
                .expect("query timestamp");
            let SqlValue::Text(text) = values.first().expect("a timestamp") else {
                panic!("{column} is not text: {values:?}");
            };
            assert!(
                chrono::DateTime::parse_from_rfc3339(text).is_ok(),
                "{column} of {id} is not RFC 3339: {text}"
            );
        }
    }
}
