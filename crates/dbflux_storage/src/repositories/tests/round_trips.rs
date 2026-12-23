//! Save -> load equality tests, one per aggregate, through the public
//! repository API.
//!
//! Every test builds a value with each field set to a non-default value, saves
//! it through one runtime, and reads it back through a second runtime opened on
//! the same file, so nothing is served from a cache or a shared connection.
//! Timestamps the database assigns itself are asserted to be set and then
//! copied into the expectation; everything else must come back unchanged.

use uuid::Uuid;

use crate::bootstrap::StorageRuntime;
use crate::repositories::connection_folders::ConnectionFoldersRepository;
use crate::repositories::connection_profiles::ConnectionProfileDto;
use crate::repositories::governance_settings::{
    GovernanceSettingsDto, PolicyRoleDto, ToolPolicyDto, TrustedClientDto,
};
use crate::repositories::proxy_auth::ProxyAuthDto;
use crate::repositories::proxy_profiles::ProxyProfileDto;
use crate::repositories::ssh_tunnel_auth::SshTunnelAuthDto;
use crate::repositories::ssh_tunnel_profiles::SshTunnelProfileDto;
use crate::repositories::state::saved_queries::{SavedQueryDto, SavedQueryFolderDto};
use crate::repositories::viz_dashboard_panels::DashboardPanelDto;
use crate::repositories::viz_dashboards::DashboardDto;
use crate::repositories::viz_saved_chart_binding_y::BindingYDto;
use crate::repositories::viz_saved_chart_series::SeriesDto;
use crate::repositories::viz_saved_chart_source_metric_dimensions::MetricDimensionDto;
use crate::repositories::viz_saved_chart_source_metric_series::MetricSeriesDto;
use crate::repositories::viz_saved_charts::SavedChartDto;
use dbflux_core::{ConnectionTree, ConnectionTreeNode, ConnectionTreeNodeKind};

/// Opens a second runtime on the file of `writer`, as a restart would.
fn fresh_reader(writer: &StorageRuntime) -> StorageRuntime {
    StorageRuntime::for_path(writer.dbflux_db_path().to_path_buf()).expect("reopen the database")
}

fn insert_profile(runtime: &StorageRuntime) -> Uuid {
    let id = Uuid::new_v4();
    runtime
        .connection_profiles()
        .upsert(&ConnectionProfileDto::new(id, "owner".to_string()))
        .expect("insert profile row");
    id
}

#[test]
fn proxy_profile_with_basic_auth_round_trips() {
    let writer = StorageRuntime::in_memory().expect("runtime");
    let id = Uuid::new_v4().to_string();
    let profile = ProxyProfileDto {
        id: id.clone(),
        name: "corp proxy".to_string(),
        kind: "Socks5".to_string(),
        host: "proxy.corp.example".to_string(),
        port: 1080,
        auth_kind: "basic".to_string(),
        no_proxy: Some("localhost,*.internal".to_string()),
        enabled: false,
        save_secret: true,
        ca_certificate_path: None,
        created_at: String::new(),
        updated_at: String::new(),
    };
    let auth = ProxyAuthDto {
        proxy_profile_id: id.clone(),
        username: Some("svc-user".to_string()),
        domain: Some("CORP".to_string()),
        password_secret_ref: Some("dbflux:secret:proxy:abc".to_string()),
    };
    writer
        .proxy_profiles()
        .upsert(&profile, Some(&auth))
        .expect("save proxy");

    let reader = fresh_reader(&writer);
    let repo = reader.proxy_profiles();
    let loaded = repo.get(&id).expect("get").expect("stored proxy");
    assert!(!loaded.created_at.is_empty() && !loaded.updated_at.is_empty());
    let expected = ProxyProfileDto {
        created_at: loaded.created_at.clone(),
        updated_at: loaded.updated_at.clone(),
        ..profile
    };
    assert_eq!(loaded, expected);
    assert_eq!(repo.all().expect("all"), vec![expected]);
    assert_eq!(repo.get_auth(&id).expect("auth"), Some(auth));
}

#[test]
fn proxy_profile_with_ntlm_auth_round_trips() {
    let writer = StorageRuntime::in_memory().expect("runtime");
    let id = Uuid::new_v4().to_string();
    let profile = ProxyProfileDto {
        id: id.clone(),
        name: "ntlm proxy".to_string(),
        kind: "Https".to_string(),
        host: "ntlm.corp.example".to_string(),
        port: 3128,
        auth_kind: "ntlm".to_string(),
        no_proxy: Some("10.0.0.0/8".to_string()),
        enabled: true,
        save_secret: true,
        ca_certificate_path: Some("~/certs/corp-ca.crt".to_string()),
        created_at: String::new(),
        updated_at: String::new(),
    };
    let auth = ProxyAuthDto {
        proxy_profile_id: id.clone(),
        username: Some("ntlm-user".to_string()),
        domain: Some("WORKGROUP".to_string()),
        password_secret_ref: Some("dbflux:secret:proxy:ntlm".to_string()),
    };
    writer
        .proxy_profiles()
        .insert(&profile, Some(&auth))
        .expect("save proxy");

    let reader = fresh_reader(&writer);
    let loaded = reader
        .proxy_profiles()
        .get(&id)
        .expect("get")
        .expect("stored proxy");
    let expected = ProxyProfileDto {
        created_at: loaded.created_at.clone(),
        updated_at: loaded.updated_at.clone(),
        ..profile
    };
    assert_eq!(loaded, expected);
    assert_eq!(
        reader.proxy_profiles().get_auth(&id).expect("auth"),
        Some(auth)
    );
}

fn ssh_profile(id: &str, auth_method: &str, ssh_config_host: Option<&str>) -> SshTunnelProfileDto {
    SshTunnelProfileDto {
        id: id.to_string(),
        name: format!("tunnel {auth_method}"),
        host: "bastion.example.com".to_string(),
        port: 2222,
        user: "deploy".to_string(),
        auth_method: auth_method.to_string(),
        key_path: None,
        passphrase_secret_ref: None,
        password_secret_ref: None,
        save_secret: true,
        ssh_config_host: ssh_config_host.map(str::to_string),
        created_at: String::new(),
        updated_at: String::new(),
    }
}

fn assert_ssh_round_trip(profile: SshTunnelProfileDto, auth: SshTunnelAuthDto) {
    let writer = StorageRuntime::in_memory().expect("runtime");
    writer
        .ssh_tunnels()
        .upsert(&profile, Some(&auth))
        .expect("save tunnel");

    let reader = fresh_reader(&writer);
    let repo = reader.ssh_tunnels();
    let loaded = repo.get(&profile.id).expect("get").expect("stored tunnel");
    assert!(!loaded.created_at.is_empty() && !loaded.updated_at.is_empty());
    let expected = SshTunnelProfileDto {
        created_at: loaded.created_at.clone(),
        updated_at: loaded.updated_at.clone(),
        ..profile
    };
    assert_eq!(loaded, expected);
    assert_eq!(repo.all().expect("all"), vec![expected]);
    assert_eq!(repo.get_auth(&loaded.id).expect("auth"), Some(auth));
}

#[test]
fn ssh_tunnel_with_private_key_round_trips() {
    let id = Uuid::new_v4().to_string();
    let profile = SshTunnelProfileDto {
        key_path: Some("/home/user/.ssh/id_ed25519".to_string()),
        passphrase_secret_ref: Some("dbflux:secret:ssh:passphrase".to_string()),
        ..ssh_profile(&id, "key", None)
    };
    let auth = SshTunnelAuthDto {
        ssh_tunnel_profile_id: id,
        key_path: Some("/home/user/.ssh/id_ed25519".to_string()),
        password_secret_ref: None,
        passphrase_secret_ref: Some("dbflux:secret:ssh:passphrase".to_string()),
    };
    assert_ssh_round_trip(profile, auth);
}

#[test]
fn ssh_tunnel_with_private_key_and_ssh_config_host_round_trips() {
    let id = Uuid::new_v4().to_string();
    let profile = SshTunnelProfileDto {
        key_path: Some("/keys/bastion".to_string()),
        passphrase_secret_ref: Some("dbflux:secret:ssh:pp".to_string()),
        ..ssh_profile(&id, "key", Some("prod-bastion"))
    };
    let auth = SshTunnelAuthDto {
        ssh_tunnel_profile_id: id,
        key_path: Some("/keys/bastion".to_string()),
        password_secret_ref: None,
        passphrase_secret_ref: Some("dbflux:secret:ssh:pp".to_string()),
    };
    assert_ssh_round_trip(profile, auth);
}

#[test]
fn ssh_tunnel_with_password_round_trips() {
    let id = Uuid::new_v4().to_string();
    let profile = SshTunnelProfileDto {
        password_secret_ref: Some("dbflux:secret:ssh:password".to_string()),
        ..ssh_profile(&id, "password", None)
    };
    let auth = SshTunnelAuthDto {
        ssh_tunnel_profile_id: id,
        key_path: None,
        password_secret_ref: Some("dbflux:secret:ssh:password".to_string()),
        passphrase_secret_ref: None,
    };
    assert_ssh_round_trip(profile, auth);
}

#[test]
fn ssh_tunnel_with_password_and_ssh_config_host_round_trips() {
    let id = Uuid::new_v4().to_string();
    let profile = SshTunnelProfileDto {
        password_secret_ref: Some("dbflux:secret:ssh:pw2".to_string()),
        ..ssh_profile(&id, "password", Some("staging-bastion"))
    };
    let auth = SshTunnelAuthDto {
        ssh_tunnel_profile_id: id,
        key_path: None,
        password_secret_ref: Some("dbflux:secret:ssh:pw2".to_string()),
        passphrase_secret_ref: None,
    };
    assert_ssh_round_trip(profile, auth);
}

#[test]
fn connection_tree_with_nested_folders_items_and_an_empty_folder_round_trips() {
    let writer = StorageRuntime::in_memory().expect("runtime");
    let first_profile = insert_profile(&writer);
    let second_profile = insert_profile(&writer);
    let third_profile = insert_profile(&writer);
    let fourth_profile = insert_profile(&writer);

    let outer = ConnectionTreeNode {
        id: Uuid::new_v4(),
        kind: ConnectionTreeNodeKind::Folder,
        parent_id: None,
        sort_index: 2000,
        name: "Production".to_string(),
        profile_id: None,
        collapsed: true,
    };
    let inner = ConnectionTreeNode {
        id: Uuid::new_v4(),
        kind: ConnectionTreeNodeKind::Folder,
        parent_id: Some(outer.id),
        sort_index: 1000,
        name: "Replicas".to_string(),
        profile_id: None,
        collapsed: true,
    };
    let empty = ConnectionTreeNode {
        id: Uuid::new_v4(),
        kind: ConnectionTreeNodeKind::Folder,
        parent_id: None,
        sort_index: 1000,
        name: "Empty".to_string(),
        profile_id: None,
        collapsed: false,
    };
    let reference =
        |profile_id: Uuid, parent_id: Option<Uuid>, sort_index: i32| ConnectionTreeNode {
            id: Uuid::new_v4(),
            kind: ConnectionTreeNodeKind::ConnectionRef,
            parent_id,
            sort_index,
            name: String::new(),
            profile_id: Some(profile_id),
            collapsed: false,
        };

    let mut tree = ConnectionTree::new();
    for node in [
        outer.clone(),
        inner.clone(),
        empty,
        reference(first_profile, Some(outer.id), 3000),
        reference(second_profile, Some(outer.id), 1000),
        reference(third_profile, Some(inner.id), 7000),
        reference(fourth_profile, None, 4000),
    ] {
        tree.add_node(node);
    }

    ConnectionFoldersRepository::new(writer.dbflux_db())
        .save_tree(&tree)
        .expect("save tree");

    let reader = fresh_reader(&writer);
    let loaded = ConnectionFoldersRepository::new(reader.dbflux_db())
        .load_tree()
        .expect("load tree");

    assert!(!loaded.recovered_from_error);
    let mut expected_nodes = tree.nodes.clone();
    let mut loaded_nodes = loaded.tree.nodes.clone();
    expected_nodes.sort_by_key(|node| node.id);
    loaded_nodes.sort_by_key(|node| node.id);
    assert_eq!(loaded_nodes, expected_nodes);
    assert_eq!(loaded.tree.version, tree.version);
}

#[test]
fn governance_settings_round_trip() {
    let writer = StorageRuntime::in_memory().expect("runtime");
    let repo = writer.governance_settings();

    let settings = GovernanceSettingsDto {
        id: 1,
        mcp_enabled_by_default: 1,
        updated_at: String::new(),
    };
    let clients = vec![
        TrustedClientDto {
            id: Uuid::new_v4().to_string(),
            governance_id: 1,
            client_id: "claude-desktop".to_string(),
            name: "Claude Desktop".to_string(),
            issuer: Some("anthropic".to_string()),
            active: 1,
        },
        TrustedClientDto {
            id: Uuid::new_v4().to_string(),
            governance_id: 1,
            client_id: "retired-client".to_string(),
            name: "Retired".to_string(),
            issuer: None,
            active: 0,
        },
    ];
    let roles = vec![
        PolicyRoleDto {
            id: Uuid::new_v4().to_string(),
            governance_id: 1,
            role_id: "analyst".to_string(),
        },
        PolicyRoleDto {
            id: Uuid::new_v4().to_string(),
            governance_id: 1,
            role_id: "operator".to_string(),
        },
    ];
    let policies = vec![
        ToolPolicyDto {
            id: Uuid::new_v4().to_string(),
            governance_id: 1,
            policy_id: "read-and-ask".to_string(),
            allowed_tools: vec!["select_data".to_string(), "list_tables".to_string()],
            allowed_classes: vec!["Read".to_string(), "Metadata".to_string()],
            approval_classes: vec!["Write".to_string(), "Destructive".to_string()],
        },
        ToolPolicyDto {
            id: Uuid::new_v4().to_string(),
            governance_id: 1,
            policy_id: "deny-all".to_string(),
            allowed_tools: vec![],
            allowed_classes: vec![],
            approval_classes: vec![],
        },
    ];
    repo.upsert(&settings).expect("save settings");
    repo.replace_trusted_clients(&clients)
        .expect("save clients");
    repo.replace_policy_roles(&roles).expect("save roles");
    repo.replace_tool_policies(&policies)
        .expect("save policies");

    let reader = fresh_reader(&writer);
    let repo = reader.governance_settings();

    let loaded = repo.get().expect("settings").expect("stored settings");
    assert!(!loaded.updated_at.is_empty());
    assert_eq!(
        loaded,
        GovernanceSettingsDto {
            updated_at: loaded.updated_at.clone(),
            ..settings
        }
    );
    assert_eq!(repo.get_trusted_clients().expect("clients"), clients);
    assert_eq!(repo.get_policy_roles().expect("roles"), roles);
    // The child rows of a policy are sets: they are read back ordered by name.
    let sorted = |mut values: Vec<String>| {
        values.sort();
        values
    };
    let expected_policies: Vec<ToolPolicyDto> = policies
        .into_iter()
        .map(|policy| ToolPolicyDto {
            allowed_tools: sorted(policy.allowed_tools),
            allowed_classes: sorted(policy.allowed_classes),
            approval_classes: sorted(policy.approval_classes),
            ..policy
        })
        .collect();
    assert_eq!(
        repo.get_tool_policies().expect("policies"),
        expected_policies
    );
}

#[test]
fn dashboard_with_a_panel_of_every_kind_round_trips() {
    let writer = StorageRuntime::in_memory().expect("runtime");
    let profile_id = insert_profile(&writer);
    let chart_id = Uuid::new_v4();
    writer
        .saved_charts()
        .expect("charts repo")
        .upsert(&query_chart(chart_id, profile_id))
        .expect("save chart");

    let dashboard_id = Uuid::new_v4();
    let dashboard = DashboardDto {
        id: dashboard_id.to_string(),
        name: "Ops".to_string(),
        description: Some("on-call overview".to_string()),
        profile_id: Some(profile_id.to_string()),
        shared_time_range_preset: Some("last_6_hours".to_string()),
        shared_refresh_policy_kind: "interval".to_string(),
        shared_refresh_policy_interval_secs: Some(45),
        grid_columns: 12,
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_500_000,
    };
    let panels = vec![
        DashboardPanelDto {
            dashboard_id: dashboard_id.to_string(),
            panel_index: 0,
            panel_kind: "chart".to_string(),
            saved_chart_id: chart_id.to_string(),
            divider_markdown: None,
            inspector_metric_id: None,
            title_override: Some("Latency".to_string()),
            grid_row: 1,
            grid_column: 2,
            grid_width: 8,
            grid_height: 5,
        },
        DashboardPanelDto {
            dashboard_id: dashboard_id.to_string(),
            panel_index: 1,
            panel_kind: "divider".to_string(),
            saved_chart_id: String::new(),
            divider_markdown: Some("## Storage".to_string()),
            inspector_metric_id: None,
            title_override: Some("Section".to_string()),
            grid_row: 6,
            grid_column: 3,
            grid_width: 12,
            grid_height: 2,
        },
        DashboardPanelDto {
            dashboard_id: dashboard_id.to_string(),
            panel_index: 2,
            panel_kind: "inspector".to_string(),
            saved_chart_id: String::new(),
            divider_markdown: None,
            inspector_metric_id: Some("pg.activity".to_string()),
            title_override: Some("Sessions".to_string()),
            grid_row: 8,
            grid_column: 4,
            grid_width: 6,
            grid_height: 4,
        },
    ];

    writer
        .dashboards_repo()
        .expect("dashboards repo")
        .upsert(&dashboard)
        .expect("save dashboard");
    writer
        .dashboard_panels_repo()
        .expect("panels repo")
        .replace_panels_for_dashboard(dashboard_id, &panels)
        .expect("save panels");

    let reader = fresh_reader(&writer);
    let loaded = reader
        .dashboards_repo()
        .expect("dashboards repo")
        .get_by_id(dashboard_id)
        .expect("get")
        .expect("stored dashboard");
    // `upsert` stamps `updated_at` with the save time.
    assert!(loaded.updated_at >= dashboard.updated_at);
    assert_eq!(
        loaded,
        DashboardDto {
            updated_at: loaded.updated_at,
            ..dashboard
        }
    );
    let loaded_panels = reader
        .dashboard_panels_repo()
        .expect("panels repo")
        .list_for_dashboard(dashboard_id)
        .expect("panels");
    assert_eq!(loaded_panels, panels);
}

fn base_chart(id: Uuid, profile_id: Uuid, source_kind: &str) -> SavedChartDto {
    SavedChartDto {
        id: id.to_string(),
        name: format!("{source_kind} chart"),
        profile_id: profile_id.to_string(),
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_000_000,
        chart_kind: "stacked_bar".to_string(),
        legend_visible: 1,
        decimation_threshold: 2500,
        track_source_indices: 1,
        y_scale: "log".to_string(),
        x_axis_column_index: 3,
        x_axis_label: "Elapsed".to_string(),
        x_axis_kind: "numeric".to_string(),
        x_axis_unit: Some("ms".to_string()),
        binding_x: 2,
        binding_group_by: Some(4),
        binding_filter: Some("region = 'eu'".to_string()),
        binding_aggregation: "avg".to_string(),
        source_kind: source_kind.to_string(),
        source_query: None,
        source_collection_database: None,
        source_collection_name: None,
        source_time_window_start_ms: None,
        source_time_window_end_ms: None,
        source_time_window_language: None,
        time_range_preset: Some("last_24_hours".to_string()),
        refresh_policy_kind: "interval".to_string(),
        refresh_policy_interval_secs: Some(90),
        series: vec![
            SeriesDto {
                chart_id: id.to_string(),
                series_index: 0,
                column_index: 5,
                label: "p50".to_string(),
                color_slot: 3,
            },
            SeriesDto {
                chart_id: id.to_string(),
                series_index: 1,
                column_index: 6,
                label: "p99".to_string(),
                color_slot: 7,
            },
        ],
        binding_y: vec![
            BindingYDto {
                chart_id: id.to_string(),
                slot_index: 0,
                column_index: 5,
            },
            BindingYDto {
                chart_id: id.to_string(),
                slot_index: 1,
                column_index: 6,
            },
        ],
        metric_series: vec![],
        metric_dimensions: vec![],
        instance_metric_id: None,
    }
}

fn query_chart(id: Uuid, profile_id: Uuid) -> SavedChartDto {
    SavedChartDto {
        source_query: Some("SELECT ts, p50, p99 FROM latency".to_string()),
        ..base_chart(id, profile_id, "query")
    }
}

fn assert_chart_round_trip(build: impl FnOnce(Uuid, Uuid) -> SavedChartDto) {
    let writer = StorageRuntime::in_memory().expect("runtime");
    let profile_id = insert_profile(&writer);
    let id = Uuid::new_v4();
    let chart = build(id, profile_id);
    writer
        .saved_charts()
        .expect("charts repo")
        .upsert(&chart)
        .expect("save chart");

    let reader = fresh_reader(&writer);
    let repo = reader.saved_charts().expect("charts repo");
    let loaded = repo.get_full_chart(id).expect("get").expect("stored chart");
    // `upsert` stamps `updated_at` with the save time.
    assert!(loaded.updated_at >= chart.updated_at);
    let expected = SavedChartDto {
        updated_at: loaded.updated_at,
        ..chart
    };
    assert_eq!(loaded, expected);
    assert_eq!(repo.list().expect("list").len(), 1);
}

#[test]
fn saved_chart_with_query_source_round_trips() {
    assert_chart_round_trip(query_chart);
}

#[test]
fn saved_chart_with_collection_source_round_trips() {
    assert_chart_round_trip(|id, profile_id| SavedChartDto {
        source_collection_database: Some("telemetry".to_string()),
        source_collection_name: Some("readings".to_string()),
        source_time_window_start_ms: Some(1_700_000_000_000),
        source_time_window_end_ms: Some(1_700_003_600_000),
        source_time_window_language: Some("flux".to_string()),
        ..base_chart(id, profile_id, "collection")
    });
}

#[test]
fn saved_chart_with_metric_source_round_trips() {
    assert_chart_round_trip(|id, profile_id| SavedChartDto {
        metric_series: vec![
            MetricSeriesDto {
                chart_id: id.to_string(),
                series_index: 0,
                namespace: "AWS/EC2".to_string(),
                metric_name: "CPUUtilization".to_string(),
                period_seconds: 300,
                statistic: "p99".to_string(),
                region: Some("eu-west-1".to_string()),
                label: Some("web fleet".to_string()),
            },
            MetricSeriesDto {
                chart_id: id.to_string(),
                series_index: 1,
                namespace: "AWS/RDS".to_string(),
                metric_name: "WriteLatency".to_string(),
                period_seconds: 60,
                statistic: "Sum".to_string(),
                region: None,
                label: None,
            },
        ],
        metric_dimensions: vec![
            MetricDimensionDto {
                chart_id: id.to_string(),
                series_index: 0,
                dim_index: 0,
                dim_key: "InstanceId".to_string(),
                dim_value: "i-0abc".to_string(),
            },
            MetricDimensionDto {
                chart_id: id.to_string(),
                series_index: 0,
                dim_index: 1,
                dim_key: "AutoScalingGroup".to_string(),
                dim_value: "web".to_string(),
            },
            MetricDimensionDto {
                chart_id: id.to_string(),
                series_index: 1,
                dim_index: 0,
                dim_key: "DBInstanceIdentifier".to_string(),
                dim_value: "primary".to_string(),
            },
        ],
        ..base_chart(id, profile_id, "metric")
    });
}

#[test]
fn saved_chart_with_instance_metric_source_round_trips() {
    assert_chart_round_trip(|id, profile_id| SavedChartDto {
        instance_metric_id: Some("pg.connections".to_string()),
        ..base_chart(id, profile_id, "metric")
    });
}

#[test]
fn saved_query_in_a_folder_round_trips() {
    let writer = StorageRuntime::in_memory().expect("runtime");
    let connection_id = insert_profile(&writer);

    let folder = SavedQueryFolderDto {
        id: Uuid::new_v4().to_string(),
        parent_id: None,
        name: "Reports".to_string(),
        position: 4,
        created_at: String::new(),
        updated_at: String::new(),
    };
    let query = SavedQueryDto {
        id: Uuid::new_v4().to_string(),
        folder_id: Some(folder.id.clone()),
        name: "Monthly revenue".to_string(),
        sql: "SELECT month, sum(total) FROM orders GROUP BY month".to_string(),
        is_favorite: true,
        connection_id: Some(connection_id.to_string()),
        created_at: String::new(),
        last_used_at: String::new(),
    };
    let repo = writer.saved_queries();
    repo.create_folder(&folder).expect("save folder");
    repo.insert(&query).expect("save query");

    let reader = fresh_reader(&writer);
    let repo = reader.saved_queries();

    let loaded_folders = repo.folders().expect("folders");
    assert_eq!(loaded_folders.len(), 1);
    assert!(!loaded_folders[0].created_at.is_empty() && !loaded_folders[0].updated_at.is_empty());
    assert_eq!(
        loaded_folders[0],
        SavedQueryFolderDto {
            created_at: loaded_folders[0].created_at.clone(),
            updated_at: loaded_folders[0].updated_at.clone(),
            ..folder
        }
    );

    let loaded = repo.get(&query.id).expect("get").expect("stored query");
    assert!(!loaded.created_at.is_empty() && !loaded.last_used_at.is_empty());
    assert_eq!(
        loaded,
        SavedQueryDto {
            created_at: loaded.created_at.clone(),
            last_used_at: loaded.last_used_at.clone(),
            ..query
        }
    );
}
