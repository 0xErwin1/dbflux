//! End-to-end coverage for the saved chart tools: an agent lists, reads, creates,
//! updates and deletes the charts of one connection, and the rows of a real
//! `dbflux.db` are checked after each call.

use super::*;
use dbflux_core::EgressMode;
use dbflux_mcp_server::state::ServerState as State;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::connection_profiles::ConnectionProfileDto;
use dbflux_storage::repositories::viz_dashboard_panels::DashboardPanelDto;
use dbflux_storage::repositories::viz_dashboards::DashboardDto;
use dbflux_storage::repositories::viz_saved_charts::{SavedChartDto, SavedChartsRepository};

/// A store with two SQLite profiles, both assigned to the agent.
struct Fixture {
    agent: Agent,
    connection_id: String,
    other_connection_id: String,
    store: StorageRuntime,
    _directory: tempfile::TempDir,
}

#[derive(Default)]
struct Options {
    role: Option<&'static str>,
    read_only: bool,
    headless: bool,
}

#[expect(
    clippy::expect_used,
    reason = "fixture construction: a failed store or assignment must abort the test"
)]
async fn fixture(options: Options) -> Fixture {
    let role = options.role.unwrap_or(ALLOW_ALL_ROLE);
    let directory = tempfile::tempdir().expect("temp dir");
    let db_path = directory.path().join("dbflux.db");
    let store = StorageRuntime::for_path(db_path.clone()).expect("storage");

    let mut profile = sqlite_profile(&directory);
    profile.read_only_flag = options.read_only;
    let other = ConnectionProfile::new("other", profile.config.clone());

    for stored in [&profile, &other] {
        let mut dto = ConnectionProfileDto::new(stored.id, stored.name.clone());
        dto.read_only = stored.read_only_flag;
        store
            .connection_profiles()
            .insert(&dto)
            .expect("store the profile");
    }

    let connection_id = profile.id.to_string();
    let other_connection_id = other.id.to_string();

    let mut state: State = build_state(role, Some((sqlite_driver(), profile)));
    state.profile_manager.write().await.add(other);
    state.profile_store_path = Some(db_path);
    if options.headless {
        state.egress = EgressMode::Daemon(None);
    }
    state
        .runtime
        .write()
        .await
        .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
            connection_id: other_connection_id.clone(),
            assignments: vec![ConnectionPolicyAssignment {
                actor_id: AGENT.to_string(),
                scope: PolicyBindingScope {
                    connection_id: other_connection_id.clone(),
                },
                role_ids: vec![role.to_string()],
                policy_ids: vec![],
            }],
        })
        .expect("assign the second connection");

    Fixture {
        agent: serve_agent(state).await,
        connection_id,
        other_connection_id,
        store,
        _directory: directory,
    }
}

#[expect(
    clippy::expect_used,
    reason = "test harness: an unreadable store must abort the calling test"
)]
impl Fixture {
    fn repository(&self) -> SavedChartsRepository {
        self.store.saved_charts().expect("open the repository")
    }

    fn rows(&self) -> Vec<SavedChartDto> {
        self.repository().list().expect("list the stored charts")
    }

    fn create_arguments(&self) -> Value {
        json!({
            "connection_id": self.connection_id,
            "name": "Requests",
            "query": "SELECT at, total, failed FROM requests",
            "chart_kind": "bar",
            "x_column": 0,
            "y_columns": [1, 2],
        })
    }

    async fn create(&self) -> Value {
        self.agent
            .call_json("create_saved_chart", self.create_arguments())
            .await
    }

    async fn error(&self, tool: &str, arguments: Value) -> String {
        tool_error(&self.agent, tool, arguments).await
    }

    fn reference(&self, chart: &Value) -> Value {
        json!({ "connection_id": self.connection_id, "chart_id": chart["chart_id"] })
    }

    fn versioned(&self, chart: &Value, base_version: &Value) -> Value {
        json!({
            "connection_id": self.connection_id,
            "chart_id": chart["chart_id"],
            "base_version": base_version,
        })
    }
}

fn with(mut arguments: Value, key: &str, value: Value) -> Value {
    if let Value::Object(fields) = &mut arguments {
        fields.insert(key.to_string(), value);
    }
    arguments
}

/// A chart the app saved from a metric source, which the tools cannot create.
fn metric_chart(id: uuid::Uuid, connection_id: &str) -> SavedChartDto {
    SavedChartDto {
        id: id.to_string(),
        name: "Latency".to_string(),
        profile_id: connection_id.to_string(),
        created_at: 1,
        updated_at: 1,
        chart_kind: "line".to_string(),
        legend_visible: 0,
        decimation_threshold: 10_000,
        track_source_indices: 0,
        y_scale: "linear".to_string(),
        x_axis_column_index: 0,
        x_axis_label: String::new(),
        x_axis_kind: "time".to_string(),
        x_axis_unit: None,
        binding_x: 0,
        binding_group_by: None,
        binding_filter: None,
        binding_aggregation: "none".to_string(),
        source_kind: "metric".to_string(),
        source_query: None,
        source_collection_database: None,
        source_collection_name: None,
        source_time_window_start_ms: None,
        source_time_window_end_ms: None,
        source_time_window_language: None,
        time_range_preset: None,
        refresh_policy_kind: "off".to_string(),
        refresh_policy_interval_secs: None,
        series: vec![],
        binding_y: vec![],
        metric_series: vec![],
        metric_dimensions: vec![],
        instance_metric_id: Some("pg.cache_hit_ratio".to_string()),
    }
}

fn dashboard(id: uuid::Uuid, connection_id: &str) -> DashboardDto {
    DashboardDto {
        id: id.to_string(),
        name: "Board".to_string(),
        description: None,
        profile_id: Some(connection_id.to_string()),
        shared_time_range_preset: None,
        shared_refresh_policy_kind: "off".to_string(),
        shared_refresh_policy_interval_secs: None,
        grid_columns: 12,
        created_at: 1,
        updated_at: 1,
    }
}

fn chart_panel(dashboard_id: uuid::Uuid, chart_id: uuid::Uuid) -> DashboardPanelDto {
    DashboardPanelDto {
        dashboard_id: dashboard_id.to_string(),
        panel_index: 0,
        panel_kind: "chart".to_string(),
        saved_chart_id: chart_id.to_string(),
        divider_markdown: None,
        inspector_metric_id: None,
        title_override: None,
        grid_row: 0,
        grid_column: 0,
        grid_width: 6,
        grid_height: 4,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn create_stores_the_chart_and_returns_it() {
    let fixture = fixture(Options::default()).await;

    let created = fixture.create().await;

    let rows = fixture.rows();
    assert_eq!(rows.len(), 1, "{created}");
    let row = &rows[0];
    assert_eq!(created["chart_id"], json!(row.id));
    assert_eq!(created["updated_at"], json!(row.updated_at));
    assert_eq!(row.profile_id, fixture.connection_id);
    assert_eq!(row.name, "Requests");
    assert_eq!(row.chart_kind, "bar");
    assert_eq!(row.source_kind, "query");
    assert_eq!(
        row.source_query.as_deref(),
        Some("SELECT at, total, failed FROM requests")
    );
    assert_eq!((row.binding_x, row.x_axis_column_index), (0, 0));
    assert_eq!(row.x_axis_kind, "time");
    assert_eq!(row.refresh_policy_kind, "off");
    assert_eq!(row.time_range_preset, None);
    assert_eq!(row.legend_visible, 1);
    let bound: Vec<i64> = row.binding_y.iter().map(|y| y.column_index).collect();
    assert_eq!(bound, vec![1, 2]);
    let series: Vec<(i64, i64)> = row
        .series
        .iter()
        .map(|series| (series.column_index, series.color_slot))
        .collect();
    assert_eq!(series, vec![(1, 0), (2, 1)]);
    assert_eq!(created["y_columns"], json!([1, 2]));
    assert_eq!(
        created["source"],
        json!({ "kind": "query", "query": "SELECT at, total, failed FROM requests" })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn list_and_get_answer_only_for_the_connection_of_the_chart() {
    let fixture = fixture(Options::default()).await;
    let created = fixture.create().await;

    let listed = fixture
        .agent
        .call_json(
            "list_saved_charts",
            json!({ "connection_id": fixture.connection_id }),
        )
        .await;
    assert_eq!(
        listed["charts"],
        json!([{
            "chart_id": created["chart_id"],
            "name": "Requests",
            "source_kind": "query",
            "chart_kind": "bar",
            "updated_at": created["updated_at"],
        }])
    );

    let read = fixture
        .agent
        .call_json("get_saved_chart", fixture.reference(&created))
        .await;
    assert_eq!(read, created);

    let other = fixture
        .agent
        .call_json(
            "list_saved_charts",
            json!({ "connection_id": fixture.other_connection_id }),
        )
        .await;
    assert_eq!(other["charts"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chart_of_another_connection_is_answered_like_a_missing_one() {
    let fixture = fixture(Options::default()).await;
    let created = fixture.create().await;
    let chart_id = created["chart_id"]
        .as_str()
        .expect("a chart id")
        .to_string();
    let missing = uuid::Uuid::new_v4().to_string();

    for tool in [
        "get_saved_chart",
        "update_saved_chart",
        "delete_saved_chart",
    ] {
        let mut answers = Vec::new();
        for id in [&chart_id, &missing] {
            let mut arguments = json!({
                "connection_id": fixture.other_connection_id,
                "chart_id": id,
            });
            if tool != "get_saved_chart" {
                arguments = with(arguments, "base_version", created["updated_at"].clone());
            }
            if tool == "update_saved_chart" {
                arguments = with(arguments, "name", json!("Taken"));
            }
            answers.push(
                fixture
                    .error(tool, arguments)
                    .await
                    .replace(id.as_str(), "<id>"),
            );
        }

        assert_eq!(answers[0], answers[1], "{tool}");
        assert!(answers[0].contains("not found"), "{tool}: {}", answers[0]);
    }

    assert_eq!(fixture.rows()[0].name, "Requests");
}

#[tokio::test(flavor = "multi_thread")]
async fn update_changes_what_is_named_and_keeps_the_rest_and_the_panels() {
    let fixture = fixture(Options::default()).await;
    let created = fixture.create().await;
    let chart_id: uuid::Uuid = created["chart_id"]
        .as_str()
        .and_then(|id| id.parse().ok())
        .expect("a chart id");

    let dashboard_id = uuid::Uuid::new_v4();
    let dashboards = fixture.store.dashboards_repo().expect("dashboards");
    let panels = fixture.store.dashboard_panels_repo().expect("panels");
    dashboards
        .upsert_with_panels(
            &dashboard(dashboard_id, &fixture.connection_id),
            &[chart_panel(dashboard_id, chart_id)],
        )
        .expect("store the dashboard");

    let updated = fixture
        .agent
        .call_json(
            "update_saved_chart",
            with(
                with(
                    fixture.versioned(&created, &created["updated_at"]),
                    "name",
                    json!("Errors"),
                ),
                "y_columns",
                json!([2]),
            ),
        )
        .await;

    let row = &fixture.rows()[0];
    assert_eq!(row.name, "Errors");
    assert_eq!(row.chart_kind, "bar");
    assert_eq!(
        row.source_query.as_deref(),
        Some("SELECT at, total, failed FROM requests")
    );
    assert_eq!(row.binding_y.len(), 1);
    assert_eq!(row.series.len(), 1);
    assert_eq!(row.created_at, created["created_at"].as_i64().unwrap_or(-1));
    assert!(updated["updated_at"].as_i64() > created["updated_at"].as_i64());
    assert_eq!(updated["updated_at"], json!(row.updated_at));

    let stored_panels = panels
        .list_for_dashboard(dashboard_id)
        .expect("list the panels");
    assert_eq!(stored_panels.len(), 1);
    assert_eq!(stored_panels[0].saved_chart_id, chart_id.to_string());
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_removes_the_chart() {
    let fixture = fixture(Options::default()).await;
    let created = fixture.create().await;

    let deleted = fixture
        .agent
        .call_json(
            "delete_saved_chart",
            fixture.versioned(&created, &created["updated_at"]),
        )
        .await;

    assert_eq!(
        deleted,
        json!({ "deleted": true, "chart_id": created["chart_id"] })
    );
    assert!(fixture.rows().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_is_not_a_read_is_refused_on_create_and_update() {
    let fixture = fixture(Options::default()).await;

    let refused = fixture
        .error(
            "create_saved_chart",
            with(
                fixture.create_arguments(),
                "query",
                json!("DELETE FROM requests"),
            ),
        )
        .await;
    assert!(refused.contains("query"), "{refused}");
    assert!(refused.contains("destructive"), "{refused}");
    assert!(fixture.rows().is_empty());

    let created = fixture.create().await;
    let before = fixture.rows();
    let refused = fixture
        .error(
            "update_saved_chart",
            with(
                fixture.versioned(&created, &created["updated_at"]),
                "query",
                json!("UPDATE requests SET total = 0"),
            ),
        )
        .await;
    assert!(refused.contains("write"), "{refused}");
    assert_eq!(fixture.rows(), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_base_version_is_refused_on_update_and_delete() {
    let fixture = fixture(Options::default()).await;
    let created = fixture.create().await;
    let stale = json!(created["updated_at"].as_i64().unwrap_or_default() - 1);
    let before = fixture.rows();

    for (tool, arguments) in [
        (
            "update_saved_chart",
            with(fixture.versioned(&created, &stale), "name", json!("Errors")),
        ),
        ("delete_saved_chart", fixture.versioned(&created, &stale)),
    ] {
        let refused = fixture.error(tool, arguments).await;
        assert!(refused.contains("base_version"), "{tool}: {refused}");
        assert_eq!(fixture.rows(), before, "{tool}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_inputs_name_the_field_and_change_nothing() {
    let fixture = fixture(Options::default()).await;
    let cases = [
        ("name", json!("  ")),
        ("query", json!("")),
        ("chart_kind", json!("donut")),
        ("x_column", json!(-1)),
        ("y_columns", json!([])),
        ("y_columns", json!([-2])),
        ("y_columns", json!([0, 1])),
        ("y_columns", json!([1, 1])),
    ];

    for (field, value) in cases {
        let refused = fixture
            .error(
                "create_saved_chart",
                with(fixture.create_arguments(), field, value.clone()),
            )
            .await;
        assert!(refused.contains(field), "{field}={value}: {refused}");
        assert!(fixture.rows().is_empty(), "{field}={value}");
    }

    let created = fixture.create().await;
    let before = fixture.rows();
    let refused = fixture
        .error(
            "update_saved_chart",
            with(
                fixture.versioned(&created, &created["updated_at"]),
                "y_columns",
                json!([]),
            ),
        )
        .await;
    assert!(refused.contains("y_columns"), "{refused}");
    assert_eq!(fixture.rows(), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chart_of_another_source_is_listed_renamed_and_deleted_but_not_redefined() {
    let fixture = fixture(Options::default()).await;
    let id = uuid::Uuid::new_v4();
    fixture
        .repository()
        .upsert(&metric_chart(id, &fixture.connection_id))
        .expect("store a metric chart");

    let read = fixture
        .agent
        .call_json(
            "get_saved_chart",
            json!({ "connection_id": fixture.connection_id, "chart_id": id.to_string() }),
        )
        .await;
    assert_eq!(
        read["source"],
        json!({ "kind": "instance_metric", "metric_id": "pg.cache_hit_ratio" })
    );

    let refused = fixture
        .error(
            "update_saved_chart",
            with(
                fixture.versioned(&read, &read["updated_at"]),
                "query",
                json!("SELECT 1"),
            ),
        )
        .await;
    assert!(refused.contains("query"), "{refused}");

    let renamed = fixture
        .agent
        .call_json(
            "update_saved_chart",
            with(
                fixture.versioned(&read, &read["updated_at"]),
                "name",
                json!("Cache"),
            ),
        )
        .await;
    assert_eq!(renamed["source"], read["source"]);
    assert_eq!(fixture.rows()[0].name, "Cache");

    fixture
        .agent
        .call_json(
            "delete_saved_chart",
            fixture.versioned(&renamed, &renamed["updated_at"]),
        )
        .await;
    assert!(fixture.rows().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_policy_that_does_not_list_the_tool_denies_it() {
    let fixture = fixture(Options {
        role: Some(READ_ONLY_ROLE),
        ..Options::default()
    })
    .await;

    let denied = fixture
        .error("create_saved_chart", fixture.create_arguments())
        .await;

    assert!(!denied.is_empty());
    assert!(fixture.rows().is_empty());
    let listed = fixture
        .agent
        .call_json(
            "list_saved_charts",
            json!({ "connection_id": fixture.connection_id }),
        )
        .await;
    assert_eq!(listed["charts"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_profile_denies_creating() {
    let fixture = fixture(Options {
        read_only: true,
        ..Options::default()
    })
    .await;

    let denied = fixture
        .error("create_saved_chart", fixture.create_arguments())
        .await;

    assert!(denied.contains("read-only"), "{denied}");
    assert!(fixture.rows().is_empty());

    let denied = fixture
        .error(
            "update_saved_chart",
            json!({
                "connection_id": fixture.connection_id,
                "chart_id": uuid::Uuid::new_v4().to_string(),
                "base_version": 1,
            }),
        )
        .await;
    assert!(
        denied.contains("read-only"),
        "the refusal comes before the chart is looked up: {denied}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_policy_that_asks_runs_the_call_after_approval() {
    let fixture = fixture(Options {
        role: Some(ADMIN_ROLE),
        ..Options::default()
    })
    .await;

    let created = fixture
        .agent
        .call_json_with_approval("create_saved_chart", fixture.create_arguments())
        .await;
    assert_eq!(fixture.rows().len(), 1);

    fixture
        .agent
        .call_json_with_approval(
            "delete_saved_chart",
            fixture.versioned(&created, &created["updated_at"]),
        )
        .await;
    assert!(fixture.rows().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_audit_record_names_the_chart_and_the_base_version() {
    let fixture = fixture(Options::default()).await;
    let created = fixture.create().await;
    fixture
        .agent
        .call_json(
            "delete_saved_chart",
            fixture.versioned(&created, &created["updated_at"]),
        )
        .await;

    let events = fixture
        .agent
        .runtime
        .read()
        .await
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
        .expect("query the audit log");
    let details = |tool: &str| -> Value {
        events
            .iter()
            .filter(|event| event.object_id.as_deref() == Some(tool))
            .filter_map(|event| event.details_json.as_deref())
            .filter_map(|details| serde_json::from_str::<Value>(details).ok())
            .find(|details| details.get("chart_id").is_some())
            .unwrap_or(Value::Null)
    };

    assert_eq!(
        details("create_saved_chart")["chart_id"],
        created["chart_id"]
    );
    assert_eq!(
        details("delete_saved_chart")["chart_id"],
        created["chart_id"]
    );
    assert_eq!(
        details("delete_saved_chart")["base_version"],
        created["updated_at"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_headless_server_neither_lists_nor_runs_the_chart_tools() {
    let fixture = fixture(Options {
        headless: true,
        ..Options::default()
    })
    .await;

    let tools = fixture.agent.tools().await;
    assert!(tools.iter().any(|tool| tool.name == "list_connections"));
    assert!(
        !tools.iter().any(|tool| tool.name.contains("saved_chart")),
        "the chart tools are listed"
    );

    let refused = fixture
        .error("create_saved_chart", fixture.create_arguments())
        .await;
    assert!(refused.contains("headless"), "{refused}");
    assert!(fixture.rows().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_refused_before_it_is_authorized_is_audited_without_its_query() {
    let fixture = fixture(Options::default()).await;
    let created = fixture.create().await;
    let stale = json!(created["updated_at"].as_i64().unwrap_or_default() - 1);

    fixture
        .error(
            "create_saved_chart",
            with(
                fixture.create_arguments(),
                "query",
                json!("DELETE FROM requests"),
            ),
        )
        .await;
    fixture
        .error(
            "create_saved_chart",
            with(fixture.create_arguments(), "name", json!("")),
        )
        .await;
    for (base_version, field, value) in [
        (&stale, "name", json!("Errors")),
        (
            &created["updated_at"],
            "query",
            json!("DELETE FROM requests"),
        ),
    ] {
        fixture
            .error(
                "update_saved_chart",
                with(fixture.versioned(&created, base_version), field, value),
            )
            .await;
    }

    let runtime = fixture.agent.runtime.read().await;
    let failed: Vec<_> = runtime
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
        .expect("query the audit log")
        .into_iter()
        .filter(|event| event.action.as_deref() == Some("mcp_tool_execute_failed"))
        .collect();
    let target = |event: &dbflux_storage::repositories::audit::AuditEventDto| -> Value {
        serde_json::from_str(event.details_json.as_deref().unwrap_or("null")).unwrap_or(Value::Null)
    };

    let of_tool = |tool: &str| -> Vec<Value> {
        failed
            .iter()
            .filter(|event| event.object_id.as_deref() == Some(tool))
            .map(target)
            .collect()
    };
    assert_eq!(of_tool("create_saved_chart").len(), 2, "{failed:#?}");
    let updates = of_tool("update_saved_chart");
    assert_eq!(updates.len(), 2, "{failed:#?}");
    for base_version in [&stale, &created["updated_at"]] {
        assert!(
            updates.iter().any(|details| {
                details["chart_id"] == created["chart_id"]
                    && details["base_version"] == *base_version
            }),
            "{updates:#?}"
        );
    }
    assert!(
        !format!("{failed:?}").contains("DELETE FROM"),
        "the query stays out of the audit log: {failed:#?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chart_over_a_collection_or_metrics_is_described_in_full() {
    use dbflux_storage::repositories::viz_saved_chart_source_metric_dimensions::MetricDimensionDto;
    use dbflux_storage::repositories::viz_saved_chart_source_metric_series::MetricSeriesDto;

    let fixture = fixture(Options::default()).await;
    let collection_id = uuid::Uuid::new_v4();
    let metrics_id = uuid::Uuid::new_v4();
    let metric = |series_index: i64, name: &str| MetricSeriesDto {
        chart_id: metrics_id.to_string(),
        series_index,
        namespace: "AWS/RDS".to_string(),
        metric_name: name.to_string(),
        period_seconds: 60,
        statistic: "Average".to_string(),
        region: Some("eu-west-1".to_string()),
        label: Some(name.to_lowercase()),
    };
    let dimension = |series_index: i64, value: &str| MetricDimensionDto {
        chart_id: metrics_id.to_string(),
        series_index,
        dim_index: 0,
        dim_key: "Instance".to_string(),
        dim_value: value.to_string(),
    };
    fixture
        .repository()
        .upsert(&SavedChartDto {
            source_kind: "collection".to_string(),
            source_collection_database: Some("logs".to_string()),
            source_collection_name: Some("app".to_string()),
            source_time_window_start_ms: Some(10),
            source_time_window_end_ms: Some(20),
            source_time_window_language: Some("cwli".to_string()),
            instance_metric_id: None,
            ..metric_chart(collection_id, &fixture.connection_id)
        })
        .expect("store a collection chart");
    fixture
        .repository()
        .upsert(&SavedChartDto {
            metric_series: vec![metric(0, "CPU"), metric(1, "Memory")],
            metric_dimensions: vec![dimension(0, "a"), dimension(1, "b")],
            instance_metric_id: None,
            ..metric_chart(metrics_id, &fixture.connection_id)
        })
        .expect("store a metric chart");

    let mut sources = Vec::new();
    for id in [collection_id, metrics_id] {
        let chart = fixture
            .agent
            .call_json(
                "get_saved_chart",
                json!({ "connection_id": fixture.connection_id, "chart_id": id.to_string() }),
            )
            .await;
        sources.push(chart["source"].clone());
    }

    let described = |name: &str, label: &str, instance: &str| {
        json!({
            "namespace": "AWS/RDS",
            "metric_name": name,
            "statistic": "Average",
            "period_seconds": 60,
            "region": "eu-west-1",
            "label": label,
            "dimensions": [{ "name": "Instance", "value": instance }],
        })
    };
    assert_eq!(
        sources,
        [
            json!({
                "kind": "collection",
                "database": "logs",
                "collection": "app",
                "time_window": { "start_ms": 10, "end_ms": 20, "language": "cwli" },
            }),
            json!({
                "kind": "metric",
                "metrics": [described("CPU", "cpu", "a"), described("Memory", "memory", "b")],
            }),
        ]
    );
}
