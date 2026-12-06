#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use crate::saved_chart_manager::*;
use dbflux_components::chart::{
    AggKind, AxisKind, AxisSpec, BindingSpec, ChartKind, ChartSpec, SeriesSpec, YScale,
};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use std::sync::Arc;

fn temp_storage() -> StorageRuntime {
    StorageRuntime::in_memory().unwrap()
}

/// Insert a row into `cfg_connection_profiles` so FK constraints on
/// `viz_saved_charts.profile_id` are satisfied during tests.
fn insert_test_profile(runtime: &StorageRuntime, profile_id: Uuid) {
    test_support::insert_connection_profile(runtime, &profile_id.to_string(), "test-profile")
        .expect("insert test profile");
}

fn sample_chart(name: &str, profile_id: Uuid) -> SavedChart {
    let now = Utc::now();
    SavedChart {
        id: Uuid::new_v4(),
        name: name.to_string(),
        profile_id,
        source: SavedChartSource::Query {
            query: "SELECT 1".to_string(),
        },
        chart_spec: ChartSpec {
            kind: ChartKind::Line,
            x_axis: AxisSpec {
                column_index: 0,
                label: "ts".to_string(),
                kind: AxisKind::Time,
                unit: None,
            },
            series: vec![SeriesSpec {
                column_index: 1,
                label: "value".to_string(),
                color_slot: 0,
                group_value: None,
            }],
            legend_visible: false,
            decimation_threshold: 10_000,
            binding: BindingSpec {
                x: 0,
                y: vec![1],
                group_by: None,
                filter: None,
                aggregation: AggKind::None,
            },
            track_source_indices: false,
            y_scale: YScale::Linear,
        },
        bindings: BindingSpec {
            x: 0,
            y: vec![1],
            group_by: None,
            filter: None,
            aggregation: AggKind::None,
        },
        time_range_preset: None,
        refresh_policy: SavedChartRefreshPolicy::Off,
        created_at: now,
        updated_at: now,
    }
}

/// Design test #29: upsert writes through and updates the in-memory cache.
/// Reconstructing the manager from the same DB connection confirms
/// persistence.
#[test]
fn test_upsert_writes_through_and_updates_cache() {
    let rt = temp_storage();
    let repo = Arc::new(
        rt.shared_repositories()
            .expect("shared repositories should open in test")
            .saved_charts,
    );

    let profile_id = Uuid::new_v4();
    insert_test_profile(&rt, profile_id);
    let chart = sample_chart("my chart", profile_id);
    let chart_id = chart.id;

    let mut manager = SavedChartManager::new(Arc::clone(&repo));
    manager
        .upsert(chart)
        .expect("upsert should persist the chart");

    // In-memory cache contains the chart.
    assert_eq!(manager.all_charts().len(), 1);
    assert_eq!(manager.all_charts()[0].id, chart_id);

    // Reconstruct from same repo — should also see the chart.
    let manager2 = SavedChartManager::new(Arc::clone(&repo));
    assert_eq!(
        manager2.all_charts().len(),
        1,
        "write-through: reload sees chart"
    );
    assert_eq!(manager2.all_charts()[0].id, chart_id);
}

/// Design test #30: empty database yields empty cache; no JSON fallback.
#[test]
fn test_empty_database_yields_empty_cache() {
    let rt = temp_storage();
    let repo = Arc::new(
        rt.shared_repositories()
            .expect("shared repositories should open in test")
            .saved_charts,
    );
    let manager = SavedChartManager::new(repo);
    assert!(
        manager.all_charts().is_empty(),
        "fresh DB must yield empty cache"
    );
}

fn sample_metric_chart(name: &str, profile_id: Uuid) -> SavedChart {
    let now = Utc::now();
    SavedChart {
        id: Uuid::new_v4(),
        name: name.to_string(),
        profile_id,
        source: SavedChartSource::Metric {
            series: vec![MetricSeries {
                namespace: "AWS/EC2".to_string(),
                metric_name: "CPUUtilization".to_string(),
                dimensions: vec![
                    ("InstanceId".to_string(), "i-12345".to_string()),
                    ("Region".to_string(), "us-east-1".to_string()),
                ],
                period_seconds: 300,
                statistic: "Average".to_string(),
                region: Some("us-east-1".to_string()),
                label: None,
            }],
        },
        chart_spec: ChartSpec {
            kind: ChartKind::Line,
            x_axis: AxisSpec {
                column_index: 0,
                label: "ts".to_string(),
                kind: AxisKind::Time,
                unit: None,
            },
            series: vec![],
            legend_visible: false,
            decimation_threshold: 10_000,
            binding: BindingSpec::default(),
            track_source_indices: false,
            y_scale: YScale::Linear,
        },
        bindings: BindingSpec::default(),
        time_range_preset: None,
        refresh_policy: SavedChartRefreshPolicy::Off,
        created_at: now,
        updated_at: now,
    }
}

// ---- rename_chart -------------------------------------------------------

#[test]
fn test_rename_chart_updates_name_in_cache() {
    let rt = temp_storage();
    let repo = Arc::new(
        rt.shared_repositories()
            .expect("shared repositories should open in test")
            .saved_charts,
    );
    let profile_id = Uuid::new_v4();
    insert_test_profile(&rt, profile_id);

    let chart = sample_chart("Original", profile_id);
    let id = chart.id;
    let mut mgr = SavedChartManager::new(Arc::clone(&repo));
    mgr.upsert(chart).expect("upsert should persist the chart");

    mgr.rename_chart(id, "Renamed".to_string()).unwrap();

    assert_eq!(mgr.chart_by_id(id).unwrap().name, "Renamed");

    // Verify persistence by reloading.
    let mgr2 = SavedChartManager::new(repo);
    assert_eq!(mgr2.chart_by_id(id).unwrap().name, "Renamed");
}

#[test]
fn test_rename_chart_not_found_returns_err() {
    let rt = temp_storage();
    let repo = Arc::new(
        rt.shared_repositories()
            .expect("shared repositories should open in test")
            .saved_charts,
    );
    let mut mgr = SavedChartManager::new(repo);
    let result = mgr.rename_chart(Uuid::new_v4(), "X".to_string());
    assert!(result.is_err());
}

// ---- delete_chart -------------------------------------------------------

#[test]
fn test_delete_chart_removes_from_cache_and_storage() {
    let rt = temp_storage();
    let repo = Arc::new(
        rt.shared_repositories()
            .expect("shared repositories should open in test")
            .saved_charts,
    );
    let profile_id = Uuid::new_v4();
    insert_test_profile(&rt, profile_id);

    let chart = sample_chart("ToDelete", profile_id);
    let id = chart.id;
    let mut mgr = SavedChartManager::new(Arc::clone(&repo));
    mgr.upsert(chart).expect("upsert should persist the chart");
    assert_eq!(mgr.all_charts().len(), 1);

    mgr.delete_chart(id).unwrap();

    assert!(mgr.chart_by_id(id).is_none());
    assert!(mgr.all_charts().is_empty());

    // Verify not in storage either.
    let mgr2 = SavedChartManager::new(repo);
    assert!(mgr2.all_charts().is_empty());
}

// ---- duplicate_chart ----------------------------------------------------

#[test]
fn test_duplicate_chart_creates_copy_with_copy_of_prefix() {
    let rt = temp_storage();
    let repo = Arc::new(
        rt.shared_repositories()
            .expect("shared repositories should open in test")
            .saved_charts,
    );
    let profile_id = Uuid::new_v4();
    insert_test_profile(&rt, profile_id);

    let chart = sample_chart("Original", profile_id);
    let orig_id = chart.id;
    let mut mgr = SavedChartManager::new(Arc::clone(&repo));
    mgr.upsert(chart).expect("upsert should persist the chart");

    let dup_id = mgr.duplicate_chart(orig_id).unwrap();

    assert_ne!(orig_id, dup_id);
    let dup = mgr.chart_by_id(dup_id).unwrap();
    assert_eq!(dup.name, "Copy of Original");
    assert_eq!(dup.profile_id, profile_id);

    // Both must appear in storage.
    let mgr2 = SavedChartManager::new(repo);
    assert_eq!(mgr2.all_charts().len(), 2);
}

#[test]
fn test_duplicate_chart_not_found_returns_err() {
    let rt = temp_storage();
    let repo = Arc::new(
        rt.shared_repositories()
            .expect("shared repositories should open in test")
            .saved_charts,
    );
    let mut mgr = SavedChartManager::new(repo);
    let result = mgr.duplicate_chart(Uuid::new_v4());
    assert!(result.is_err());
}

/// End-to-end integration: metric source upsert → reload → verify all fields
/// including dimensions order.
#[test]
fn test_metric_source_roundtrip_via_manager() {
    let rt = temp_storage();
    let repo = Arc::new(
        rt.shared_repositories()
            .expect("shared repositories should open in test")
            .saved_charts,
    );

    let profile_id = Uuid::new_v4();
    insert_test_profile(&rt, profile_id);

    let chart = sample_metric_chart("my-metric", profile_id);
    let chart_id = chart.id;

    let mut manager = SavedChartManager::new(Arc::clone(&repo));
    manager
        .upsert(chart)
        .expect("upsert should persist the chart");

    // Reload from storage.
    let manager2 = SavedChartManager::new(Arc::clone(&repo));
    assert_eq!(manager2.all_charts().len(), 1);
    let loaded = &manager2.all_charts()[0];
    assert_eq!(loaded.id, chart_id);
    assert!(loaded.is_metric_source());

    if let SavedChartSource::Metric { series } = &loaded.source {
        assert_eq!(series.len(), 1);
        let s = &series[0];
        assert_eq!(s.namespace, "AWS/EC2");
        assert_eq!(s.metric_name, "CPUUtilization");
        assert_eq!(s.dimensions.len(), 2);
        assert_eq!(
            s.dimensions[0],
            ("InstanceId".to_string(), "i-12345".to_string())
        );
        assert_eq!(
            s.dimensions[1],
            ("Region".to_string(), "us-east-1".to_string())
        );
        assert_eq!(s.period_seconds, 300);
        assert_eq!(s.statistic, "Average");
        assert_eq!(s.region.as_deref(), Some("us-east-1"));
    } else {
        panic!("expected Metric variant after reload");
    }
}

#[test]
fn test_saved_chart_instance_metric_source_roundtrip() {
    let rt = temp_storage();
    let repo = Arc::new(
        rt.shared_repositories()
            .expect("shared repositories should open in test")
            .saved_charts,
    );

    let profile_id = Uuid::new_v4();
    insert_test_profile(&rt, profile_id);

    let now = Utc::now();
    let chart = SavedChart {
        id: Uuid::new_v4(),
        name: "instance-metric-chart".to_string(),
        profile_id,
        source: SavedChartSource::InstanceMetric {
            metric_id: "pg.cache_hit_ratio".to_string(),
        },
        chart_spec: ChartSpec {
            kind: ChartKind::Line,
            x_axis: AxisSpec {
                column_index: 0,
                label: "ts".to_string(),
                kind: AxisKind::Time,
                unit: None,
            },
            series: vec![SeriesSpec {
                column_index: 1,
                label: "value".to_string(),
                color_slot: 0,
                group_value: None,
            }],
            legend_visible: false,
            decimation_threshold: 10_000,
            binding: BindingSpec {
                x: 0,
                y: vec![1],
                group_by: None,
                filter: None,
                aggregation: AggKind::None,
            },
            track_source_indices: false,
            y_scale: YScale::Linear,
        },
        bindings: BindingSpec {
            x: 0,
            y: vec![1],
            group_by: None,
            filter: None,
            aggregation: AggKind::None,
        },
        time_range_preset: None,
        refresh_policy: SavedChartRefreshPolicy::Off,
        created_at: now,
        updated_at: now,
    };
    let chart_id = chart.id;

    let mut manager = SavedChartManager::new(Arc::clone(&repo));
    manager
        .upsert(chart)
        .expect("upsert should persist the chart");

    let manager2 = SavedChartManager::new(Arc::clone(&repo));
    assert_eq!(manager2.all_charts().len(), 1);
    let loaded = &manager2.all_charts()[0];
    assert_eq!(loaded.id, chart_id);

    if let SavedChartSource::InstanceMetric { metric_id } = &loaded.source {
        assert_eq!(metric_id, "pg.cache_hit_ratio");
    } else {
        panic!(
            "expected InstanceMetric variant after reload, got: {:?}",
            loaded.source
        );
    }
}
