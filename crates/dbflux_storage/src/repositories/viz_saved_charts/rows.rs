//! The statements that write one chart, shared by every write of the repository.
//! Each function runs inside the caller's transaction.

use rusqlite::Connection;

use super::{SavedChartDto, sqlite_err};
use crate::error::StorageError;

macro_rules! insert_sql {
    ($verb:literal) => {
        concat!(
            $verb,
            " INTO viz_saved_charts
                 (id, name, profile_id, created_at, updated_at,
                  chart_kind, legend_visible, decimation_threshold,
                  track_source_indices, y_scale,
                  x_axis_column_index, x_axis_label, x_axis_kind, x_axis_unit,
                  binding_x, binding_group_by, binding_filter, binding_aggregation,
                  source_kind, source_query,
                  source_collection_database, source_collection_name,
                  source_time_window_start_ms, source_time_window_end_ms,
                  source_time_window_language,
                  time_range_preset, refresh_policy_kind, refresh_policy_interval_secs)
             VALUES
                 (?1, ?2, ?3, ?4, ?5,
                  ?6, ?7, ?8, ?9, ?10,
                  ?11, ?12, ?13, ?14,
                  ?15, ?16, ?17, ?18,
                  ?19, ?20,
                  ?21, ?22, ?23, ?24, ?25,
                  ?26, ?27, ?28)"
        )
    };
}

pub(super) const INSERT: &str = insert_sql!("INSERT");

pub(super) const INSERT_OR_REPLACE: &str = insert_sql!("INSERT OR REPLACE");

/// Takes the same parameters as the inserts, so one function binds all three.
pub(super) const UPDATE: &str = "UPDATE viz_saved_charts SET
     name = ?2, profile_id = ?3, created_at = ?4, updated_at = ?5,
     chart_kind = ?6, legend_visible = ?7, decimation_threshold = ?8,
     track_source_indices = ?9, y_scale = ?10,
     x_axis_column_index = ?11, x_axis_label = ?12, x_axis_kind = ?13, x_axis_unit = ?14,
     binding_x = ?15, binding_group_by = ?16, binding_filter = ?17,
     binding_aggregation = ?18, source_kind = ?19, source_query = ?20,
     source_collection_database = ?21, source_collection_name = ?22,
     source_time_window_start_ms = ?23, source_time_window_end_ms = ?24,
     source_time_window_language = ?25, time_range_preset = ?26,
     refresh_policy_kind = ?27, refresh_policy_interval_secs = ?28
 WHERE id = ?1";

/// Runs one of [`INSERT`], [`INSERT_OR_REPLACE`] or [`UPDATE`] for `chart`,
/// storing the given timestamps instead of the ones it carries.
pub(super) fn write_parent(
    conn: &Connection,
    statement: &str,
    chart: &SavedChartDto,
    created_at: i64,
    updated_at: i64,
) -> Result<(), StorageError> {
    conn.execute(
        statement,
        rusqlite::params![
            chart.id,
            chart.name,
            chart.profile_id,
            created_at,
            updated_at,
            chart.chart_kind,
            chart.legend_visible,
            chart.decimation_threshold,
            chart.track_source_indices,
            chart.y_scale,
            chart.x_axis_column_index,
            chart.x_axis_label,
            chart.x_axis_kind,
            chart.x_axis_unit,
            chart.binding_x,
            chart.binding_group_by,
            chart.binding_filter,
            chart.binding_aggregation,
            chart.source_kind,
            chart.source_query,
            chart.source_collection_database,
            chart.source_collection_name,
            chart.source_time_window_start_ms,
            chart.source_time_window_end_ms,
            chart.source_time_window_language,
            chart.time_range_preset,
            chart.refresh_policy_kind,
            chart.refresh_policy_interval_secs,
        ],
    )
    .map_err(sqlite_err)?;

    Ok(())
}

/// Replaces every child row of `chart` with the ones it carries.
pub(super) fn replace_children(
    conn: &Connection,
    chart: &SavedChartDto,
) -> Result<(), StorageError> {
    replace_columns(conn, chart)?;
    replace_metric_source(conn, chart)?;
    replace_instance_metric_source(conn, chart)
}

fn delete_child_rows(conn: &Connection, table: &str, chart_id: &str) -> Result<(), StorageError> {
    conn.execute(
        &format!("DELETE FROM {table} WHERE chart_id = ?1"),
        [chart_id],
    )
    .map_err(sqlite_err)?;

    Ok(())
}

fn replace_columns(conn: &Connection, chart: &SavedChartDto) -> Result<(), StorageError> {
    delete_child_rows(conn, "viz_saved_chart_series", &chart.id)?;

    for series in &chart.series {
        conn.execute(
            "INSERT INTO viz_saved_chart_series
                 (chart_id, series_index, column_index, label, color_slot)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![
                series.chart_id,
                series.series_index,
                series.column_index,
                series.label,
                series.color_slot,
            ],
        )
        .map_err(sqlite_err)?;
    }

    delete_child_rows(conn, "viz_saved_chart_binding_y", &chart.id)?;

    for binding in &chart.binding_y {
        conn.execute(
            "INSERT INTO viz_saved_chart_binding_y
                 (chart_id, slot_index, column_index)
             VALUES (?1, ?2, ?3)",
            rusqlite::params![binding.chart_id, binding.slot_index, binding.column_index],
        )
        .map_err(sqlite_err)?;
    }

    Ok(())
}

fn replace_metric_source(conn: &Connection, chart: &SavedChartDto) -> Result<(), StorageError> {
    // The dimensions reference (chart_id, series_index), so they go first.
    delete_child_rows(conn, "viz_saved_chart_source_metric_dimensions", &chart.id)?;
    delete_child_rows(conn, "viz_saved_chart_source_metric_series", &chart.id)?;

    for series in &chart.metric_series {
        conn.execute(
            "INSERT INTO viz_saved_chart_source_metric_series
                 (chart_id, series_index, namespace, metric_name,
                  period_seconds, statistic, region, label)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            rusqlite::params![
                series.chart_id,
                series.series_index,
                series.namespace,
                series.metric_name,
                series.period_seconds,
                series.statistic,
                series.region,
                series.label,
            ],
        )
        .map_err(sqlite_err)?;
    }

    for dimension in &chart.metric_dimensions {
        conn.execute(
            "INSERT INTO viz_saved_chart_source_metric_dimensions
                 (chart_id, series_index, dim_index, dim_key, dim_value)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![
                dimension.chart_id,
                dimension.series_index,
                dimension.dim_index,
                dimension.dim_key,
                dimension.dim_value,
            ],
        )
        .map_err(sqlite_err)?;
    }

    Ok(())
}

fn replace_instance_metric_source(
    conn: &Connection,
    chart: &SavedChartDto,
) -> Result<(), StorageError> {
    delete_child_rows(conn, "viz_saved_chart_source_instance_metric", &chart.id)?;

    if let Some(metric_id) = &chart.instance_metric_id {
        conn.execute(
            "INSERT INTO viz_saved_chart_source_instance_metric (chart_id, metric_id)
             VALUES (?1, ?2)",
            rusqlite::params![chart.id, metric_id],
        )
        .map_err(sqlite_err)?;
    }

    Ok(())
}
