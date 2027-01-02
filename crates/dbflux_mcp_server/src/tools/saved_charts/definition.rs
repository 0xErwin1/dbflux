//! The stored form of a chart: validating what a client sends, and describing a
//! stored chart back. The values written are the ones the app parses.

use dbflux_storage::repositories::viz_saved_chart_binding_y::BindingYDto;
use dbflux_storage::repositories::viz_saved_chart_series::SeriesDto;
use dbflux_storage::repositories::viz_saved_charts::SavedChartDto;
use rmcp::ErrorData;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{CreateSavedChartParams, UpdateSavedChartParams};

const CHART_KINDS: &[&str] = &[
    "line",
    "bar",
    "scatter",
    "area",
    "stacked_bar",
    "pie",
    "number",
];

/// A series colour is stored in one byte.
const MAX_Y_COLUMNS: usize = 256;

/// The point count the app gives every new chart before it decimates.
const DECIMATION_THRESHOLD: i64 = 10_000;

/// The fields a create or an update names. An absent one keeps its value.
#[derive(Default)]
pub(super) struct ChartChanges {
    name: Option<String>,
    query: Option<String>,
    chart_kind: Option<String>,
    x_column: Option<i64>,
    y_columns: Option<Vec<i64>>,
}

impl From<UpdateSavedChartParams> for ChartChanges {
    fn from(params: UpdateSavedChartParams) -> Self {
        Self {
            name: params.name,
            query: params.query,
            chart_kind: params.chart_kind,
            x_column: params.x_column,
            y_columns: params.y_columns,
        }
    }
}

/// A chart over a query, built from a create call.
pub(super) fn new_chart(
    id: Uuid,
    params: CreateSavedChartParams,
) -> Result<SavedChartDto, ErrorData> {
    let mut chart = blank_query_chart(id, params.connection_id);
    let changes = ChartChanges {
        name: Some(params.name),
        query: Some(params.query),
        chart_kind: Some(params.chart_kind),
        x_column: Some(params.x_column),
        y_columns: Some(params.y_columns),
    };
    changes.apply_to(&mut chart)?;

    Ok(chart)
}

fn blank_query_chart(id: Uuid, profile_id: String) -> SavedChartDto {
    SavedChartDto {
        id: id.to_string(),
        name: String::new(),
        profile_id,
        created_at: 0,
        updated_at: 0,
        chart_kind: "line".to_string(),
        legend_visible: 0,
        decimation_threshold: DECIMATION_THRESHOLD,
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
        source_kind: "query".to_string(),
        source_query: Some(String::new()),
        source_collection_database: None,
        source_collection_name: None,
        source_time_window_start_ms: None,
        source_time_window_end_ms: None,
        source_time_window_language: None,
        time_range_preset: None,
        refresh_policy_kind: "off".to_string(),
        refresh_policy_interval_secs: None,
        series: Vec::new(),
        binding_y: Vec::new(),
        metric_series: Vec::new(),
        metric_dimensions: Vec::new(),
        instance_metric_id: None,
    }
}

impl ChartChanges {
    /// Writes the named fields into `chart`, or fails on the first invalid one.
    pub(super) fn apply_to(self, chart: &mut SavedChartDto) -> Result<(), ErrorData> {
        if chart.source_kind != "query"
            && let Some(field) = self.definition_field()
        {
            return Err(invalid(
                field,
                format!(
                    "only `name` can change on a chart whose source is {}",
                    source_label(chart)
                ),
            ));
        }

        let columns_named = self.x_column.is_some() || self.y_columns.is_some();

        if let Some(name) = self.name {
            if name.trim().is_empty() {
                return Err(invalid("name", "must not be empty"));
            }
            chart.name = name;
        }
        if let Some(query) = self.query {
            if query.trim().is_empty() {
                return Err(invalid("query", "must not be empty"));
            }
            chart.source_query = Some(query);
        }
        if let Some(kind) = self.chart_kind {
            chart.chart_kind = known("chart_kind", kind, CHART_KINDS)?;
        }
        if let Some(column) = self.x_column {
            let column = column_index("x_column", column)?;
            if column != chart.binding_x {
                chart.x_axis_label.clear();
            }
            chart.binding_x = column;
            chart.x_axis_column_index = column;
        }
        if let Some(columns) = self.y_columns {
            set_y_columns(chart, &columns)?;
        }

        // The app leaves the X column out of the plotted ones.
        if columns_named
            && chart
                .binding_y
                .iter()
                .any(|binding| binding.column_index == chart.binding_x)
        {
            return Err(invalid("y_columns", "must not include the X axis column"));
        }

        Ok(())
    }

    /// The first named field that changes more than the name.
    fn definition_field(&self) -> Option<&'static str> {
        [
            ("query", self.query.is_some()),
            ("chart_kind", self.chart_kind.is_some()),
            ("x_column", self.x_column.is_some()),
            ("y_columns", self.y_columns.is_some()),
        ]
        .into_iter()
        .find_map(|(field, named)| named.then_some(field))
    }
}

fn invalid(field: &str, reason: impl std::fmt::Display) -> ErrorData {
    ErrorData::invalid_params(format!("`{field}`: {reason}"), None)
}

fn known(field: &str, value: String, accepted: &[&str]) -> Result<String, ErrorData> {
    if !accepted.contains(&value.as_str()) {
        return Err(invalid(
            field,
            format!("expected one of {}", accepted.join(", ")),
        ));
    }

    Ok(value)
}

fn column_index(field: &str, value: i64) -> Result<i64, ErrorData> {
    u32::try_from(value)
        .map(i64::from)
        .map_err(|_| invalid(field, "a column index must be zero or greater"))
}

/// Binds the plotted columns, with one series for each. A column that already
/// had a series keeps its label.
fn set_y_columns(chart: &mut SavedChartDto, columns: &[i64]) -> Result<(), ErrorData> {
    if columns.is_empty() || columns.len() > MAX_Y_COLUMNS {
        return Err(invalid(
            "y_columns",
            format!("name between 1 and {MAX_Y_COLUMNS} columns"),
        ));
    }

    let mut bindings = Vec::with_capacity(columns.len());
    let mut series = Vec::with_capacity(columns.len());

    for (slot, column) in (0_i64..).zip(columns) {
        let column = column_index("y_columns", *column)?;
        if series
            .iter()
            .any(|existing: &SeriesDto| existing.column_index == column)
        {
            return Err(invalid("y_columns", "must not repeat a column"));
        }
        let label = chart
            .series
            .iter()
            .find(|series| series.column_index == column)
            .map(|series| series.label.clone())
            .unwrap_or_else(|| format!("column {column}"));

        bindings.push(BindingYDto {
            chart_id: chart.id.clone(),
            slot_index: slot,
            column_index: column,
        });
        series.push(SeriesDto {
            chart_id: chart.id.clone(),
            series_index: slot,
            column_index: column,
            label,
            color_slot: slot,
        });
    }

    chart.legend_visible = i64::from(series.len() > 1);
    chart.binding_y = bindings;
    chart.series = series;

    Ok(())
}

/// The source of a chart as the tools name it. Both kinds of metric source
/// are stored as `metric`.
fn source_label(chart: &SavedChartDto) -> &str {
    if chart.instance_metric_id.is_some() {
        "instance_metric"
    } else {
        &chart.source_kind
    }
}

fn source(chart: &SavedChartDto) -> Value {
    let kind = source_label(chart);

    match kind {
        "query" => json!({ "kind": kind, "query": chart.source_query }),
        "collection" => json!({
            "kind": kind,
            "database": chart.source_collection_database,
            "collection": chart.source_collection_name,
            "time_window": {
                "start_ms": chart.source_time_window_start_ms,
                "end_ms": chart.source_time_window_end_ms,
                "language": chart.source_time_window_language,
            },
        }),
        "instance_metric" => json!({ "kind": kind, "metric_id": chart.instance_metric_id }),
        _ => json!({
            "kind": kind,
            "metrics": chart
                .metric_series
                .iter()
                .map(|series| json!({
                    "namespace": series.namespace,
                    "metric_name": series.metric_name,
                    "statistic": series.statistic,
                    "period_seconds": series.period_seconds,
                    "region": series.region,
                    "label": series.label,
                    "dimensions": chart
                        .metric_dimensions
                        .iter()
                        .filter(|dimension| dimension.series_index == series.series_index)
                        .map(|dimension| json!({
                            "name": dimension.dim_key,
                            "value": dimension.dim_value,
                        }))
                        .collect::<Vec<_>>(),
                }))
                .collect::<Vec<_>>(),
        }),
    }
}

/// One entry of the chart list.
pub(super) fn summary(chart: &SavedChartDto) -> Value {
    json!({
        "chart_id": chart.id,
        "name": chart.name,
        "source_kind": source_label(chart),
        "chart_kind": chart.chart_kind,
        "updated_at": chart.updated_at,
    })
}

/// The whole definition of a chart.
pub(super) fn details(chart: &SavedChartDto) -> Value {
    json!({
        "chart_id": chart.id,
        "connection_id": chart.profile_id,
        "name": chart.name,
        "source": source(chart),
        "chart_kind": chart.chart_kind,
        "x_column": chart.binding_x,
        "y_columns": chart
            .binding_y
            .iter()
            .map(|binding| binding.column_index)
            .collect::<Vec<_>>(),
        "series": chart
            .series
            .iter()
            .map(|series| json!({
                "column_index": series.column_index,
                "label": series.label,
            }))
            .collect::<Vec<_>>(),
        "created_at": chart.created_at,
        "updated_at": chart.updated_at,
    })
}
