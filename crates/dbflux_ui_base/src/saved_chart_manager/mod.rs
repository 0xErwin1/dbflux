//! `SavedChartManager` — SQLite-backed manager for `SavedChart` records.
//!
//! This module replaces the JSON-backed `SavedChartManager` that previously
//! lived in `dbflux_components`. The new implementation wraps
//! `SavedChartsRepository` from `dbflux_storage` and keeps an in-memory
//! cache of the loaded charts for synchronous reads.
//!
//! ## Writes
//!
//! In production the repository is only written off the foreground, through
//! [`writes`]: each write takes an [`Operation`] (a sequence number and a
//! [`WriteTurn`]) when it is requested, so the repository sees the writes in
//! request order, and its result reaches the cache under that sequence number.
//! A chart's cache entry only moves forward: a result older than the last one
//! applied for that chart is dropped, so a late completion can neither undo a
//! newer write nor bring back a deleted chart. The cache is updated only for
//! rows the repository accepted. Reads (`all_charts`, `chart_by_id`,
//! `charts_for_profile`) stay synchronous over the cache.
//!
//! The synchronous methods (`upsert`, `rename_chart`, `delete_chart`,
//! `duplicate_chart`, `remove`) call the repository on the caller's thread and
//! have no production caller; they stay for tests.
//!
//! ## DTO-to-domain conversion
//!
//! `SavedChartDto` from storage uses flat scalar columns (strings for enums,
//! integers for usize, etc.). The conversion from DTO to `SavedChart` is
//! implemented as `TryFrom<SavedChartDto>` in this file. An unrecognized
//! string value in an enum column is treated as a `Data` error rather than
//! panicking — this matches the robustness posture of the old JSON path.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{TimeZone, Utc};
use dbflux_components::saved_chart::MetricSeries;
use dbflux_components::{
    SavedChart, SavedChartRefreshPolicy, TimeRangePreset,
    chart::{AggKind, AxisKind, AxisSpec, BindingSpec, ChartKind, ChartSpec, SeriesSpec, YScale},
    saved_chart::SavedChartSource,
};
use dbflux_core::{CollectionRef, QueryLanguage, ResolvedWindow};
use dbflux_storage::{
    error::StorageError,
    repositories::viz_saved_chart_binding_y::BindingYDto,
    repositories::viz_saved_chart_series::SeriesDto,
    repositories::viz_saved_chart_source_metric_dimensions::MetricDimensionDto,
    repositories::viz_saved_chart_source_metric_series::MetricSeriesDto,
    repositories::viz_saved_charts::{SavedChartDto, SavedChartsRepository},
};
use uuid::Uuid;

use crate::write_turn::{WriteQueue, WriteTurn};

pub mod watch;
pub mod writes;

#[cfg(test)]
mod tests;

// ---------------------------------------------------------------------------
// DTO → domain conversion
// ---------------------------------------------------------------------------

/// Convert a flat `SavedChartDto` (storage layer) into a `SavedChart`
/// (domain layer). Returns `Err(StorageError::Data)` for unrecognized enum
/// values rather than panicking.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn dto_to_chart(dto: SavedChartDto) -> Result<SavedChart, StorageError> {
    let id = Uuid::parse_str(&dto.id)
        .map_err(|e| StorageError::Data(format!("invalid chart id '{}': {e}", dto.id)))?;

    let profile_id = Uuid::parse_str(&dto.profile_id)
        .map_err(|e| StorageError::Data(format!("invalid profile_id '{}': {e}", dto.profile_id)))?;

    let created_at = Utc
        .timestamp_millis_opt(dto.created_at)
        .single()
        .ok_or_else(|| StorageError::Data(format!("invalid created_at: {}", dto.created_at)))?;

    let updated_at = Utc
        .timestamp_millis_opt(dto.updated_at)
        .single()
        .ok_or_else(|| StorageError::Data(format!("invalid updated_at: {}", dto.updated_at)))?;

    let chart_kind = parse_chart_kind(&dto.chart_kind)?;
    let axis_kind = parse_axis_kind(&dto.x_axis_kind)?;
    let y_scale = parse_y_scale(&dto.y_scale)?;
    let aggregation = parse_agg_kind(&dto.binding_aggregation)?;

    let x_axis = AxisSpec {
        column_index: dto.x_axis_column_index as usize,
        label: dto.x_axis_label,
        kind: axis_kind,
        unit: dto.x_axis_unit,
    };

    let series: Vec<SeriesSpec> = dto.series.into_iter().map(series_dto_to_spec).collect();

    let binding_y: Vec<usize> = dto
        .binding_y
        .iter()
        .map(|b| b.column_index as usize)
        .collect();

    let binding = BindingSpec {
        x: dto.binding_x as usize,
        y: binding_y,
        group_by: dto.binding_group_by.map(|v| v as usize),
        filter: dto.binding_filter,
        aggregation,
    };

    let chart_spec = ChartSpec {
        kind: chart_kind,
        x_axis,
        series,
        legend_visible: dto.legend_visible != 0,
        decimation_threshold: dto.decimation_threshold as usize,
        binding: binding.clone(),
        track_source_indices: dto.track_source_indices != 0,
        y_scale,
    };

    let source = match dto.source_kind.as_str() {
        "query" => {
            let query = dto.source_query.unwrap_or_default();
            SavedChartSource::Query { query }
        }
        "collection" => {
            let database = dto.source_collection_database.ok_or_else(|| {
                StorageError::Data("collection source missing database".to_string())
            })?;
            let name = dto
                .source_collection_name
                .ok_or_else(|| StorageError::Data("collection source missing name".to_string()))?;

            let time_window = match (
                dto.source_time_window_start_ms,
                dto.source_time_window_end_ms,
                dto.source_time_window_language,
            ) {
                (Some(start), Some(end), Some(lang)) => {
                    let language = parse_query_language(&lang)?;
                    Some(ResolvedWindow {
                        start_ms: start,
                        end_ms: end,
                        language,
                    })
                }
                _ => None,
            };

            SavedChartSource::Collection {
                collection_ref: CollectionRef::new(database, name),
                time_window,
            }
        }
        "metric" => {
            // Disambiguate: CloudWatch metric (has metric_series rows) vs.
            // per-driver instance metric (has a row in viz_saved_chart_source_instance_metric).
            if let Some(metric_id) = dto.instance_metric_id {
                SavedChartSource::InstanceMetric { metric_id }
            } else {
                // An empty series list is kept rather than rejected: the chart
                // still loads and renders an empty board with a placeholder,
                // instead of silently disappearing from the dashboard.

                // Group dimensions by series_index for stable per-series ordering.
                let mut dims_by_series: std::collections::HashMap<i64, Vec<(String, String)>> =
                    std::collections::HashMap::new();
                for d in &dto.metric_dimensions {
                    dims_by_series
                        .entry(d.series_index)
                        .or_default()
                        .push((d.dim_key.clone(), d.dim_value.clone()));
                }

                let series: Vec<MetricSeries> = dto
                    .metric_series
                    .iter()
                    .map(|s| MetricSeries {
                        namespace: s.namespace.clone(),
                        metric_name: s.metric_name.clone(),
                        dimensions: dims_by_series.remove(&s.series_index).unwrap_or_default(),
                        period_seconds: s.period_seconds as u32,
                        statistic: s.statistic.clone(),
                        region: s.region.clone(),
                        label: s.label.clone(),
                    })
                    .collect();

                SavedChartSource::Metric { series }
            }
        }
        other => {
            return Err(StorageError::Data(format!(
                "unknown source_kind: '{other}'"
            )));
        }
    };

    let time_range_preset = dto
        .time_range_preset
        .as_deref()
        .map(parse_time_range_preset)
        .transpose()?;

    let refresh_policy =
        parse_refresh_policy(&dto.refresh_policy_kind, dto.refresh_policy_interval_secs)?;

    Ok(SavedChart {
        id,
        name: dto.name,
        profile_id,
        source,
        chart_spec,
        bindings: binding,
        time_range_preset,
        refresh_policy,
        created_at,
        updated_at,
    })
}

/// Convert a `SavedChart` domain value to a `SavedChartDto` for storage.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn chart_to_dto(
    chart: &SavedChart,
    series: Vec<SeriesDto>,
    binding_y: Vec<BindingYDto>,
) -> SavedChartDto {
    // Decompose source variant into flat columns + series/dimension child rows.
    let mut metric_series: Vec<MetricSeriesDto> = Vec::new();
    let mut metric_dimensions: Vec<MetricDimensionDto> = Vec::new();

    let instance_metric_id: Option<String> =
        if let SavedChartSource::InstanceMetric { metric_id } = &chart.source {
            Some(metric_id.clone())
        } else {
            None
        };

    let (
        source_kind,
        source_query,
        source_collection_database,
        source_collection_name,
        source_time_window_start_ms,
        source_time_window_end_ms,
        source_time_window_language,
    ) = match &chart.source {
        SavedChartSource::Query { query } => (
            "query".to_string(),
            Some(query.clone()),
            None,
            None,
            None,
            None,
            None,
        ),
        SavedChartSource::Collection {
            collection_ref,
            time_window,
        } => {
            let (start, end, lang) = match time_window {
                Some(w) => (
                    Some(w.start_ms),
                    Some(w.end_ms),
                    Some(query_language_to_str(w.language.clone())),
                ),
                None => (None, None, None),
            };
            (
                "collection".to_string(),
                None,
                Some(collection_ref.database.clone()),
                Some(collection_ref.name.clone()),
                start,
                end,
                lang,
            )
        }
        SavedChartSource::Metric {
            series: series_list,
        } => {
            for (s_idx, s) in series_list.iter().enumerate() {
                metric_series.push(MetricSeriesDto {
                    chart_id: chart.id.to_string(),
                    series_index: s_idx as i64,
                    namespace: s.namespace.clone(),
                    metric_name: s.metric_name.clone(),
                    period_seconds: s.period_seconds as i64,
                    statistic: s.statistic.clone(),
                    region: s.region.clone(),
                    label: s.label.clone(),
                });
                for (d_idx, (k, v)) in s.dimensions.iter().enumerate() {
                    metric_dimensions.push(MetricDimensionDto {
                        chart_id: chart.id.to_string(),
                        series_index: s_idx as i64,
                        dim_index: d_idx as i64,
                        dim_key: k.clone(),
                        dim_value: v.clone(),
                    });
                }
            }

            ("metric".to_string(), None, None, None, None, None, None)
        }
        SavedChartSource::InstanceMetric { .. } => {
            ("metric".to_string(), None, None, None, None, None, None)
        }
    };

    SavedChartDto {
        id: chart.id.to_string(),
        name: chart.name.clone(),
        profile_id: chart.profile_id.to_string(),
        created_at: chart.created_at.timestamp_millis(),
        updated_at: chart.updated_at.timestamp_millis(),

        chart_kind: chart_kind_to_str(chart.chart_spec.kind),
        legend_visible: chart.chart_spec.legend_visible as i64,
        decimation_threshold: chart.chart_spec.decimation_threshold as i64,
        track_source_indices: chart.chart_spec.track_source_indices as i64,
        y_scale: y_scale_to_str(chart.chart_spec.y_scale),

        x_axis_column_index: chart.chart_spec.x_axis.column_index as i64,
        x_axis_label: chart.chart_spec.x_axis.label.clone(),
        x_axis_kind: axis_kind_to_str(chart.chart_spec.x_axis.kind),
        x_axis_unit: chart.chart_spec.x_axis.unit.clone(),

        binding_x: chart.bindings.x as i64,
        binding_group_by: chart.bindings.group_by.map(|v| v as i64),
        binding_filter: chart.bindings.filter.clone(),
        binding_aggregation: agg_kind_to_str(chart.bindings.aggregation),

        source_kind,
        source_query,
        source_collection_database,
        source_collection_name,
        source_time_window_start_ms,
        source_time_window_end_ms,
        source_time_window_language,

        time_range_preset: chart.time_range_preset.map(time_range_preset_to_str),
        refresh_policy_kind: refresh_policy_kind_to_str(chart.refresh_policy),
        refresh_policy_interval_secs: match chart.refresh_policy {
            SavedChartRefreshPolicy::Interval { every_secs } => Some(every_secs as i64),
            _ => None,
        },

        series,
        binding_y,
        metric_series,
        metric_dimensions,
        instance_metric_id,
    }
}

// ---------------------------------------------------------------------------
// Enum string serializers/parsers
// ---------------------------------------------------------------------------

fn parse_chart_kind(s: &str) -> Result<ChartKind, StorageError> {
    match s {
        "line" => Ok(ChartKind::Line),
        "bar" => Ok(ChartKind::Bar),
        "scatter" => Ok(ChartKind::Scatter),
        "area" => Ok(ChartKind::Area),
        "stacked_bar" => Ok(ChartKind::StackedBar),
        "pie" => Ok(ChartKind::Pie),
        "number" => Ok(ChartKind::Number),
        other => Err(StorageError::Data(format!("unknown chart_kind: '{other}'"))),
    }
}

fn chart_kind_to_str(k: ChartKind) -> String {
    match k {
        ChartKind::Line => "line",
        ChartKind::Bar => "bar",
        ChartKind::Scatter => "scatter",
        ChartKind::Area => "area",
        ChartKind::StackedBar => "stacked_bar",
        ChartKind::Pie => "pie",
        ChartKind::Number => "number",
    }
    .to_string()
}

fn parse_axis_kind(s: &str) -> Result<AxisKind, StorageError> {
    match s {
        "time" => Ok(AxisKind::Time),
        "numeric" => Ok(AxisKind::Numeric),
        other => Err(StorageError::Data(format!("unknown axis_kind: '{other}'"))),
    }
}

fn axis_kind_to_str(k: AxisKind) -> String {
    match k {
        AxisKind::Time => "time",
        AxisKind::Numeric => "numeric",
    }
    .to_string()
}

fn parse_y_scale(s: &str) -> Result<YScale, StorageError> {
    match s {
        "linear" => Ok(YScale::Linear),
        "log" => Ok(YScale::Log),
        other => Err(StorageError::Data(format!("unknown y_scale: '{other}'"))),
    }
}

fn y_scale_to_str(y: YScale) -> String {
    match y {
        YScale::Linear => "linear",
        YScale::Log => "log",
    }
    .to_string()
}

fn parse_agg_kind(s: &str) -> Result<AggKind, StorageError> {
    match s {
        "none" => Ok(AggKind::None),
        "sum" => Ok(AggKind::Sum),
        "avg" => Ok(AggKind::Avg),
        "min" => Ok(AggKind::Min),
        "max" => Ok(AggKind::Max),
        other => Err(StorageError::Data(format!(
            "unknown aggregation: '{other}'"
        ))),
    }
}

fn agg_kind_to_str(a: AggKind) -> String {
    match a {
        AggKind::None => "none",
        AggKind::Sum => "sum",
        AggKind::Avg => "avg",
        AggKind::Min => "min",
        AggKind::Max => "max",
    }
    .to_string()
}

fn parse_time_range_preset(s: &str) -> Result<TimeRangePreset, StorageError> {
    match s {
        "last_15_min" => Ok(TimeRangePreset::Last15min),
        "last_hour" => Ok(TimeRangePreset::LastHour),
        "last_6_hours" => Ok(TimeRangePreset::Last6Hours),
        "last_24_hours" => Ok(TimeRangePreset::Last24Hours),
        "last_7_days" => Ok(TimeRangePreset::Last7Days),
        other => Err(StorageError::Data(format!(
            "unknown time_range_preset: '{other}'"
        ))),
    }
}

fn time_range_preset_to_str(p: TimeRangePreset) -> String {
    match p {
        TimeRangePreset::Last15min => "last_15_min",
        TimeRangePreset::LastHour => "last_hour",
        TimeRangePreset::Last6Hours => "last_6_hours",
        TimeRangePreset::Last24Hours => "last_24_hours",
        TimeRangePreset::Last7Days => "last_7_days",
    }
    .to_string()
}

fn parse_refresh_policy(
    kind: &str,
    interval_secs: Option<i64>,
) -> Result<SavedChartRefreshPolicy, StorageError> {
    match kind {
        "off" => Ok(SavedChartRefreshPolicy::Off),
        "interval" => {
            let secs = interval_secs.ok_or_else(|| {
                StorageError::Data(
                    "refresh_policy_kind = 'interval' but interval_secs is NULL".to_string(),
                )
            })?;
            Ok(SavedChartRefreshPolicy::Interval {
                every_secs: secs as u32,
            })
        }
        "on_open" => Ok(SavedChartRefreshPolicy::OnOpen),
        other => Err(StorageError::Data(format!(
            "unknown refresh_policy_kind: '{other}'"
        ))),
    }
}

fn refresh_policy_kind_to_str(p: SavedChartRefreshPolicy) -> String {
    match p {
        SavedChartRefreshPolicy::Off => "off",
        SavedChartRefreshPolicy::Interval { .. } => "interval",
        SavedChartRefreshPolicy::OnOpen => "on_open",
    }
    .to_string()
}

fn parse_query_language(s: &str) -> Result<QueryLanguage, StorageError> {
    match s {
        "Sql" => Ok(QueryLanguage::Sql),
        "CloudWatchLogsInsightsQl" => Ok(QueryLanguage::CloudWatchLogsInsightsQl),
        "OpenSearchPpl" => Ok(QueryLanguage::OpenSearchPpl),
        "OpenSearchSql" => Ok(QueryLanguage::OpenSearchSql),
        "MongoQuery" => Ok(QueryLanguage::MongoQuery),
        "RedisCommands" => Ok(QueryLanguage::RedisCommands),
        "Cypher" => Ok(QueryLanguage::Cypher),
        "InfluxQuery" => Ok(QueryLanguage::InfluxQuery),
        "Flux" => Ok(QueryLanguage::Flux),
        "Cql" => Ok(QueryLanguage::Cql),
        "Lua" => Ok(QueryLanguage::Lua),
        "Python" => Ok(QueryLanguage::Python),
        "Bash" => Ok(QueryLanguage::Bash),
        other if other.starts_with("Custom:") => {
            Ok(QueryLanguage::Custom(other["Custom:".len()..].to_string()))
        }
        other => Err(StorageError::Data(format!(
            "unknown query language: '{other}'"
        ))),
    }
}

fn query_language_to_str(l: QueryLanguage) -> String {
    match l {
        QueryLanguage::Sql => "Sql".to_string(),
        QueryLanguage::CloudWatchLogsInsightsQl => "CloudWatchLogsInsightsQl".to_string(),
        QueryLanguage::OpenSearchPpl => "OpenSearchPpl".to_string(),
        QueryLanguage::OpenSearchSql => "OpenSearchSql".to_string(),
        QueryLanguage::MongoQuery => "MongoQuery".to_string(),
        QueryLanguage::RedisCommands => "RedisCommands".to_string(),
        QueryLanguage::Cypher => "Cypher".to_string(),
        QueryLanguage::InfluxQuery => "InfluxQuery".to_string(),
        QueryLanguage::Flux => "Flux".to_string(),
        QueryLanguage::Cql => "Cql".to_string(),
        // Scripting languages are not stored as chart collection sources;
        // these branches are unreachable in practice but must be exhaustive.
        QueryLanguage::Lua => "Lua".to_string(),
        QueryLanguage::Python => "Python".to_string(),
        QueryLanguage::Bash => "Bash".to_string(),
        QueryLanguage::Custom(name) => format!("Custom:{name}"),
    }
}

fn series_dto_to_spec(dto: SeriesDto) -> SeriesSpec {
    SeriesSpec {
        column_index: dto.column_index as usize,
        label: dto.label,
        color_slot: dto.color_slot as u8,
        group_value: None,
    }
}

fn chart_to_series_dtos(chart: &SavedChart) -> Vec<SeriesDto> {
    chart
        .chart_spec
        .series
        .iter()
        .enumerate()
        .map(|(i, s)| SeriesDto {
            chart_id: chart.id.to_string(),
            series_index: i as i64,
            column_index: s.column_index as i64,
            label: s.label.clone(),
            color_slot: s.color_slot as i64,
        })
        .collect()
}

fn chart_to_binding_y_dtos(chart: &SavedChart) -> Vec<BindingYDto> {
    chart
        .bindings
        .y
        .iter()
        .enumerate()
        .map(|(i, &col)| BindingYDto {
            chart_id: chart.id.to_string(),
            slot_index: i as i64,
            column_index: col as i64,
        })
        .collect()
}

/// Reads every stored chart, skipping with a warning the rows that fail
/// domain conversion.
fn read_charts(repo: &SavedChartsRepository) -> Result<Vec<SavedChart>, StorageError> {
    Ok(repo
        .list()?
        .into_iter()
        .filter_map(|dto| match dto_to_chart(dto) {
            Ok(chart) => Some(chart),
            Err(e) => {
                log::warn!("SavedChartManager: skipping chart with conversion error: {e}");
                None
            }
        })
        .collect())
}

/// Whether two charts would be stored the same, ignoring their timestamps.
fn same_definition(left: &SavedChart, right: &SavedChart) -> bool {
    let dto = |chart: &SavedChart| {
        let mut dto = chart_to_dto(
            chart,
            chart_to_series_dtos(chart),
            chart_to_binding_y_dtos(chart),
        );
        dto.created_at = 0;
        dto.updated_at = 0;
        dto
    };

    dto(left) == dto(right)
}

// ---------------------------------------------------------------------------
// SavedChartManager
// ---------------------------------------------------------------------------

/// In-memory manager for `SavedChart` records backed by `SavedChartsRepository`.
///
/// Charts are loaded eagerly on construction and kept in a cache. Writes
/// (upsert, remove) go through the repository first; the cache is updated only
/// on success.
pub struct SavedChartManager {
    items: Vec<SavedChart>,
    repo: Arc<SavedChartsRepository>,
    next_sequence: u64,
    write_queue: WriteQueue,
    /// Sequence number of the last write applied to each chart, kept after a
    /// delete so a late older write cannot bring the chart back.
    applied_sequence: HashMap<Uuid, u64>,
    /// What the user last asked each chart to become while a write of it is
    /// in flight: `None` for a delete. Read-modify-write actions (rename,
    /// duplicate) start from it, so they do not undo a write still waiting
    /// for its turn.
    pending: HashMap<Uuid, PendingChart>,
}

/// A place in the line of background writes: the turn to wait for before the
/// repository call, and the sequence number the result is applied under.
pub struct Operation {
    pub turn: WriteTurn,
    pub sequence: u64,
}

struct PendingChart {
    sequence: u64,
    chart: Option<SavedChart>,
}

impl SavedChartManager {
    /// Load all charts from the repository and build the cache.
    ///
    /// DTOs that fail domain conversion are logged as warnings and skipped;
    /// the manager starts with whatever valid rows exist.
    pub fn new(repo: Arc<SavedChartsRepository>) -> Self {
        let items = match read_charts(&repo) {
            Ok(items) => items,
            Err(e) => {
                log::warn!("SavedChartManager: failed to load charts: {e}; starting empty");
                Vec::new()
            }
        };

        Self::with_items(items, repo)
    }

    fn with_items(items: Vec<SavedChart>, repo: Arc<SavedChartsRepository>) -> Self {
        Self {
            items,
            repo,
            next_sequence: 0,
            write_queue: WriteQueue::default(),
            applied_sequence: HashMap::new(),
            pending: HashMap::new(),
        }
    }

    /// Create an empty in-memory manager with no-op writes.
    ///
    /// Used in `AppStateEntity::new()` (the no-storage variant) where no
    /// `StorageRuntime` is available. Writes on an empty manager return
    /// `false`/`true` as appropriate but do NOT persist.
    pub fn empty_with_repo(repo: Arc<SavedChartsRepository>) -> Self {
        Self::with_items(Vec::new(), repo)
    }

    /// Marks where the cache stands before the repository is read off the
    /// foreground; `None` while a write is in flight. See
    /// [`Self::adopt_stored`].
    fn read_mark(&self) -> Option<u64> {
        self.pending.is_empty().then_some(self.next_sequence)
    }

    /// Replaces the cache with `stored`, read since `mark` was taken, and
    /// returns the ids of the charts that were created, changed or deleted.
    ///
    /// `None` leaves the cache as it is: a write was requested since the mark,
    /// so the read may predate it.
    fn adopt_stored(&mut self, mark: u64, stored: Vec<SavedChart>) -> Option<Vec<Uuid>> {
        if self.read_mark() != Some(mark) {
            return None;
        }

        let mut previous: HashMap<Uuid, &SavedChart> =
            self.items.iter().map(|chart| (chart.id, chart)).collect();
        let mut changed: Vec<Uuid> = stored
            .iter()
            .filter(|chart| {
                previous
                    .remove(&chart.id)
                    .is_none_or(|old| !same_definition(old, chart))
            })
            .map(|chart| chart.id)
            .collect();
        changed.extend(previous.into_keys());

        self.items = stored;

        Some(changed)
    }

    /// A clone of the repository handle, for a step that runs off the
    /// foreground.
    pub fn repo(&self) -> Arc<SavedChartsRepository> {
        Arc::clone(&self.repo)
    }

    fn next_operation(&mut self) -> Operation {
        self.next_sequence += 1;

        Operation {
            turn: self.write_queue.next_turn(),
            sequence: self.next_sequence,
        }
    }

    /// Takes the next place in the line for writing `charts`, and remembers
    /// them as what each chart is going to be (see [`Self::latest_chart`]).
    pub fn begin_upserts(&mut self, charts: &[SavedChart]) -> Operation {
        let operation = self.next_operation();

        for chart in charts {
            self.pending.insert(
                chart.id,
                PendingChart {
                    sequence: operation.sequence,
                    chart: Some(chart.clone()),
                },
            );
        }

        operation
    }

    /// Takes the next place in the line for deleting chart `id`.
    pub fn begin_delete(&mut self, id: Uuid) -> Operation {
        let operation = self.next_operation();

        self.pending.insert(
            id,
            PendingChart {
                sequence: operation.sequence,
                chart: None,
            },
        );

        operation
    }

    /// The chart as the user last asked it to be, including a write that has
    /// not reached the repository yet; `None` when a delete of it is pending.
    /// Rename and duplicate start from this, never from the stale cache.
    pub fn latest_chart(&self, id: Uuid) -> Option<&SavedChart> {
        match self.pending.get(&id) {
            Some(pending) => pending.chart.as_ref(),
            None => self.chart_by_id(id),
        }
    }

    /// Adopts the charts the repository accepted for the write `sequence`
    /// (a prefix of what was requested when a later one failed) and forgets
    /// the pending state of every chart `requested`. A chart whose cache entry
    /// already comes from a later write keeps it.
    pub fn complete_upserts(&mut self, sequence: u64, stored: Vec<SavedChart>, requested: &[Uuid]) {
        for chart in stored {
            self.apply_upsert(sequence, chart);
        }

        self.clear_pending(sequence, requested);
    }

    /// Evicts chart `id` once the repository deleted it, unless a later write
    /// already decided its fate; `deleted` is false when the delete failed.
    pub fn complete_delete(&mut self, sequence: u64, id: Uuid, deleted: bool) {
        if deleted {
            self.apply_delete(sequence, id);
        }

        self.clear_pending(sequence, &[id]);
    }

    fn clear_pending(&mut self, sequence: u64, ids: &[Uuid]) {
        for id in ids {
            if self
                .pending
                .get(id)
                .is_some_and(|pending| pending.sequence == sequence)
            {
                self.pending.remove(id);
            }
        }
    }

    fn apply_upsert(&mut self, sequence: u64, chart: SavedChart) -> bool {
        if self.applied_sequence.get(&chart.id).copied().unwrap_or(0) >= sequence {
            return false;
        }
        self.applied_sequence.insert(chart.id, sequence);

        if let Some(existing) = self.items.iter_mut().find(|c| c.id == chart.id) {
            *existing = chart;
        } else {
            self.items.push(chart);
        }

        true
    }

    fn apply_delete(&mut self, sequence: u64, id: Uuid) -> bool {
        if self.applied_sequence.get(&id).copied().unwrap_or(0) >= sequence {
            return false;
        }
        self.applied_sequence.insert(id, sequence);
        self.items.retain(|c| c.id != id);

        true
    }

    /// Insert or replace a chart by `id`.
    ///
    /// Returns `Ok(true)` when an existing record was replaced, `Ok(false)`
    /// when a new record was inserted. The cache is updated only when the
    /// repository write succeeds; on failure the error is propagated to the
    /// caller so it can surface a toast and emit an audit event.
    pub fn upsert(&mut self, chart: SavedChart) -> Result<bool, StorageError> {
        let series = chart_to_series_dtos(&chart);
        let binding_y = chart_to_binding_y_dtos(&chart);
        let dto = chart_to_dto(&chart, series, binding_y);

        let is_update = self.items.iter().any(|c| c.id == chart.id);

        self.repo.upsert(&dto)?;

        if let Some(existing) = self.items.iter_mut().find(|c| c.id == chart.id) {
            *existing = chart;
        } else {
            self.items.push(chart);
        }
        Ok(is_update)
    }

    /// All charts whose `profile_id` matches the given id.
    pub fn charts_for_profile(&self, profile_id: Uuid) -> Vec<&SavedChart> {
        self.items
            .iter()
            .filter(|c| c.profile_id == profile_id)
            .collect()
    }

    /// All charts, regardless of profile.
    pub fn all_charts(&self) -> &[SavedChart] {
        &self.items
    }

    /// Look up a chart by its id.
    pub fn chart_by_id(&self, id: Uuid) -> Option<&SavedChart> {
        self.items.iter().find(|c| c.id == id)
    }

    /// Renames a chart, bumps `updated_at`, and updates the cache.
    #[expect(
        clippy::indexing_slicing,
        reason = "`idx` comes from `position` over `self.items` and `self.items` is not mutated between that search and the two indexes below, so `idx < self.items.len()` holds"
    )]
    pub fn rename_chart(&mut self, id: Uuid, new_name: String) -> Result<(), StorageError> {
        let idx = self
            .items
            .iter()
            .position(|c| c.id == id)
            .ok_or_else(|| StorageError::Data(format!("saved chart not found: {id}")))?;

        let mut updated = self.items[idx].clone();
        updated.name = new_name;
        updated.updated_at = Utc::now();

        let series = chart_to_series_dtos(&updated);
        let binding_y = chart_to_binding_y_dtos(&updated);
        let dto = chart_to_dto(&updated, series, binding_y);
        self.repo.upsert(&dto)?;

        self.items[idx] = updated;
        Ok(())
    }

    /// Deletes a chart row and evicts it from the cache on success.
    ///
    /// Callers that hold a GPUI `Context<AppStateEntity>` must emit
    /// `AppStateChanged` after a successful return so subscribers (the sidebar,
    /// open `DashboardDocument` instances) rebuild and show broken-placeholders
    /// for any panels that referenced this chart.
    pub fn delete_chart(&mut self, id: Uuid) -> Result<(), StorageError> {
        self.repo.delete(id)?;
        self.items.retain(|c| c.id != id);
        Ok(())
    }

    /// Deep-copies a chart: new UUID, name prefixed with "Copy of ", same
    /// profile_id, chart spec, bindings, time range preset, and refresh policy.
    ///
    /// Returns the new chart's UUID.
    pub fn duplicate_chart(&mut self, id: Uuid) -> Result<Uuid, StorageError> {
        let src = self
            .items
            .iter()
            .find(|c| c.id == id)
            .ok_or_else(|| StorageError::Data(format!("saved chart not found: {id}")))?
            .clone();

        let now = Utc::now();
        let new_id = Uuid::new_v4();

        let new_chart = SavedChart {
            id: new_id,
            name: format!("Copy of {}", src.name),
            profile_id: src.profile_id,
            source: src.source.clone(),
            chart_spec: src.chart_spec.clone(),
            bindings: src.bindings.clone(),
            time_range_preset: src.time_range_preset,
            refresh_policy: src.refresh_policy,
            created_at: now,
            updated_at: now,
        };

        let series = chart_to_series_dtos(&new_chart);
        let binding_y = chart_to_binding_y_dtos(&new_chart);
        let dto = chart_to_dto(&new_chart, series, binding_y);
        self.repo.upsert(&dto)?;

        self.items.push(new_chart);
        Ok(new_id)
    }

    /// Remove a chart by id. Returns `true` if a record was removed.
    ///
    /// The cache is updated only when the repository delete succeeds.
    pub fn remove(&mut self, id: Uuid) -> Result<bool, StorageError> {
        let was_present = self.items.iter().any(|c| c.id == id);
        if !was_present {
            return Ok(false);
        }

        self.repo.delete(id)?;
        self.items.retain(|c| c.id != id);
        Ok(true)
    }
}
