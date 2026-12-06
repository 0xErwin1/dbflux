//! `DashboardManager` — SQLite-backed manager for `Dashboard` and
//! `DashboardPanel` records.
//!
//! Wraps `DashboardsRepository` and `DashboardPanelsRepository` from
//! `dbflux_storage`. Keeps in-memory caches for synchronous reads.
//! All writes go to the repository first; caches are updated only on success.
//! Production writes run off the foreground through [`writes`].

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{TimeZone, Utc};
use dbflux_components::{SavedChartRefreshPolicy, TimeRangePreset};
use dbflux_storage::{
    error::StorageError,
    repositories::viz_dashboard_panels::{DashboardPanelDto, DashboardPanelsRepository},
    repositories::viz_dashboards::{DashboardDto, DashboardsRepository},
};
use uuid::Uuid;

use crate::write_turn::{WriteQueue, WriteTurn};

pub mod writes;

#[cfg(test)]
mod tests;

// ---------------------------------------------------------------------------
// Domain types
// ---------------------------------------------------------------------------

/// In-memory domain record for a dashboard.
#[derive(Debug, Clone)]
pub struct Dashboard {
    pub id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub profile_id: Option<Uuid>,
    pub shared_time_range_preset: Option<TimeRangePreset>,
    pub shared_refresh_policy: SavedChartRefreshPolicy,
    pub grid_columns: u32,
    pub created_at: chrono::DateTime<Utc>,
    pub updated_at: chrono::DateTime<Utc>,
}

/// Minimal payload for appending a new panel to a dashboard.
///
/// Layout override carried by a `DashboardPanelDraft`.
///
/// When present, `append_panels` uses these values directly instead of
/// computing a sequential default position. All four fields must be present
/// to apply the override; a partial set is ignored and the default is used.
#[derive(Debug, Clone)]
pub struct DraftGridLayout {
    pub grid_row: u32,
    pub grid_column: u32,
    pub grid_width: u32,
    pub grid_height: u32,
}

/// Draft descriptor passed to `append_panels`.
///
/// When `layout` is `None`, `append_panels` assigns `panel_index`, places
/// the panel on a new row past every existing panel at `grid_column = 0`,
/// sets `grid_width = 12, grid_height = 2` (full-width on the canonical
/// 12-column grid), and sets `title_override = None`.
///
/// When `layout` is `Some`, those exact grid values are used instead.
#[derive(Debug, Clone)]
pub enum DashboardPanelDraft {
    /// A chart slot referencing an existing `SavedChart`.
    Chart {
        saved_chart_id: Uuid,
        layout: Option<DraftGridLayout>,
    },
    /// An inspector slot driven by an `InstanceInspectorQuery`.
    Inspector {
        metric_id: String,
        layout: Option<DraftGridLayout>,
    },
}

/// What a `DashboardPanel` displays.
///
/// Dashboards mix two kinds of slots: chart slots that reference a stored
/// `SavedChart`, and divider slots that render a markdown header strip with
/// no chart, no toolbar, no resize affordance. Storage carries the
/// discriminator in `panel_kind` plus optional `divider_markdown`; this enum
/// is the in-memory equivalent.
#[derive(Debug, Clone, PartialEq)]
pub enum DashboardPanelKind {
    /// References a SavedChart via `saved_chart_id`.
    Chart { saved_chart_id: Uuid },
    /// Inline markdown divider rendered as a header strip.
    Divider { markdown: String },
    /// Live-inspector slot driven by `InstanceInspectorQuery`. No chart
    /// reference — the inspector is identified by `metric_id` alone.
    Inspector { metric_id: String },
}

impl DashboardPanelKind {
    /// Returns the saved-chart id when this panel is a chart slot; `None`
    /// for dividers and inspectors. Callers that iterate dashboards looking
    /// for chart references should use this instead of pattern-matching.
    pub fn saved_chart_id(&self) -> Option<Uuid> {
        match self {
            Self::Chart { saved_chart_id } => Some(*saved_chart_id),
            Self::Divider { .. } | Self::Inspector { .. } => None,
        }
    }

    /// `true` when this panel is a divider; helps render code dispatch with
    /// `matches!` instead of full pattern-matching when only the variant
    /// matters.
    pub fn is_divider(&self) -> bool {
        matches!(self, Self::Divider { .. })
    }
}

/// In-memory domain record for one panel slot in a dashboard.
#[derive(Debug, Clone)]
pub struct DashboardPanel {
    pub dashboard_id: Uuid,
    pub panel_index: u32,
    /// Discriminator: chart slot vs markdown divider. Replaces the previous
    /// always-a-chart contract.
    pub kind: DashboardPanelKind,
    pub title_override: Option<String>,
    pub grid_row: u32,
    pub grid_column: u32,
    pub grid_width: u32,
    pub grid_height: u32,
}

impl DashboardPanel {
    /// Returns the saved-chart id for chart panels; `None` for dividers.
    /// Convenience shim that keeps call sites that only want the id one line
    /// short.
    pub fn saved_chart_id(&self) -> Option<Uuid> {
        self.kind.saved_chart_id()
    }
}

// ---------------------------------------------------------------------------
// DTO ↔ domain conversions
// ---------------------------------------------------------------------------

fn dto_to_dashboard(dto: DashboardDto) -> Result<Dashboard, StorageError> {
    let id = Uuid::parse_str(&dto.id)
        .map_err(|e| StorageError::Data(format!("invalid dashboard id '{}': {e}", dto.id)))?;

    let profile_id = dto
        .profile_id
        .as_deref()
        .map(|s| {
            Uuid::parse_str(s)
                .map_err(|e| StorageError::Data(format!("invalid profile_id '{s}': {e}")))
        })
        .transpose()?;

    let created_at = Utc
        .timestamp_millis_opt(dto.created_at)
        .single()
        .ok_or_else(|| StorageError::Data(format!("invalid created_at: {}", dto.created_at)))?;

    let updated_at = Utc
        .timestamp_millis_opt(dto.updated_at)
        .single()
        .ok_or_else(|| StorageError::Data(format!("invalid updated_at: {}", dto.updated_at)))?;

    let shared_time_range_preset = dto
        .shared_time_range_preset
        .as_deref()
        .map(parse_time_range_preset)
        .transpose()?;

    let shared_refresh_policy = parse_refresh_policy(
        &dto.shared_refresh_policy_kind,
        dto.shared_refresh_policy_interval_secs,
    )?;

    Ok(Dashboard {
        id,
        name: dto.name,
        description: dto.description,
        profile_id,
        shared_time_range_preset,
        shared_refresh_policy,
        grid_columns: dto.grid_columns as u32,
        created_at,
        updated_at,
    })
}

fn dashboard_to_dto(dashboard: &Dashboard) -> DashboardDto {
    DashboardDto {
        id: dashboard.id.to_string(),
        name: dashboard.name.clone(),
        description: dashboard.description.clone(),
        profile_id: dashboard.profile_id.map(|u| u.to_string()),
        shared_time_range_preset: dashboard
            .shared_time_range_preset
            .map(time_range_preset_to_str),
        shared_refresh_policy_kind: refresh_policy_kind_to_str(dashboard.shared_refresh_policy),
        shared_refresh_policy_interval_secs: match dashboard.shared_refresh_policy {
            SavedChartRefreshPolicy::Interval { every_secs } => Some(every_secs as i64),
            _ => None,
        },
        grid_columns: dashboard.grid_columns as i64,
        created_at: dashboard.created_at.timestamp_millis(),
        updated_at: dashboard.updated_at.timestamp_millis(),
    }
}

fn dto_to_panel(dto: DashboardPanelDto) -> Result<DashboardPanel, StorageError> {
    let dashboard_id = Uuid::parse_str(&dto.dashboard_id).map_err(|e| {
        StorageError::Data(format!(
            "invalid panel dashboard_id '{}': {e}",
            dto.dashboard_id
        ))
    })?;

    let kind = match dto.panel_kind.as_str() {
        "chart" => {
            let saved_chart_id = Uuid::parse_str(&dto.saved_chart_id).map_err(|e| {
                StorageError::Data(format!(
                    "invalid panel saved_chart_id '{}': {e}",
                    dto.saved_chart_id
                ))
            })?;
            DashboardPanelKind::Chart { saved_chart_id }
        }
        "divider" => DashboardPanelKind::Divider {
            markdown: dto.divider_markdown.unwrap_or_default(),
        },
        "inspector" => {
            let metric_id = dto.inspector_metric_id.ok_or_else(|| {
                StorageError::Data("inspector panel has no inspector_metric_id".to_string())
            })?;
            DashboardPanelKind::Inspector { metric_id }
        }
        other => {
            return Err(StorageError::Data(format!(
                "unknown dashboard panel_kind: '{other}'"
            )));
        }
    };

    Ok(DashboardPanel {
        dashboard_id,
        panel_index: dto.panel_index as u32,
        kind,
        title_override: dto.title_override,
        grid_row: dto.grid_row as u32,
        grid_column: dto.grid_column as u32,
        grid_width: dto.grid_width as u32,
        grid_height: dto.grid_height as u32,
    })
}

fn panel_to_dto(panel: &DashboardPanel) -> DashboardPanelDto {
    let (panel_kind, saved_chart_id, divider_markdown, inspector_metric_id) = match &panel.kind {
        DashboardPanelKind::Chart { saved_chart_id } => {
            ("chart".to_string(), saved_chart_id.to_string(), None, None)
        }
        DashboardPanelKind::Divider { markdown } => (
            "divider".to_string(),
            String::new(),
            Some(markdown.clone()),
            None,
        ),
        DashboardPanelKind::Inspector { metric_id } => (
            "inspector".to_string(),
            String::new(),
            None,
            Some(metric_id.clone()),
        ),
    };

    DashboardPanelDto {
        dashboard_id: panel.dashboard_id.to_string(),
        panel_index: panel.panel_index as i64,
        panel_kind,
        saved_chart_id,
        divider_markdown,
        inspector_metric_id,
        title_override: panel.title_override.clone(),
        grid_row: panel.grid_row as i64,
        grid_column: panel.grid_column as i64,
        grid_width: panel.grid_width as i64,
        grid_height: panel.grid_height as i64,
    }
}

// ---------------------------------------------------------------------------
// Enum string serializers/parsers (shared subset with saved_chart_manager)
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Grid helpers
// ---------------------------------------------------------------------------

/// Converts a dense linear `panel_index` to `(grid_row, grid_column)`.
///
/// `grid_columns` is clamped to a minimum of 1 to avoid division by zero.
fn panel_index_to_grid(panel_index: u32, grid_columns: u32) -> (u32, u32) {
    let cols = grid_columns.max(1);
    (panel_index / cols, panel_index % cols)
}

/// Default grid width for a panel appended via `append_panels`.
///
/// The dashboard grid is now fixed at 12 columns. New panels land full-width on
/// a new row, matching Grafana's default add-panel behaviour.
const DEFAULT_NEW_PANEL_WIDTH: u32 = 12;

/// Default grid height for a panel appended via `append_panels`.
const DEFAULT_NEW_PANEL_HEIGHT: u32 = 2;

/// Returns the first grid row that lies past every panel in `panels`.
///
/// Equivalent to `max(grid_row + grid_height)` over the slice, or `0` when the
/// slice is empty. Used by `append_panels` to find the row a new full-width
/// panel should land on.
fn next_free_row(panels: &[DashboardPanel]) -> u32 {
    panels
        .iter()
        .map(|p| p.grid_row.saturating_add(p.grid_height))
        .max()
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Pure edits
//
// Each edit takes what a dashboard or its panels are and returns what they
// become. The synchronous methods and the background writes both go through
// them, so the two paths cannot drift apart.
// ---------------------------------------------------------------------------

/// A dashboard to create, before it gets its id and timestamps.
#[derive(Debug, Clone)]
pub struct NewDashboard {
    pub name: String,
    pub description: Option<String>,
    pub profile_id: Uuid,
    pub shared_time_range_preset: Option<TimeRangePreset>,
    pub shared_refresh_policy: SavedChartRefreshPolicy,
}

impl NewDashboard {
    fn into_dashboard(self) -> Dashboard {
        let now = Utc::now();

        Dashboard {
            id: Uuid::new_v4(),
            name: self.name,
            description: self.description,
            profile_id: Some(self.profile_id),
            shared_time_range_preset: self.shared_time_range_preset,
            shared_refresh_policy: self.shared_refresh_policy,
            grid_columns: 12,
            created_at: now,
            updated_at: now,
        }
    }
}

fn dashboard_not_found(dashboard_id: Uuid) -> StorageError {
    StorageError::Data(format!("dashboard not found: {dashboard_id}"))
}

fn panel_not_found(dashboard_id: Uuid, panel_index: u32) -> StorageError {
    StorageError::Data(format!(
        "panel_index {panel_index} not found in dashboard {dashboard_id}"
    ))
}

/// `dashboard` after `change`, with `updated_at` bumped.
fn touched(dashboard: &Dashboard, change: impl FnOnce(&mut Dashboard)) -> Dashboard {
    let mut updated = dashboard.clone();
    change(&mut updated);
    updated.updated_at = Utc::now();
    updated
}

/// A copy of a dashboard and its panels under a new id, named "Copy of …".
fn duplicate_of(source: &Dashboard, panels: &[DashboardPanel]) -> (Dashboard, Vec<DashboardPanel>) {
    let new_id = Uuid::new_v4();
    let now = Utc::now();

    let dashboard = Dashboard {
        id: new_id,
        name: format!("Copy of {}", source.name),
        description: source.description.clone(),
        profile_id: source.profile_id,
        shared_time_range_preset: source.shared_time_range_preset,
        shared_refresh_policy: source.shared_refresh_policy,
        grid_columns: source.grid_columns,
        created_at: now,
        updated_at: now,
    };

    let copied = panels
        .iter()
        .enumerate()
        .map(|(i, p)| DashboardPanel {
            dashboard_id: new_id,
            panel_index: i as u32,
            kind: p.kind.clone(),
            title_override: p.title_override.clone(),
            grid_row: p.grid_row,
            grid_column: p.grid_column,
            grid_width: p.grid_width,
            grid_height: p.grid_height,
        })
        .collect();

    (dashboard, copied)
}

/// `current` with one panel per draft appended (see
/// [`DashboardManager::append_panels`] for the placement rules).
fn appended_panels(
    dashboard_id: Uuid,
    current: Vec<DashboardPanel>,
    drafts: Vec<DashboardPanelDraft>,
) -> Vec<DashboardPanel> {
    let base_index = current.len() as u32;
    let mut next_row = next_free_row(&current);
    let mut new_panels = current;

    for (i, draft) in drafts.into_iter().enumerate() {
        let panel_index = base_index + i as u32;

        let (kind, layout_override) = match draft {
            DashboardPanelDraft::Chart {
                saved_chart_id,
                layout,
            } => (DashboardPanelKind::Chart { saved_chart_id }, layout),
            DashboardPanelDraft::Inspector { metric_id, layout } => {
                (DashboardPanelKind::Inspector { metric_id }, layout)
            }
        };

        let (grid_row, grid_column, grid_width, grid_height) = if let Some(lo) = layout_override {
            (lo.grid_row, lo.grid_column, lo.grid_width, lo.grid_height)
        } else {
            (
                next_row,
                0,
                DEFAULT_NEW_PANEL_WIDTH,
                DEFAULT_NEW_PANEL_HEIGHT,
            )
        };

        new_panels.push(DashboardPanel {
            dashboard_id,
            panel_index,
            kind,
            title_override: None,
            grid_row,
            grid_column,
            grid_width,
            grid_height,
        });

        next_row = next_row.saturating_add(grid_height);
    }

    new_panels
}

fn panel_mut(
    panels: &mut [DashboardPanel],
    dashboard_id: Uuid,
    panel_index: u32,
) -> Result<&mut DashboardPanel, StorageError> {
    panels
        .iter_mut()
        .find(|p| p.panel_index == panel_index)
        .ok_or_else(|| panel_not_found(dashboard_id, panel_index))
}

fn panels_with_position(
    mut panels: Vec<DashboardPanel>,
    dashboard_id: Uuid,
    panel_index: u32,
    grid_column: u32,
    grid_row: u32,
    grid_width: u32,
    grid_height: u32,
) -> Result<Vec<DashboardPanel>, StorageError> {
    let panel = panel_mut(&mut panels, dashboard_id, panel_index)?;

    panel.grid_column = grid_column.min(11);
    panel.grid_row = grid_row;
    panel.grid_width = grid_width.clamp(1, 12);
    panel.grid_height = grid_height.clamp(1, 12);

    Ok(panels)
}

/// Dense re-index with recomputed grid positions.
fn reindexed(panels: Vec<DashboardPanel>, grid_columns: u32) -> Vec<DashboardPanel> {
    panels
        .into_iter()
        .enumerate()
        .map(|(i, mut p)| {
            p.panel_index = i as u32;
            let (row, col) = panel_index_to_grid(i as u32, grid_columns);
            p.grid_row = row;
            p.grid_column = col;
            p
        })
        .collect()
}

fn panels_without(
    mut panels: Vec<DashboardPanel>,
    grid_columns: u32,
    panel_index: u32,
) -> Vec<DashboardPanel> {
    // Sort by panel_index to ensure deterministic removal.
    panels.sort_by_key(|p| p.panel_index);
    panels.retain(|p| p.panel_index != panel_index);

    reindexed(panels, grid_columns)
}

fn panels_reordered(
    mut panels: Vec<DashboardPanel>,
    grid_columns: u32,
    from_index: u32,
    to_index: u32,
) -> Result<Vec<DashboardPanel>, StorageError> {
    panels.sort_by_key(|p| p.panel_index);

    if from_index as usize >= panels.len() || to_index as usize > panels.len() {
        return Err(StorageError::Data(format!(
            "reorder_panels: from={from_index} to={to_index} out of range (len={})",
            panels.len()
        )));
    }

    let panel = panels.remove(from_index as usize);

    // Clamp to_index after removal (length is now N-1).
    let insert_at = (to_index as usize).min(panels.len());
    panels.insert(insert_at, panel);

    Ok(reindexed(panels, grid_columns))
}

fn panels_resized(
    mut panels: Vec<DashboardPanel>,
    dashboard_id: Uuid,
    grid_columns: u32,
    panel_index: u32,
    new_width: u32,
    new_height: u32,
) -> Result<Vec<DashboardPanel>, StorageError> {
    let clamped_width = new_width.clamp(1, grid_columns);
    let clamped_height = new_height.clamp(1, 4);

    let panel = panel_mut(&mut panels, dashboard_id, panel_index)?;
    panel.grid_width = clamped_width;
    panel.grid_height = clamped_height;

    Ok(panels)
}

/// An empty string is treated as `None` (reverts to the source chart name).
fn panels_with_title(
    mut panels: Vec<DashboardPanel>,
    dashboard_id: Uuid,
    panel_index: u32,
    override_text: Option<String>,
) -> Result<Vec<DashboardPanel>, StorageError> {
    let panel = panel_mut(&mut panels, dashboard_id, panel_index)?;

    panel.title_override = override_text.filter(|text| !text.is_empty());

    Ok(panels)
}

// ---------------------------------------------------------------------------
// DashboardManager
// ---------------------------------------------------------------------------

/// What one background write stores for one dashboard. When both parts are
/// present they are written in one repository transaction and applied to the
/// cache in one step, so a failure cannot leave a row without its panels.
#[derive(Debug, Clone)]
pub struct DashboardWrite {
    /// `None` when only the panels change.
    pub dashboard: Option<Dashboard>,
    /// `None` when only the dashboard row changes; the stored panels stay.
    pub panels: Option<Vec<DashboardPanel>>,
}

/// Which parts of a [`DashboardWrite`] the repository accepted.
#[derive(Debug, Clone, Copy, Default)]
pub struct Stored {
    pub dashboard: bool,
    pub panels: bool,
}

/// A place in the line of background writes: the turn to wait for before the
/// repository call, and the sequence number the result is applied under.
pub struct Operation {
    pub turn: WriteTurn,
    pub sequence: u64,
}

/// What the user last asked one part of a dashboard to become, and the write
/// that asked it. The row and the panels each have their own, so a write only
/// ever speaks for the parts it stores.
struct Pending<T> {
    sequence: u64,
    /// `None` for a delete.
    value: Option<T>,
}

/// In-memory manager for `Dashboard` and `DashboardPanel` records.
///
/// Dashboards and their panels are loaded eagerly on construction.
///
/// ## Writes
///
/// In production the repositories are only written off the foreground,
/// through [`writes`]: each write takes an [`Operation`] when it is
/// requested, so the repositories see the writes in request order, and its
/// result reaches the cache under that sequence number. A dashboard's rows in
/// the cache only move forward: a result older than the last one applied for
/// that dashboard (or its panels) is dropped, so a late completion can
/// neither undo a newer write nor bring back a deleted dashboard. The cache
/// is updated only for rows the repository accepted. Reads stay synchronous
/// over the cache.
///
/// Read-modify-write actions (rename, panel edits, duplicate) start from the
/// dashboard as the user last asked it to be, including writes still waiting
/// for their turn ([`Self::latest_dashboard`], [`Self::latest_panels`]), so
/// they never undo one another.
///
/// The synchronous methods (`upsert_dashboard`, `replace_panels`,
/// `create_dashboard`, …) call the repositories on the caller's thread and
/// have no production caller; they stay for tests.
pub struct DashboardManager {
    dashboards: Vec<Dashboard>,
    panels: HashMap<Uuid, Vec<DashboardPanel>>,
    /// Dashboards with a panel that could not be read. Panel writes replace
    /// the whole stored set, so writing the incomplete cache would delete the
    /// unread panels; writes to these dashboards are refused instead.
    incompletely_loaded: HashSet<Uuid>,
    dashboards_repo: Arc<DashboardsRepository>,
    panels_repo: Arc<DashboardPanelsRepository>,
    next_sequence: u64,
    write_queue: WriteQueue,
    /// Sequence number of the last write applied to each dashboard row, kept
    /// after a delete so a late older write cannot bring the dashboard back.
    applied_dashboard: HashMap<Uuid, u64>,
    /// Same for each dashboard's panel set.
    applied_panels: HashMap<Uuid, u64>,
    /// The dashboard row as last asked, set only by writes that carry a row.
    pending_rows: HashMap<Uuid, Pending<Dashboard>>,
    /// The panel set as last asked, set only by writes that carry panels.
    pending_panels: HashMap<Uuid, Pending<Vec<DashboardPanel>>>,
}

impl DashboardManager {
    /// Load all dashboards and their panels from the repositories.
    pub fn new(
        dashboards_repo: Arc<DashboardsRepository>,
        panels_repo: Arc<DashboardPanelsRepository>,
    ) -> Self {
        let dashboards = match dashboards_repo.list() {
            Ok(dtos) => dtos
                .into_iter()
                .filter_map(|dto| match dto_to_dashboard(dto) {
                    Ok(d) => Some(d),
                    Err(e) => {
                        log::warn!("DashboardManager: skipping dashboard: {e}");
                        None
                    }
                })
                .collect::<Vec<_>>(),
            Err(e) => {
                log::warn!("DashboardManager: failed to load dashboards: {e}; starting empty");
                Vec::new()
            }
        };

        let mut panels: HashMap<Uuid, Vec<DashboardPanel>> = HashMap::new();
        let mut incompletely_loaded = HashSet::new();

        for dashboard in &dashboards {
            match panels_repo.list_for_dashboard(dashboard.id) {
                Ok(dtos) => {
                    let domain_panels: Vec<DashboardPanel> = dtos
                        .into_iter()
                        .filter_map(|dto| match dto_to_panel(dto) {
                            Ok(p) => Some(p),
                            Err(e) => {
                                log::warn!(
                                    "DashboardManager: skipping panel for {}: {e}",
                                    dashboard.id
                                );
                                incompletely_loaded.insert(dashboard.id);
                                None
                            }
                        })
                        .collect();
                    panels.insert(dashboard.id, domain_panels);
                }
                Err(e) => {
                    log::warn!(
                        "DashboardManager: failed to load panels for {}: {e}",
                        dashboard.id
                    );
                    panels.insert(dashboard.id, Vec::new());
                    incompletely_loaded.insert(dashboard.id);
                }
            }
        }

        Self {
            dashboards,
            panels,
            incompletely_loaded,
            dashboards_repo,
            panels_repo,
            next_sequence: 0,
            write_queue: WriteQueue::default(),
            applied_dashboard: HashMap::new(),
            applied_panels: HashMap::new(),
            pending_rows: HashMap::new(),
            pending_panels: HashMap::new(),
        }
    }

    /// Clones of the repository handles, for a step that runs off the
    /// foreground.
    pub fn repos(&self) -> (Arc<DashboardsRepository>, Arc<DashboardPanelsRepository>) {
        (
            Arc::clone(&self.dashboards_repo),
            Arc::clone(&self.panels_repo),
        )
    }

    fn next_operation(&mut self) -> Operation {
        self.next_sequence += 1;

        Operation {
            turn: self.write_queue.next_turn(),
            sequence: self.next_sequence,
        }
    }

    /// The dashboard as the user last asked it to be, including a write that
    /// has not reached the repository yet; `None` when it is unknown or a
    /// delete of it is pending.
    pub fn latest_dashboard(&self, id: Uuid) -> Option<&Dashboard> {
        match self.pending_rows.get(&id) {
            Some(pending) => pending.value.as_ref(),
            None => self.dashboard_by_id(id),
        }
    }

    /// Whether a write of dashboard `id`'s panels (or a delete of it) has been
    /// requested and has not settled yet. Row-only writes do not count.
    pub fn has_pending_panels(&self, id: Uuid) -> bool {
        self.pending_panels.contains_key(&id)
    }

    /// The panels of dashboard `id` as the user last asked them to be, to be
    /// modified and written back. Refused like the synchronous panel writes
    /// when some panels could not be read on load.
    pub fn latest_panels(&self, id: Uuid) -> Result<Vec<DashboardPanel>, StorageError> {
        self.ensure_panels_writable(id)?;

        Ok(self.latest_panels_unchecked(id))
    }

    fn latest_panels_unchecked(&self, id: Uuid) -> Vec<DashboardPanel> {
        match self.pending_panels.get(&id) {
            Some(pending) => pending.value.clone().unwrap_or_default(),
            None => self.panels.get(&id).cloned().unwrap_or_default(),
        }
    }

    /// Takes the next place in the line for `write`, and remembers each part
    /// it carries as what that part is going to be. A part the write leaves
    /// out is not remembered: it keeps whatever an earlier write, or the
    /// cache, says, so a failed write cannot leave a copy of it behind.
    ///
    /// Fails, without taking a place, when the write has no dashboard row and
    /// the dashboard is unknown or about to be deleted.
    pub fn begin_write(
        &mut self,
        id: Uuid,
        write: &DashboardWrite,
    ) -> Result<Operation, StorageError> {
        if write.dashboard.is_none() && self.latest_dashboard(id).is_none() {
            return Err(dashboard_not_found(id));
        }

        let operation = self.next_operation();

        if let Some(dashboard) = &write.dashboard {
            self.pending_rows.insert(
                id,
                Pending {
                    sequence: operation.sequence,
                    value: Some(dashboard.clone()),
                },
            );
        }
        if let Some(panels) = &write.panels {
            self.pending_panels.insert(
                id,
                Pending {
                    sequence: operation.sequence,
                    value: Some(panels.clone()),
                },
            );
        }

        Ok(operation)
    }

    /// Takes the next place in the line for deleting dashboard `id`.
    pub fn begin_delete(&mut self, id: Uuid) -> Operation {
        let operation = self.next_operation();

        self.pending_rows.insert(
            id,
            Pending {
                sequence: operation.sequence,
                value: None,
            },
        );
        self.pending_panels.insert(
            id,
            Pending {
                sequence: operation.sequence,
                value: None,
            },
        );

        operation
    }

    /// Adopts the parts of `write` the repository accepted for the write
    /// `sequence`, in one step so no reader sees the dashboard with panels of
    /// an older request, and forgets its pending state. A part whose cache
    /// entry already comes from a later write keeps it.
    pub fn complete_write(
        &mut self,
        sequence: u64,
        id: Uuid,
        write: DashboardWrite,
        stored: Stored,
    ) {
        if stored.dashboard
            && let Some(dashboard) = write.dashboard
        {
            self.apply_dashboard(sequence, dashboard);
        }

        if stored.panels
            && let Some(panels) = write.panels
        {
            self.apply_panels(sequence, id, panels);
        }

        self.clear_pending(sequence, id);
    }

    /// Evicts dashboard `id` and its panels once the repository deleted it,
    /// unless a later write already decided its fate; `deleted` is false when
    /// the delete failed.
    pub fn complete_delete(&mut self, sequence: u64, id: Uuid, deleted: bool) {
        if deleted
            && self.applied_dashboard.get(&id).copied().unwrap_or(0) < sequence
            && self.applied_panels.get(&id).copied().unwrap_or(0) < sequence
        {
            self.applied_dashboard.insert(id, sequence);
            self.applied_panels.insert(id, sequence);
            self.dashboards.retain(|d| d.id != id);
            self.panels.remove(&id);
        }

        self.clear_pending(sequence, id);
    }

    /// Forgets the parts `sequence` set, unless a later write set them again.
    fn clear_pending(&mut self, sequence: u64, id: Uuid) {
        if self
            .pending_rows
            .get(&id)
            .is_some_and(|pending| pending.sequence == sequence)
        {
            self.pending_rows.remove(&id);
        }
        if self
            .pending_panels
            .get(&id)
            .is_some_and(|pending| pending.sequence == sequence)
        {
            self.pending_panels.remove(&id);
        }
    }

    fn apply_dashboard(&mut self, sequence: u64, dashboard: Dashboard) {
        let id = dashboard.id;

        if self.applied_dashboard.get(&id).copied().unwrap_or(0) >= sequence {
            return;
        }
        self.applied_dashboard.insert(id, sequence);

        if let Some(existing) = self.dashboards.iter_mut().find(|d| d.id == id) {
            *existing = dashboard;
        } else {
            self.dashboards.push(dashboard);
            self.panels.entry(id).or_default();
        }
    }

    fn apply_panels(&mut self, sequence: u64, id: Uuid, panels: Vec<DashboardPanel>) {
        if self.applied_panels.get(&id).copied().unwrap_or(0) >= sequence {
            return;
        }
        self.applied_panels.insert(id, sequence);

        self.panels.insert(id, panels);
    }

    /// Insert or replace a dashboard by `id`. The stored panels stay.
    ///
    /// Returns `Ok(true)` when an existing record was replaced, `Ok(false)`
    /// when a new record was inserted. Cache updated only on success; on
    /// failure the error propagates so the caller can surface a toast and
    /// emit an audit event.
    pub fn upsert_dashboard(&mut self, dashboard: Dashboard) -> Result<bool, StorageError> {
        let dto = dashboard_to_dto(&dashboard);
        let is_update = self.dashboards.iter().any(|d| d.id == dashboard.id);

        self.dashboards_repo.upsert(&dto)?;

        if let Some(existing) = self.dashboards.iter_mut().find(|d| d.id == dashboard.id) {
            *existing = dashboard;
        } else {
            self.dashboards.push(dashboard);
        }
        Ok(is_update)
    }

    /// Replace all panels for a dashboard atomically.
    ///
    /// The repository write is attempted first; the in-memory cache is updated
    /// only on success. Returns `Err` when the repository write fails.
    pub fn replace_panels(
        &mut self,
        dashboard_id: Uuid,
        panels: Vec<DashboardPanel>,
    ) -> Result<(), StorageError> {
        self.ensure_panels_writable(dashboard_id)?;

        self.store_panels(dashboard_id, panels)
    }

    /// Writes `panels` as the whole set of `dashboard_id`, then caches them.
    fn store_panels(
        &mut self,
        dashboard_id: Uuid,
        panels: Vec<DashboardPanel>,
    ) -> Result<(), StorageError> {
        let dtos: Vec<DashboardPanelDto> = panels.iter().map(panel_to_dto).collect();

        self.panels_repo
            .replace_panels_for_dashboard(dashboard_id, &dtos)?;

        self.panels.insert(dashboard_id, panels);
        Ok(())
    }

    /// Fails when some panels of `dashboard_id` could not be read on load.
    fn ensure_panels_writable(&self, dashboard_id: Uuid) -> Result<(), StorageError> {
        if self.incompletely_loaded.contains(&dashboard_id) {
            return Err(StorageError::Data(format!(
                "some panels of dashboard {dashboard_id} could not be read; \
                 refusing to change its panels so they are not overwritten"
            )));
        }

        Ok(())
    }

    /// The cached panels of `dashboard_id`, to be modified and written back.
    fn writable_panels(&self, dashboard_id: Uuid) -> Result<Vec<DashboardPanel>, StorageError> {
        self.ensure_panels_writable(dashboard_id)?;

        Ok(self.panels.get(&dashboard_id).cloned().unwrap_or_default())
    }

    fn grid_columns_of(&self, dashboard_id: Uuid) -> Result<u32, StorageError> {
        self.dashboards
            .iter()
            .find(|d| d.id == dashboard_id)
            .map(|d| d.grid_columns)
            .ok_or_else(|| dashboard_not_found(dashboard_id))
    }

    /// Every loaded dashboard, whatever its profile.
    pub fn all_dashboards(&self) -> &[Dashboard] {
        &self.dashboards
    }

    /// Look up a dashboard by its id.
    pub fn dashboard_by_id(&self, id: Uuid) -> Option<&Dashboard> {
        self.dashboards.iter().find(|d| d.id == id)
    }

    /// All dashboards whose `profile_id` matches the given id.
    pub fn dashboards_for_profile(&self, profile_id: Uuid) -> Vec<&Dashboard> {
        self.dashboards
            .iter()
            .filter(|d| d.profile_id == Some(profile_id))
            .collect()
    }

    /// Panels for the given dashboard, or an empty slice if none loaded.
    pub fn panels_for_dashboard(&self, dashboard_id: Uuid) -> &[DashboardPanel] {
        self.panels
            .get(&dashboard_id)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    /// Creates a new dashboard, persists it, and updates the cache.
    /// Returns the new dashboard's UUID on success.
    ///
    /// The new dashboard starts with zero panels.
    pub fn create_dashboard(
        &mut self,
        name: String,
        description: Option<String>,
        profile_id: Uuid,
        shared_time_range_preset: Option<TimeRangePreset>,
        shared_refresh_policy: SavedChartRefreshPolicy,
    ) -> Result<Uuid, StorageError> {
        let dashboard = NewDashboard {
            name,
            description,
            profile_id,
            shared_time_range_preset,
            shared_refresh_policy,
        }
        .into_dashboard();
        let id = dashboard.id;

        let dto = dashboard_to_dto(&dashboard);
        self.dashboards_repo.upsert(&dto)?;

        self.dashboards.push(dashboard);
        self.panels.insert(id, Vec::new());

        Ok(id)
    }

    /// Writes `updated` over the cached row of the same id and caches it. The
    /// stored panels are not touched.
    fn store_updated(&mut self, updated: Dashboard) -> Result<(), StorageError> {
        let dto = dashboard_to_dto(&updated);
        self.dashboards_repo.upsert(&dto)?;

        if let Some(existing) = self.dashboards.iter_mut().find(|d| d.id == updated.id) {
            *existing = updated;
        }
        Ok(())
    }

    fn cached_dashboard(&self, dashboard_id: Uuid) -> Result<&Dashboard, StorageError> {
        self.dashboard_by_id(dashboard_id)
            .ok_or_else(|| dashboard_not_found(dashboard_id))
    }

    /// Renames a dashboard, bumps `updated_at`, and updates the cache.
    pub fn rename_dashboard(
        &mut self,
        dashboard_id: Uuid,
        new_name: String,
    ) -> Result<(), StorageError> {
        let updated = touched(self.cached_dashboard(dashboard_id)?, |d| d.name = new_name);

        self.store_updated(updated)
    }

    /// Deletes a dashboard row. SQLite CASCADE on `viz_dashboard_panels` handles
    /// panel cleanup. Cache (dashboard + panels) is evicted only on success.
    pub fn delete_dashboard(&mut self, dashboard_id: Uuid) -> Result<(), StorageError> {
        self.dashboards_repo.delete(dashboard_id)?;
        self.dashboards.retain(|d| d.id != dashboard_id);
        self.panels.remove(&dashboard_id);
        Ok(())
    }

    /// Deep-copies a dashboard: new UUID, name prefixed with "Copy of ", same
    /// shared time range / refresh policy, panels copied with the same
    /// `saved_chart_id` references and dense `panel_index` values.
    ///
    /// Returns the new dashboard's UUID.
    pub fn duplicate_dashboard(&mut self, dashboard_id: Uuid) -> Result<Uuid, StorageError> {
        let source = self.cached_dashboard(dashboard_id)?.clone();
        let source_panels = self.writable_panels(dashboard_id)?;

        let (new_dashboard, new_panels) = duplicate_of(&source, &source_panels);
        let new_id = new_dashboard.id;

        let dto = dashboard_to_dto(&new_dashboard);
        let panel_dtos: Vec<DashboardPanelDto> = new_panels.iter().map(panel_to_dto).collect();
        self.dashboards_repo.upsert_with_panels(&dto, &panel_dtos)?;

        self.dashboards.push(new_dashboard);
        self.panels.insert(new_id, new_panels);

        Ok(new_id)
    }

    /// Updates the shared time-range preset and bumps `updated_at`.
    pub fn update_shared_time_range(
        &mut self,
        dashboard_id: Uuid,
        preset: Option<TimeRangePreset>,
    ) -> Result<(), StorageError> {
        let updated = touched(self.cached_dashboard(dashboard_id)?, |d| {
            d.shared_time_range_preset = preset
        });

        self.store_updated(updated)
    }

    /// Updates the shared refresh policy and bumps `updated_at`.
    pub fn update_shared_refresh_policy(
        &mut self,
        dashboard_id: Uuid,
        policy: SavedChartRefreshPolicy,
    ) -> Result<(), StorageError> {
        let updated = touched(self.cached_dashboard(dashboard_id)?, |d| {
            d.shared_refresh_policy = policy
        });

        self.store_updated(updated)
    }

    /// Appends `drafts.len()` panels to the dashboard.
    ///
    /// Each new panel lands full-width on a new row past every existing panel
    /// (`grid_column = 0, grid_width = DEFAULT_NEW_PANEL_WIDTH,
    /// grid_height = DEFAULT_NEW_PANEL_HEIGHT, title_override = None`).
    /// Subsequent drafts in the same call stack down by their height so they
    /// do not overlap each other. `panel_index` is assigned dense starting
    /// from the current count.
    pub fn append_panels(
        &mut self,
        dashboard_id: Uuid,
        drafts: Vec<DashboardPanelDraft>,
    ) -> Result<(), StorageError> {
        // Verify the dashboard exists. `grid_columns` is intentionally ignored
        // here — the dashboard grid is always 12 wide at the UI level.
        self.cached_dashboard(dashboard_id)?;

        let current_panels = self.writable_panels(dashboard_id)?;

        self.store_panels(
            dashboard_id,
            appended_panels(dashboard_id, current_panels, drafts),
        )
    }

    /// Replace the grid position and size of a single panel.
    ///
    /// Clamps `grid_column` to `[0, 11]`, `grid_width` to `[1, 12]`, and
    /// `grid_height` to `[1, 12]`. `grid_row` is stored unchanged. Persists
    /// the entire panel set via `replace_panels_for_dashboard` so the row's
    /// other fields stay intact.
    pub fn update_panel_position(
        &mut self,
        dashboard_id: Uuid,
        panel_index: u32,
        grid_column: u32,
        grid_row: u32,
        grid_width: u32,
        grid_height: u32,
    ) -> Result<(), StorageError> {
        let panels = panels_with_position(
            self.writable_panels(dashboard_id)?,
            dashboard_id,
            panel_index,
            grid_column,
            grid_row,
            grid_width,
            grid_height,
        )?;

        self.store_panels(dashboard_id, panels)
    }

    /// Removes the panel at `panel_index`, re-indexes remaining panels dense
    /// (0..N-1), and persists via `replace_panels_for_dashboard`.
    pub fn remove_panel(
        &mut self,
        dashboard_id: Uuid,
        panel_index: u32,
    ) -> Result<(), StorageError> {
        let grid_columns = self.grid_columns_of(dashboard_id)?;
        let panels = panels_without(
            self.writable_panels(dashboard_id)?,
            grid_columns,
            panel_index,
        );

        self.store_panels(dashboard_id, panels)
    }

    /// Reorders panels using insert-at-position semantics: the panel at
    /// `from_index` is removed and inserted at `to_index`; all panels between
    /// shift by one slot. Indices are rewritten dense (0..N-1).
    pub fn reorder_panels(
        &mut self,
        dashboard_id: Uuid,
        from_index: u32,
        to_index: u32,
    ) -> Result<(), StorageError> {
        let grid_columns = self.grid_columns_of(dashboard_id)?;
        let panels = panels_reordered(
            self.writable_panels(dashboard_id)?,
            grid_columns,
            from_index,
            to_index,
        )?;

        self.store_panels(dashboard_id, panels)
    }

    /// Resizes the panel at `panel_index`. Clamps `new_width` to
    /// `1..=grid_columns` and `new_height` to `1..=4`.
    pub fn resize_panel(
        &mut self,
        dashboard_id: Uuid,
        panel_index: u32,
        new_width: u32,
        new_height: u32,
    ) -> Result<(), StorageError> {
        let grid_columns = self.grid_columns_of(dashboard_id)?;
        let panels = panels_resized(
            self.writable_panels(dashboard_id)?,
            dashboard_id,
            grid_columns,
            panel_index,
            new_width,
            new_height,
        )?;

        self.store_panels(dashboard_id, panels)
    }

    /// Sets or clears the per-panel title override. An empty string is treated
    /// as `None` (reverts to source chart name).
    pub fn update_panel_title_override(
        &mut self,
        dashboard_id: Uuid,
        panel_index: u32,
        override_text: Option<String>,
    ) -> Result<(), StorageError> {
        let panels = panels_with_title(
            self.writable_panels(dashboard_id)?,
            dashboard_id,
            panel_index,
            override_text,
        )?;

        self.store_panels(dashboard_id, panels)
    }

    /// Remove a dashboard by id. Returns `Ok(true)` if a record was removed,
    /// `Ok(false)` if no dashboard with that id was present.
    ///
    /// Cache (dashboards + panels) updated only on success; storage failures
    /// propagate so the caller can surface a toast and emit an audit event.
    pub fn remove_dashboard(&mut self, id: Uuid) -> Result<bool, StorageError> {
        let was_present = self.dashboards.iter().any(|d| d.id == id);
        if !was_present {
            return Ok(false);
        }

        self.dashboards_repo.delete(id)?;
        self.dashboards.retain(|d| d.id != id);
        self.panels.remove(&id);
        Ok(true)
    }
}
